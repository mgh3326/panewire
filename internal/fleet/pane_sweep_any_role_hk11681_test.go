package fleet

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

// The sweep takes an ended job of every role but lead, and the stale notice
// says what is left for a lane (hk 11681).

func TestPaneSweepClosesAnEndedJobOfAnyRole_hk11681(t *testing.T) {
	for _, role := range []string{"builder", "verify", "captain", ""} {
		for _, end := range []string{"job.completed", "job.revoked", "job.handed_off", "job.lost"} {
			t.Run("role "+role+"/"+end, func(t *testing.T) {
				f := newPaneSweepFixture(t)
				pane := f.job("j", role, "")
				putEvent(t, f.a, "j", end, map[string]any{})
				f.status[pane] = "working"
				f.at(59)
				if len(f.closed()) != 0 {
					t.Fatalf("closed %v inside the hour", f.closed())
				}
				f.at(61)
				if got := f.closed(); !slices.Equal(got, []string{pane}) || f.reaped("j") == nil {
					t.Fatalf("closed %v; %q", got, f.info)
				}
				// No completed-author notice: the close is a reviewer's.
				if notices := f.ownerNotices(); len(notices) != 0 {
					t.Fatalf("owner notices = %q", notices)
				}
			})
		}
		t.Run("role "+role+"/live", func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.job("j", role, "42")
			f.tasks["42"] = "merged"
			f.at(0)
			f.at(int(30 * 24 * time.Hour / time.Minute))
			if len(f.closed()) != 0 || f.reaped("j") != nil {
				t.Fatalf("a live job's pane was closed: %v", f.closed())
			}
		})
	}
}

func TestPaneSweepKeepsAnEndedLead_hk11681(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("j", "lead", "42")
	putEvent(t, f.a, "j", "job.completed", map[string]any{})
	f.tasks["42"] = "merged"
	f.at(0)
	f.at(61)
	if len(f.closed()) != 0 || f.reaped("j") != nil {
		t.Fatalf("a lead's pane was closed: %v", f.closed())
	}
}

// The notice of an implementer the sweep still waits on: a job.lost that left
// its task with it, or no end at all. The notice says when the sweep closes it
// as silent (hk 11700), which a --keep job never is.
func TestStalePaneNoticeOfAWaitingImplementer_hk11681(t *testing.T) {
	const (
		closes = "; when its task ends or another job takes the task, the sweep closes the pane itself"
		giveUp = "Finish it with `panewire done`, or give it up with `panewire jobs close --lane owner --job j`"
		byHand = "Finish it with `panewire done`, or close the pane by hand on that host, because `jobs close` refuses it: --keep"
	)
	for _, tc := range []struct {
		name, lost, want string
		keep             bool
		closes           bool
	}{
		{name: "lost", lost: "decision_unanswered", want: "not closed: lost: decision_unanswered. " + giveUp + closes, closes: true},
		{name: "no end", want: "not closed: no end recorded. " + giveUp + closes, closes: true},
		{name: "lost and keep", lost: "decision_unanswered", keep: true, want: "not closed: lost: decision_unanswered. " + byHand},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.leftJob("j", "implementer")
			if tc.keep {
				putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "j", "keep": true})
			}
			if tc.lost != "" {
				putEvent(t, f.a, "j", "job.lost", map[string]any{"reason": tc.lost})
			}
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return TaskStatus{State: "developing", JobID: "j"}, nil
			}
			f.sweeper.PaneDelivered = func(context.Context, string) (time.Time, bool, error) { return time.Time{}, false, nil }
			activity := f.activity("j")
			panes := f.stalePass(activity.Add(24 * time.Hour))
			if tc.closes {
				tc.want += ". The sweep closes this pane at " + activity.Add(48*time.Hour).UTC().Format(time.RFC3339) + "; a prompt to the pane restarts the time"
			}
			notices := f.findings()
			if len(panes) != 1 || len(notices) != 1 {
				t.Fatalf("rows %+v, notices %q; %s", panes, notices, f.warnings())
			}
			if text := emitArg(notices[0], "--text"); !strings.HasSuffix(text, tc.want) {
				t.Fatalf("notice text = %q, want it to end %q", text, tc.want)
			}
			f.stalePass(f.now.Add(30 * 24 * time.Hour))
			if closed := len(f.closed()) == 1 && f.reaped("j") != nil; closed != tc.closes || !closed && len(f.closed()) != 0 {
				t.Fatalf("closed %v, want close %v; %q", f.closed(), tc.closes, f.info)
			}
		})
	}
}

// The notice names the newest loss: one that gives no reason is still a loss,
// and an older one's reason is not its own.
func TestStalePaneNoticeOfALossWithNoReason_hk11681(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.leftJob("j", "implementer")
	putEvent(t, f.a, "j", "job.lost", map[string]any{"reason": "quota_stop"})
	putEvent(t, f.a, "j", "job.reprompted", map[string]any{"reason": "quota_stop_resumed"})
	putEvent(t, f.a, "j", "job.lost", map[string]any{})
	f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
		return TaskStatus{State: "developing", JobID: "j"}, nil
	}
	f.sweeper.PaneDelivered = func(context.Context, string) (time.Time, bool, error) { return time.Time{}, false, nil }
	panes := f.stalePass(f.activity("j").Add(24 * time.Hour))
	if len(panes) != 1 || panes[0].Reason != "lost: no reason recorded" {
		t.Fatalf("rows %+v; %s", panes, f.warnings())
	}
}
