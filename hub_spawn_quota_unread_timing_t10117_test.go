package panewire

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/mgh3326/panewire/internal/fleet"
)

// quotaUnreadTimingRequest waits 10 minutes per attempt inside a one hour limit.
func quotaUnreadTimingRequest() fleet.Submission {
	request := quotaFullRequest()
	request.DeadlineSeconds = 600
	request.ExpiresSeconds = 3600
	return request
}

type lapsingSource struct {
	fleet.PlacementSource
	arm func()
}

func (s lapsingSource) Presence(ctx context.Context) ([]fleet.PresenceRecord, error) {
	s.arm()
	return s.PlacementSource.Presence(ctx)
}

// quotaUnreadLapse moves the clock to `to` inside the next placement pass:
// after it has selected (and so applied its exclusions), before the park write.
// App.Parks is the pass's last hook before that write.
func quotaUnreadLapse(h *HubServer, clock *time.Time, to time.Time) {
	build := h.spawnNewApp
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		h.spawnNewApp = build
		app, err := build(out, errout)
		if err != nil {
			return nil, err
		}
		var once sync.Once
		app.Source = lapsingSource{app.Source, func() {
			once.Do(func() {
				parks := app.Parks
				app.Parks = func(err error) bool {
					*clock = to
					return parks(err)
				}
			})
		}}
		return app, nil
	}
}

func quotaUnreadRefuse(t *testing.T, h *HubServer, task hubSpawnTask, node *websocket.Conn, id int, host, profile, account string) hubSpawnTask {
	t.Helper()
	bound := quotaUnreadBind(t, h, task, id, host, profile, account)
	return quotaUnreadDispatch(t, h, bound, node, quotaUnreadAnswer(quotaUnreadStale))
}

// quotaUnreadAnswerLate is quotaUnreadDispatch with the clock moved to `at`
// while the node holds the frame, so the answer arrives then.
func quotaUnreadAnswerLate(t *testing.T, h *HubServer, task hubSpawnTask, node *websocket.Conn, clock *time.Time, at time.Time) hubSpawnTask {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = (&directSpawnTransport{h: h, task: task}).dispatch(ctx, *task.Node)
	}()
	frame := t14ReadNodeSpawn(t, node)
	*clock = at
	answer := quotaUnreadAnswer(quotaUnreadStale)
	answer["type"], answer["request_id"] = "job.spawn.result", frame.RequestID
	if err := wsjson.Write(t.Context(), node, answer); err != nil {
		t.Fatal(err)
	}
	<-done
	return parkedTask(t, h, task.Request.RequestID)
}

func TestQuotaUnreadParkUsesPassStartExpiry_T10117(t *testing.T) {
	for _, tc := range []struct {
		name  string
		other string // second seat's refusal: "unread", "full" or none
		lapse bool
	}{
		{"earlier of two lapses in the pass", "unread", true},
		{"only one lapses in the pass", "", true},
		{"only one lapses beside a full seat", "full", true},
		{"both still live at the write", "unread", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retryHK(t)
			clock := time.Now().UTC().Truncate(time.Second)
			holders := map[string][]string{"desktop": {quotaUnreadA}}
			if tc.other != "" {
				holders["machine-b"] = []string{quotaUnreadB}
			}
			h, nodes := quotaUnreadHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), &clock, holders, nil)
			task := quotaUnreadClaim(t, h, quotaFullRequest())
			task = quotaUnreadRefuse(t, h, task, nodes["desktop"], 101170, "desktop", "sonnet", quotaUnreadA)
			first := clock.Add(h.hostRefusalBackoff())
			clock = clock.Add(time.Minute)
			switch tc.other {
			case "unread":
				task = quotaUnreadRefuse(t, h, task, nodes["machine-b"], 101171, "machine-b", "codex-luna", quotaUnreadB)
			case "full":
				bound := quotaUnreadBind(t, h, task, 101171, "machine-b", "codex-luna", quotaUnreadB)
				full := quotaFullAnswer(time.Time{})
				full["stdout_tail"] = "stderr: quota gate: quota exhausted window=5h"
				task = quotaUnreadDispatch(t, h, bound, nodes["machine-b"], full)
			}
			write := first.Add(-time.Second)
			if tc.lapse {
				write = first
				clock = first.Add(-time.Second)
				quotaUnreadLapse(h, &clock, write)
			} else {
				clock = write
			}
			h.executeSpawnTask(t.Context(), task)
			parked := parkedTask(t, h, task.Request.RequestID)
			want := first
			if parked.Status != "accepted" || parked.Node != nil || parked.ParkReason != spawnParkQuotaUnread || !parked.NextCheck.Equal(want) || !clock.Equal(write) {
				t.Fatalf("want a quota_unread park checked at %v: status=%s park=%q next=%v clock=%v outcome=%+v", want, parked.Status, parked.ParkReason, parked.NextCheck, clock, parked.Outcome)
			}
			quotaUnreadNoticeCount(t, h, task, 0)
			if !tc.lapse {
				return
			}
			if !scannedSpawn(t, h, task.Request.RequestID, clock) {
				t.Fatal("a park whose seat is free again must be due at once")
			}
			quotaUnreadPlace(t, h, parked, "desktop")
		})
	}
}

func TestQuotaUnreadMixedParkDueTime_T10117(t *testing.T) {
	for _, tc := range []struct {
		name         string
		unread, want time.Duration
	}{
		{"passed before the write", -time.Second, 0},
		{"ahead of the recheck", time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQuotaFullFixture(t, quotaFullRequest())
			now := *f.clock
			reason := spawnParkHostFull + "," + spawnParkQuotaUnread
			parked, err := f.h.parkSpawnTask(t.Context(), f.stored(t), reason, "", nil, f.h.spawnWakeSnapshot(), now.Add(tc.unread))
			if err != nil || !parked {
				t.Fatalf("park: %v %v", parked, err)
			}
			got := f.stored(t)
			if got.ParkReason != reason || !got.NextCheck.Equal(now.Add(tc.want)) {
				t.Fatalf("park=%q next=%v, want %q at %v", got.ParkReason, got.NextCheck, reason, now.Add(tc.want))
			}
			f.h.noteSpawnWake(spawnParkHostFull)
			f.h.wakeParkedSpawns(t.Context(), true)
			if !scannedSpawn(t, f.h, got.Request.RequestID, now) {
				t.Fatal("freed host capacity did not wake the request")
			}
		})
	}
}

func TestQuotaUnreadKeepsAttempt_T10117(t *testing.T) {
	for _, mode := range []string{"answer after the deadline", "deadline passes before the next pass", "stored deadline_exceeded"} {
		t.Run(mode, func(t *testing.T) {
			retryHK(t)
			clock := time.Now().UTC().Truncate(time.Second)
			h, nodes := quotaUnreadHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), &clock, map[string][]string{"desktop": {quotaUnreadA}, "machine-b": {quotaUnreadA}}, nil)
			task := quotaUnreadClaim(t, h, quotaUnreadTimingRequest())
			deadline := task.Deadline
			bound := quotaUnreadBind(t, h, task, 101180, "desktop", "sonnet", quotaUnreadA)
			var refused hubSpawnTask
			switch mode {
			case "answer after the deadline":
				refused = quotaUnreadAnswerLate(t, h, bound, nodes["desktop"], &clock, deadline.Add(time.Second))
			case "deadline passes before the next pass":
				refused = quotaUnreadAnswerLate(t, h, bound, nodes["desktop"], &clock, deadline.Add(-time.Second))
				clock = deadline.Add(time.Second)
			case "stored deadline_exceeded":
				// The deadline write clears the placed account; the saved
				// placement still names it.
				if err := h.notePlacementTrace(bound, fleet.PlacementTrace{Chosen: "desktop", Profile: "sonnet", AccountKey: quotaUnreadA}, ""); err != nil {
					t.Fatal(err)
				}
				sent := sentSpawnFixture(t, h.inbox.store, bound)
				clock = deadline.Add(time.Second)
				if !h.finishSpawnOutcome(sent, hubSpawnOutcome{RC: 124, Stage: "landing", Reason: "timeout"}) {
					t.Fatal("could not store the deadline outcome")
				}
				stale := parkedTask(t, h, task.Request.RequestID)
				if stale.Status != "deadline_exceeded" {
					t.Fatalf("want deadline_exceeded before reprobe, got %s", stale.Status)
				}
				refused = quotaUnreadDispatch(t, h, stale, nodes["desktop"], quotaUnreadAnswer(quotaUnreadStale))
			}
			if refused.Status != "accepted" || refused.Node != nil {
				t.Fatalf("refusal did not release the binding: status=%s node=%+v", refused.Status, refused.Node)
			}
			next := quotaUnreadPlace(t, h, refused, "machine-b")
			if next.Request.RequestID != task.Request.RequestID || next.Job != task.Job || next.Attempt != task.Attempt {
				t.Fatalf("next binding is %s/%s/%d, want %s/%s/%d", next.Request.RequestID, next.Job, next.Attempt, task.Request.RequestID, task.Job, task.Attempt)
			}
		})
	}
}

func quotaUnreadResult() hubSpawnResult {
	return hubSpawnResult{RC: 4, Error: "spawn_failed", Stage: "placement", Retryable: true, StdoutTail: "stderr: quota gate: " + quotaUnreadStale + "\nFix: x"}
}

// refusedRow binds the fixture's request, stores it under status and hands
// the node result to the refusal path at the fixture's current clock.
func refusedRow(t *testing.T, f *quotaFullFixture, status string, result hubSpawnResult) (before, after hubSpawnTask) {
	t.Helper()
	bound := quotaUnreadBind(t, f.h, f.stored(t), 101190, "machine-a", "sonnet", quotaUnreadA)
	if _, err := f.h.inbox.store.db.ExecContext(t.Context(), `UPDATE spawn_operations SET status=? WHERE request_id=?`, status, bound.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	before = f.stored(t)
	moved, err := (&directSpawnTransport{h: f.h, task: before}).nextHostAfterRefusal(t.Context(), *before.Node, result)
	after = f.stored(t)
	if err != nil || !moved || after.Node != nil || after.Status != "accepted" || after.Attempt != before.Attempt {
		t.Fatalf("refusal did not release the binding: moved=%v err=%v status=%s node=%+v", moved, err, after.Status, after.Node)
	}
	return before, after
}

func TestQuotaUnreadUnbindDeadline_T10117(t *testing.T) {
	const wait = 10 * time.Minute
	for _, status := range []string{"dispatching", "reconciling", "deadline_exceeded"} {
		for _, at := range []time.Duration{time.Minute, wait + time.Minute, time.Hour - time.Minute, time.Hour, time.Hour + time.Minute} {
			t.Run(fmt.Sprintf("%s after %s", status, at), func(t *testing.T) {
				f := newQuotaFullFixture(t, quotaUnreadTimingRequest())
				expires := f.stored(t).Expires
				*f.clock = f.clock.Add(at)
				_, after := refusedRow(t, f, status, quotaUnreadResult())
				want := f.clock.Add(wait)
				if want.After(expires) {
					want = expires
				}
				if !after.Deadline.Equal(want) || !after.Expires.Equal(expires) {
					t.Fatalf("deadline=%v expires=%v, want deadline %v", after.Deadline, after.Expires, want)
				}
			})
		}
	}
	t.Run("a later stored deadline stays", func(t *testing.T) {
		f := newQuotaFullFixture(t, quotaUnreadTimingRequest())
		later := f.clock.Add(2 * wait)
		if _, err := f.h.inbox.store.db.ExecContext(t.Context(), `UPDATE spawn_operations SET deadline_ms=?`, later.UnixMilli()); err != nil {
			t.Fatal(err)
		}
		_, after := refusedRow(t, f, "dispatching", quotaUnreadResult())
		if !after.Deadline.Equal(later) {
			t.Fatalf("deadline moved earlier: %v, want %v", after.Deadline, later)
		}
	})
}

func TestQuotaUnreadAtExpiryEndsOnce_T10117(t *testing.T) {
	for _, over := range []time.Duration{0, time.Minute} {
		t.Run(over.String(), func(t *testing.T) {
			retryHK(t)
			clock := time.Now().UTC().Truncate(time.Second)
			h, nodes := quotaUnreadHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), &clock, map[string][]string{"desktop": {quotaUnreadA}, "machine-b": {quotaUnreadA}}, nil)
			task := quotaUnreadClaim(t, h, quotaUnreadTimingRequest())
			bound := quotaUnreadBind(t, h, task, 101200, "desktop", "sonnet", quotaUnreadA)
			refused := quotaUnreadAnswerLate(t, h, bound, nodes["desktop"], &clock, task.Expires.Add(over))
			if !refused.Deadline.Equal(task.Expires) {
				t.Fatalf("deadline=%v passed expires_at %v or fell short", refused.Deadline, task.Expires)
			}
			h.executeSpawnTask(t.Context(), refused)
			h.executeSpawnTask(t.Context(), refused)
			ended := parkedTask(t, h, task.Request.RequestID)
			if ended.Status != "given_up" || ended.Attempt != task.Attempt || !strings.Contains(ended.Outcome.Reason, "desktop: account="+quotaUnreadA) {
				t.Fatalf("want one given_up naming the refusal: status=%s attempt=%d reason=%q", ended.Status, ended.Attempt, ended.Outcome.Reason)
			}
			quotaUnreadNoticeCount(t, h, task, 1)
		})
	}
}

func TestOtherRefusalsKeepDeadline_T10117(t *testing.T) {
	// A renewal at this time would be visible: it is past accept + wait.
	const at = 5 * time.Minute
	pinned := quotaUnreadTimingRequest()
	for i := range pinned.Args {
		if pinned.Args[i] == "--host" {
			pinned.Args[i+1] = "machine-a"
		}
	}
	pinned.Args = append(pinned.Args, "--containment", "hk:10117", "--override-reason", "fixture pin")
	for _, tc := range []struct {
		name    string
		request fleet.Submission
		result  hubSpawnResult
		status  string
	}{
		{"full quota", quotaUnreadTimingRequest(), hubSpawnResult{RC: 3, Error: "spawn_failed", Stage: "placement", Retryable: true, StdoutTail: quotaFullTail(time.Time{})}, "dispatching"},
		{"launch proof fault", quotaUnreadTimingRequest(), hubSpawnResult{RC: 70, Error: "launch_proof_failed", Stage: "placement", Retryable: true}, "dispatching"},
		{"launch fault on a pinned host", pinned, shellStartFaultResult(), "reconciling"},
		{"host refusal", quotaUnreadTimingRequest(), hubSpawnResult{RC: 2, Error: "cwd_unmapped", Stage: "placement", Retryable: true}, "dispatching"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQuotaFullFixture(t, tc.request)
			*f.clock = f.clock.Add(at)
			before, after := refusedRow(t, f, tc.status, tc.result)
			if !after.Deadline.Equal(before.Deadline) {
				t.Fatalf("deadline moved from %v to %v", before.Deadline, after.Deadline)
			}
		})
	}
}
