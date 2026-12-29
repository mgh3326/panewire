package fleet

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hk 11668: the reason, the advice and the agent row of the stale-pane notice
// (docs/pane-sweep.md, "Panes left without use").

// A spawn record's older role name is read as the sweep folds it.
func TestStalePaneReasonOfAnOlderRoleName_hk11668(t *testing.T) {
	for _, role := range []string{"worker", "tester", "counsel"} {
		t.Run(role, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.leftJob("j", role)
			putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "j", "role": role})
			// A report name that is a directory keeps the sweep from ending a
			// consult.
			if err := os.Mkdir(filepath.Join(f.a.Jobs, "j", "report.md"), 0700); err != nil {
				t.Fatal(err)
			}
			panes := f.stalePass(f.activity("j").Add(24 * time.Hour))
			wantToldOnce(t, f, panes, "j", "owner", "no end recorded")
			if panes[0].Role != role {
				t.Fatalf("role = %q, want it as recorded", panes[0].Role)
			}
		})
	}
}

// The notice offers only the commands that can work for the job.
func TestStalePaneAdvice_hk11668(t *testing.T) {
	const done = "Finish the job with `panewire done`, or close "
	for _, tc := range []struct {
		name, owner, told, want string
		keep, ended             bool
	}{
		{name: "owner and live", owner: "owner", told: "owner",
			want: done + "it with `panewire jobs close --lane owner --job j`"},
		{name: "owner and ended", owner: "owner", told: "owner", ended: true,
			want: "Close it with `panewire jobs close --lane owner --job j`"},
		{name: "no owner", told: "operator-desk",
			want: done + "the pane by hand on that host, because `jobs close` refuses it: no owner lane"},
		{name: "no owner and ended", told: "operator-desk", ended: true,
			want: "Close the pane by hand on that host, because `jobs close` refuses it: no owner lane"},
		{name: "keep", owner: "owner", told: "owner", keep: true,
			want: done + "the pane by hand on that host, because `jobs close` refuses it: --keep"},
		{name: "keep and ended", owner: "owner", told: "owner", keep: true, ended: true,
			want: "Close the pane by hand on that host, because `jobs close` refuses it: --keep"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			claim := map[string]any{"task_id": "7", "role": "builder"}
			if tc.owner != "" {
				claim["owner_lane"] = tc.owner
			}
			putEvent(t, f.a, "j", "job.claim", claim)
			putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "label": "j", "keep": tc.keep})
			if tc.ended {
				// A --keep job is completed. Any other is joined: an end record
				// the sweep does not close a pane for.
				kind := "job.joined"
				if tc.keep {
					kind = "job.completed"
				}
				putEvent(t, f.a, "j", kind, map[string]any{})
			}
			f.status["p-j"], f.names["p-j"] = "idle", "j"
			panes := f.stalePass(f.activity("j").Add(24 * time.Hour))
			notices := f.findings()
			if len(panes) != 1 || len(notices) != 1 || emitArg(notices[0], "--lane") != tc.told {
				t.Fatalf("rows %+v, notices %q; %s", panes, notices, f.warnings())
			}
			text := emitArg(notices[0], "--text")
			if !strings.HasSuffix(text, "not closed: role not swept. "+tc.want) {
				t.Fatalf("notice text = %q, want it to end %q", text, tc.want)
			}
		})
	}
}

// The agent row is found by the ledger's label and the recorded pane; the list
// and the notice still name the job id.
func TestStalePaneIsFoundByItsLabel_hk11668(t *testing.T) {
	seed := map[string]func(t *testing.T, f *paneSweepFixture){
		"spawn record": func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.claim", map[string]any{"owner_lane": "owner", "role": "builder", "agent_label": "claimed"})
			putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "label": "the-label"})
		},
		"cleanup record": func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.claim", map[string]any{"owner_lane": "owner", "role": "builder", "agent_label": "claimed"})
			putEvent(t, f.a, "j", "job.cleanup_refused", map[string]any{"pane_id": "p-j", "label": "the-label"})
			putEvent(t, f.a, "j", "job.cleanup_pending", map[string]any{"pane_id": "p-j"})
		},
		"claim of a cleanup record with no label": func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.claim", map[string]any{"owner_lane": "owner", "role": "builder", "agent_label": "the-label"})
			putEvent(t, f.a, "j", "job.cleanup_pending", map[string]any{"pane_id": "p-j"})
		},
	}
	for record, events := range seed {
		for _, tc := range []struct {
			name   string
			agents map[string]string // pane to agent name
			listed bool
		}{
			{name: "one row of the label", agents: map[string]string{"p-j": "the-label"}, listed: true},
			{name: "a row of the job id", agents: map[string]string{"p-j": "j"}},
			{name: "two rows of the label", agents: map[string]string{"p-j": "the-label", "p-2": "the-label"}},
			{name: "the label in another pane", agents: map[string]string{"p-2": "the-label"}},
		} {
			t.Run(record+"/"+tc.name, func(t *testing.T) {
				f := newPaneSweepFixture(t)
				events(t, f)
				for pane, name := range tc.agents {
					f.status[pane], f.names[pane] = "idle", name
				}
				at := f.activity("j").Add(24 * time.Hour)
				panes := f.stalePass(at)
				if !tc.listed {
					if len(panes) != 0 || len(f.findings()) != 0 {
						t.Fatalf("rows %+v, notices %q; %s", panes, f.findings(), f.warnings())
					}
					return
				}
				if len(panes) != 1 || panes[0].Job != "j" || len(f.findings()) != 1 || len(f.staleRecords("j")) != 1 {
					t.Fatalf("rows %+v, notices %q; %s", panes, f.findings(), f.warnings())
				}
				if text := emitArg(f.findings()[0], "--text"); !strings.Contains(text, "left without use: job j, ") {
					t.Fatalf("notice text = %q", text)
				}
				f.restart()
				if again := f.stalePass(at.Add(time.Hour)); len(again) != 1 || len(f.findings()) != 1 {
					t.Fatalf("told again: rows %+v, notices %q", again, f.findings())
				}
			})
		}
	}
}

// A later job takes an older one's label and pane id: the agent there is the
// later job's, so the older one is never listed against it.
func TestStalePaneOfAUsedLabelBelongsToTheNewestJob_hk11668(t *testing.T) {
	// The older job sorts first and the newer last, then the other way round.
	for _, ids := range [][2]string{{"a-old", "z-new"}, {"z-old", "a-new"}} {
		old, later := ids[0], ids[1]
		for _, tc := range []struct {
			name   string
			newer  func(t *testing.T, f *paneSweepFixture, at time.Time)
			listed bool
		}{
			{name: "newer job left too", newer: func(*testing.T, *paneSweepFixture, time.Time) {}, listed: true},
			{name: "newer job in use", newer: func(t *testing.T, f *paneSweepFixture, at time.Time) {
				putEventAt(t, f.a, later, "job.reprompted", map[string]any{}, at.Add(-time.Hour))
			}},
			{name: "newer job is a lead", newer: func(t *testing.T, f *paneSweepFixture, at time.Time) {
				putEventAt(t, f.a, later, "job.spawned", map[string]any{"pane_id": "p-j", "label": "shared", "role": "lead"}, at.Add(-47*time.Hour))
			}},
		} {
			t.Run(old+"/"+tc.name, func(t *testing.T) {
				f := newPaneSweepFixture(t)
				at := staleStart.Add(49 * time.Hour)
				for i, id := range []string{old, later} {
					when := staleStart.Add(time.Duration(i) * time.Hour)
					if err := os.MkdirAll(filepath.Join(f.a.Jobs, id, "events"), 0700); err != nil {
						t.Fatal(err)
					}
					putEventAt(t, f.a, id, "job.claim", map[string]any{"owner_lane": "owner-" + id, "role": "builder"}, when)
					putEventAt(t, f.a, id, "job.spawned", map[string]any{"pane_id": "p-j", "label": "shared"}, when)
				}
				tc.newer(t, f, at)
				f.status["p-j"], f.names["p-j"] = "idle", "shared"
				panes := f.stalePass(at)
				if !tc.listed {
					if len(panes) != 0 || len(f.findings()) != 0 {
						t.Fatalf("rows %+v, notices %q", panes, f.findings())
					}
					return
				}
				if len(panes) != 1 || panes[0].Job != later || len(f.findings()) != 1 || emitArg(f.findings()[0], "--lane") != "owner-"+later {
					t.Fatalf("rows %+v, notices %q, want only %s", panes, f.findings(), later)
				}
			})
		}
	}
}

// A recorded tab that is not the row's means the pane id was used again.
func TestStalePaneInAnotherTabIsNotTheJobs_hk11668(t *testing.T) {
	for tab, listed := range map[string]bool{"t-p-j": true, "t-earlier": false} {
		t.Run(tab, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.leftJob("j", "builder")
			putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "tab_id": tab, "label": "j"})
			panes := f.stalePass(f.activity("j").Add(24 * time.Hour))
			if (len(panes) == 1) != listed || (len(f.findings()) == 1) != listed {
				t.Fatalf("rows %+v, notices %q, want listed %v", panes, f.findings(), listed)
			}
		})
	}
}

// The completed-author notice gives the job's real age at a no-PR close.
func TestCompletedAuthorWithNoPRNoticeGivesItsAge_hk11668(t *testing.T) {
	r := newHK10036(t, hk10036Options{})
	r.g.originTip = hk10036Tip
	r.passAt(t, r.completedAt(t).Add(22*time.Hour+59*time.Minute))
	r.wantClosed(t)
	notices := r.f.ownerNotices()
	if len(notices) != 1 {
		t.Fatalf("owner notices = %q, want one", notices)
	}
	if text := emitArg(notices[0], "--text"); !strings.Contains(text, "no PR recorded, completed 22h ago; ") {
		t.Fatalf("notice text = %q", text)
	}
}
