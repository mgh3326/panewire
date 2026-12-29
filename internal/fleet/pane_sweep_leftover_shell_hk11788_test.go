package fleet

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// The recovery of a leftover shell's close whose task opened again holds the
// worktree, waits for hk, and an open PR's shell is no kept pane in the metric
// (hk 11788, docs/pane-sweep.md, "Leftover shells").

// reopened is closedButNotReaped with its task open again.
func reopened(t *testing.T) (*paneSweepFixture, *shellHerdr, string, func(state string, err error)) {
	t.Helper()
	f, h, pane, task := closedButNotReaped(t)
	task("developing", nil)
	return f, h, pane, task
}

func (f *paneSweepFixture) cwdOf(id string) string {
	f.t.Helper()
	j, err := f.a.job(id)
	if err != nil {
		f.t.Fatal(err)
	}
	return str(j.Receipt, "cwd")
}

// holds is the names of the records that hold id's worktree.
func (f *paneSweepFixture) holds(id string) []string {
	f.t.Helper()
	entries, err := os.ReadDir(silentWorktreeHoldDir(f.a, f.cwdOf(id)))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		f.t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func (f *paneSweepFixture) intentOpen(id string) bool {
	f.t.Helper()
	j, err := f.a.job(id)
	if err != nil {
		f.t.Fatal(err)
	}
	_, open := paneSweepEndIntent(j)
	return open
}

func TestPaneSweepHoldsTheWorktreeOfARecoveredLeftoverShell_hk11788(t *testing.T) {
	f, _, pane, task := reopened(t)
	f.passAt(f.now.Add(time.Hour))
	shellClosedOnce(t, f, "j", pane, 0)
	// restart forgets the work root, so it is the checkout's parent.
	daily := &CheckoutSweep{WorkRoot: filepath.Dir(f.cwdOf("j")), TaskState: f.sweeper.TaskState, OrphanRecords: f.store,
		OrphanOwner: func(string) CheckoutOrphan { return CheckoutOrphan{} }}
	verdict := func() string {
		t.Helper()
		rows, err := daily.Pass(t.Context(), f.a)
		if err != nil || len(rows) != 1 {
			t.Fatalf("rows %+v, %v", rows, err)
		}
		return rows[0].Outcome + " " + rows[0].Reason
	}
	if got := verdict(); got != "kept task_open_kept" {
		t.Fatalf("checkout sweep with the task open: %s; %q", got, f.info)
	}
	task("deployed", nil)
	daily.TaskState = f.sweeper.TaskState
	if got := verdict(); got != "removed " {
		t.Fatalf("checkout sweep with the task ended: %s; %q", got, f.info)
	}
}

func TestPaneSweepWaitsToReapUntilTheWorktreeIsHeld_hk11788(t *testing.T) {
	f, _, pane, _ := reopened(t)
	// A file where the directory belongs: the hold cannot be written.
	holds := filepath.Dir(silentWorktreeHoldDir(f.a, f.cwdOf("j")))
	if err := os.WriteFile(holds, nil, 0600); err != nil {
		t.Fatal(err)
	}
	f.passAt(f.now.Add(time.Hour))
	if f.reaped("j") != nil || !f.intentOpen("j") || f.store.records["j"]["state"] != "spawned" {
		t.Fatalf("reaped %v, intent open %v, record %v; %q", f.reaped("j"), f.intentOpen("j"), f.store.records["j"], f.info)
	}
	if !f.infoHas("task pane kept", "job=j", "reason=worktree_hold_failed") {
		t.Fatalf("info lines = %q", f.info)
	}
	if err := os.Remove(holds); err != nil {
		t.Fatal(err)
	}
	f.passAt(f.now.Add(time.Hour))
	shellClosedOnce(t, f, "j", pane, 0)
	if got := f.holds("j"); !slices.Equal(got, []string{"j.json"}) {
		t.Fatalf("holds = %v", got)
	}
}

func TestPaneSweepKeepsARecoveredJobUntilHKHasItsEnd_hk11788(t *testing.T) {
	f, _, pane, _ := reopened(t)
	waits := func(step string) {
		t.Helper()
		if f.reaped("j") != nil || !f.intentOpen("j") || f.store.records["j"]["state"] != "spawned" {
			t.Fatalf("%s: reaped %v, intent open %v, record %v; %q", step, f.reaped("j"), f.intentOpen("j"), f.store.records["j"], f.info)
		}
		if got := f.holds("j"); !slices.Equal(got, []string{"j.json"}) {
			t.Fatalf("%s: holds = %v", step, got)
		}
		// The pane is closed, so no open one is counted.
		if metric := readPaneSweepMetric(t, f.a); strings.Contains(metric, "panewire_ended_job_panes_open{") {
			t.Fatalf("%s: metric = %s", step, metric)
		}
	}
	f.store.getErr = errors.New("hk unavailable")
	f.passAt(f.now.Add(time.Hour))
	waits("read failed")
	f.store.getErr, f.store.putErr = nil, errors.New("hk unavailable")
	f.passAt(f.now.Add(time.Hour))
	waits("write failed")
	f.store.putErr = nil
	f.passAt(f.now.Add(time.Hour))
	shellClosedOnce(t, f, "j", pane, 0)
	if state := f.store.records["j"]["state"]; state != "completed" {
		t.Fatalf("hk record = %v", state)
	}
}

func TestPaneSweepReapsARecoveredJobHKNeedsNoEndFor_hk11788(t *testing.T) {
	for name, set := range map[string]func(f *paneSweepFixture){
		"the record is ended": func(f *paneSweepFixture) {
			f.store.records["j"]["state"] = "completed"
			f.store.putErr = errors.New("hk unavailable")
		},
		"the job was reassigned": func(f *paneSweepFixture) { f.store.putErr = errJobReassigned },
		"the grant is another's": func(f *paneSweepFixture) {
			f.store.putErr = &BackendError{Status: http.StatusConflict, Code: "job_owner_mismatch"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, _, pane, _ := reopened(t)
			set(f)
			f.passAt(f.now.Add(time.Hour))
			shellClosedOnce(t, f, "j", pane, 0)
		})
	}
}

// The recovery is refused after it wrote its hold, on its first pass or after
// one that only waited for hk: its hold goes, another job's stays.
func TestPaneSweepDropsTheHoldOfARefusedRecovery_hk11788(t *testing.T) {
	for name, tc := range map[string]struct {
		refuse func(h *shellHerdr, pane string)
		intent bool // the refusal leaves the close intent
	}{
		"another pane has the id": {func(h *shellHerdr, pane string) {
			h.panes = append(h.panes, Pane{Pane: pane, Tab: "t-other"})
			h.tabs = append(h.tabs, Tab{ID: "t-other", Label: "other"})
		}, true},
		"an agent has the job's name": {func(h *shellHerdr, _ string) {
			h.agents = append(h.agents, Agent{Pane: "p-other", Tab: "t-other", Name: "agent-j", Status: "working"})
		}, true},
		"the pane was never closed": {func(h *shellHerdr, pane string) { h.rows(strings.TrimPrefix(pane, "p-")) }, false},
		"herdr cannot be read": {func(h *shellHerdr, _ string) {
			h.fail["pane list"] = Result{Code: 1, Err: "pane list failed"}
		}, true},
	} {
		for _, waited := range []bool{false, true} {
			title := name
			if waited {
				title += " after a wait for hk"
			}
			t.Run(title, func(t *testing.T) {
				f, h, pane, _ := reopened(t)
				other := Job{ID: "k", Receipt: map[string]any{"cwd": f.cwdOf("j")}}
				if err := f.a.holdSilentWorktree(other, "43"); err != nil {
					t.Fatal(err)
				}
				if waited {
					f.store.putErr = errors.New("hk unavailable")
					f.passAt(f.now.Add(time.Hour))
					if got := f.holds("j"); !slices.Equal(got, []string{"j.json", "k.json"}) {
						t.Fatalf("holds = %v; %q", got, f.info)
					}
					f.store.putErr = nil
				}
				tc.refuse(h, pane)
				f.passAt(f.now.Add(time.Hour))
				if f.reaped("j") != nil || f.intentOpen("j") != tc.intent {
					t.Fatalf("reaped %v, intent open %v; %q", f.reaped("j"), f.intentOpen("j"), f.info)
				}
				if got := f.holds("j"); !slices.Equal(got, []string{"k.json"}) {
					t.Fatalf("holds = %v; %q", got, f.info)
				}
			})
		}
	}
}

func TestPaneSweepDoesNotCountAnOpenPRShell_hk11788(t *testing.T) {
	f := newPaneSweepFixture(t)
	g := newSweepGitFake(t)
	f.withGit(g)
	f.job("j", "implementer", "42", map[string]any{"cwd": g.worktree(t, "j-checkout")})
	f.tasks["42"], f.category["42"] = "developing", "started"
	f.prChanges["42"] = []PRChange{{Number: 7, State: "open", Head: paneSweepTestHead}}
	h := newShellHerdr(f)
	h.shell("j")
	putEvent(t, f.a, "j", "job.revoked", map[string]any{})
	first := f.now
	f.passAt(first)
	f.passAt(first.Add(48 * time.Hour))
	shellKept(t, f, "j")
	if !f.infoHas("task pane kept", "job=j", "reason=open_pr") || !f.infoHas("ended job panes open", "open=0") {
		t.Fatalf("info lines = %q", f.info)
	}
	if metric := readPaneSweepMetric(t, f.a); strings.Contains(metric, "panewire_ended_job_panes_open{") {
		t.Fatalf("metric = %s", metric)
	}
}
