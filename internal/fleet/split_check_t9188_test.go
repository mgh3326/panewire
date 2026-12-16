package fleet

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

// hk 9188: a worker spawn bound to an hk task expected to take a day or more
// needs a recorded split reason (decision 594). The fixtures are the hk 9190
// ones (splitReasonFixture); no test touches a live hk or hub.

// splitCheckRefusal is the refusal for task 42 at 24h0m0s, spelled out so a
// change to the line fails here.
const splitCheckRefusal = "refused: hk task 42 expects 24h0m0s, one day or more (decision 594): add --split-reason '<why this ticket cannot be split>' once; later spawns of this task reuse it"

// splitCheckTask is task 42 with extra JSON members, each led by a comma.
func splitCheckTask(extra string) string {
	return `{"id":42,"title":"split target (grade B, T1)","state":"ready","project":"panewire","refs":{}` + extra + `}`
}

const splitCheckCovered = `,"kind":"implement","expected":"24h0m0s"`

// Plan answers a dry run as a hub that supports plan requests.
func (h *splitReasonHub) Plan(context.Context, Submission) (SpawnPlan, error) {
	return SpawnPlan{Host: "h1", Output: "hub plan\n"}, nil
}

func splitCheckFixture(t *testing.T) (*App, Spawn, *splitReasonHub, *spawnHK, *bytes.Buffer) {
	t.Helper()
	a, s, hub, hk := splitReasonFixture(t)
	hk.SetTask("42", splitCheckTask(splitCheckCovered))
	errOut := &bytes.Buffer{}
	a.Err = errOut
	return a, s, hub, hk, errOut
}

// splitCheckWork points task 42 at the fixture's worktree and brief, so that
// `panewire work 42` builds a spawn of it.
func splitCheckWork(hk *spawnHK, s Spawn) {
	hk.SetTask("42", splitCheckTask(splitCheckCovered+fmt.Sprintf(`,"refs":{"worktree":%q,"brief_path":%q}`, s.CWD, s.Prompt)))
}

func splitCheckRoutes(hk *spawnHK, prefix string) int {
	n := 0
	for _, route := range hk.Routes() {
		if strings.HasPrefix(route, prefix) {
			n++
		}
	}
	return n
}

// splitCheckNoWrite fails when hk received anything but a read.
func splitCheckNoWrite(t *testing.T, hk *spawnHK) {
	t.Helper()
	for _, r := range hk.Requests() {
		if r.Method != http.MethodGet {
			t.Fatalf("hk write: %s", r.Route())
		}
	}
}

func requireSplitRefusal(t *testing.T, err error) {
	t.Helper()
	if err == nil || ErrorCode(err) != exitUsage || err.Error() != splitCheckRefusal {
		t.Fatalf("exit %d err %v, want exit %d %q", ErrorCode(err), err, exitUsage, splitCheckRefusal)
	}
}

// Acceptance 1 and 7: a covered spawn without a reason is refused before the
// request is saved or reaches the hub, and the refusal has its own code.
func TestSplitCheckRefusesACoveredSpawnWithoutReason(t *testing.T) {
	for _, tc := range []struct {
		name, role, task, flag string
	}{
		{"implementer", "implementer", splitCheckCovered, "42"},
		{"default role", "", splitCheckCovered, "42"},
		{"kind absent", "implementer", `,"expected":"24h0m0s"`, "42"},
		{"leading zeros", "implementer", splitCheckCovered, "0042"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, hub, hk, errOut := splitCheckFixture(t)
			hk.SetTask("42", splitCheckTask(tc.task))
			s.Role, s.Task = tc.role, tc.flag
			err := a.SubmitSpawn(t.Context(), s)
			requireSplitRefusal(t, err)
			if len(hub.got) != 0 {
				t.Fatalf("hub submissions: %d, want 0", len(hub.got))
			}
			if a.hasSubmissionReceipt(s.Job) {
				t.Fatal("a refused spawn saved a submission")
			}
			splitCheckNoWrite(t, hk)
			if errOut.Len() != 0 {
				t.Fatalf("stderr %q, want none", errOut.String())
			}
			const hint = "Add --split-reason TEXT once for this task (why it cannot be split), then retry; later spawns reuse it."
			if code := SpawnRefusalCode(err.Error(), ErrorCode(err)); code != "split_reason_required" {
				t.Fatalf("refusal code %q", code)
			}
			if fix := SpawnRefusalFix(err); fix != hint {
				t.Fatalf("refusal hint %q", fix)
			}
		})
	}
	t.Run("panewire work", func(t *testing.T) {
		a, s, hub, hk, _ := splitCheckFixture(t)
		splitCheckWork(hk, s)
		requireSplitRefusal(t, a.Run(t.Context(), []string{"work", "42", "--owner", "parent"}))
		if len(hub.got) != 0 || a.hasSubmissionReceipt("task42-work") {
			t.Fatalf("hub submissions %d, receipt %v; want neither", len(hub.got), a.hasSubmissionReceipt("task42-work"))
		}
		// The same command goes through once it gives the reason, so nothing
		// but the rule stopped it.
		if err := a.Run(t.Context(), []string{"work", "42", "--owner", "parent", "--split-reason", "x"}); err != nil {
			t.Fatal(err)
		}
		if len(hub.got) != 1 {
			t.Fatalf("hub submissions: %d, want 1", len(hub.got))
		}
	})
}

// Acceptance 2 and 3: the reason is recorded once and a later spawn of the task
// reuses it without the flag.
func TestSplitCheckReasonThenLaterSpawnReusesIt(t *testing.T) {
	a, s, hub, hk, errOut := splitCheckFixture(t)
	s.SplitReason = "x"
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	rec := storedSplitReason(t, hk, "spawn-split-reason/42")
	if len(hub.got) != 1 || len(rec.Reasons) != 1 || rec.Reasons[0].Text != "x" || len(rec.Spawns) != 1 {
		t.Fatalf("hub %d reasons %+v spawns %+v, want one of each with reason x", len(hub.got), rec.Reasons, rec.Spawns)
	}
	// The submit preflight reads the task once; the check and the record step
	// share the one other read.
	if n := splitCheckRoutes(hk, "GET /v1/tasks/42"); n != 2 {
		t.Fatalf("task reads: %d, want 2", n)
	}

	s.SplitReason, s.Job, s.Label = "", "job-b", "job-b"
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	rec = storedSplitReason(t, hk, "spawn-split-reason/42")
	if len(hub.got) != 2 || len(rec.Reasons) != 1 || len(rec.Spawns) != 2 {
		t.Fatalf("hub %d reasons %d spawns %d, want 2, 1 and 2", len(hub.got), len(rec.Reasons), len(rec.Spawns))
	}
	if rec.Spawns[1].Job != "job-b" || rec.Spawns[1].Request != hub.got[1].RequestID {
		t.Fatalf("second spawn %+v, want job-b under request %s", rec.Spawns[1], hub.got[1].RequestID)
	}
	if errOut.Len() != 0 {
		t.Fatalf("stderr %q, want none", errOut.String())
	}
}

// Acceptance 4: a spawn the rule does not cover is submitted and makes no
// document call.
func TestSplitCheckLeavesUncoveredSpawnsAlone(t *testing.T) {
	for _, tc := range []struct {
		name, task string
		change     func(*Spawn)
		// reads is the task reads of the whole submit: the preflight's, and
		// the rule's when only the task can say the spawn is uncovered.
		reads int
	}{
		{"expected 23h59m", `,"kind":"implement","expected":"23h59m0s"`, func(*Spawn) {}, 2},
		{"expected absent", `,"kind":"implement"`, func(*Spawn) {}, 2},
		{"research", `,"kind":"research","expected":"48h0m0s"`, func(*Spawn) {}, 2},
		{"consult", splitCheckCovered, func(s *Spawn) { s.Role = "consult" }, 1},
		{"reviewer", splitCheckCovered, func(s *Spawn) { s.Role = "reviewer" }, 1},
		{"no task", splitCheckCovered, func(s *Spawn) { s.Task, s.ParentJob = "", "parent-job" }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, hub, hk, errOut := splitCheckFixture(t)
			hk.SetTask("42", splitCheckTask(tc.task))
			tc.change(&s)
			if err := a.SubmitSpawn(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			if len(hub.got) != 1 {
				t.Fatalf("hub submissions: %d, want 1", len(hub.got))
			}
			for _, route := range hk.Routes() {
				if strings.Contains(route, "/v1/documents") {
					t.Fatalf("document call for an uncovered spawn: %s", route)
				}
			}
			if n := splitCheckRoutes(hk, "GET /v1/tasks/42"); n != tc.reads {
				t.Fatalf("task reads: %d, want %d", n, tc.reads)
			}
			if strings.Contains(errOut.String(), "split-reason") {
				t.Fatalf("stderr %q, want no split-reason line", errOut.String())
			}
		})
	}
}

// Acceptance 5: an hk that cannot answer never refuses; one line says the check
// was skipped.
func TestSplitCheckSkipsWhenHKCannotAnswer(t *testing.T) {
	const docRoute = "GET /v1/documents/spawn-split-reason%2F42"
	for _, tc := range []struct {
		name, reason string
		arrange      func(*spawnHK)
		want         string
	}{
		{"document 500", "", func(hk *spawnHK) {
			hk.Handle(hkFails(docRoute, http.StatusInternalServerError, `{"error":"internal"}`))
		}, "split-reason check skipped for task 42: handoffkeep: "},
		{"document unreadable", "", func(hk *spawnHK) {
			hk.SetDoc("spawn-split-reason/42", `{"schema":"something-else"}`)
		}, "split-reason check skipped for task 42: stored document is not a spawn-split-reason/v1 record"},
		{"task 500", "", func(hk *spawnHK) {
			hk.Handle(hkFails("GET /v1/tasks/42", http.StatusInternalServerError, `{"error":"internal"}`))
		}, "split-reason check skipped for task 42: handoffkeep: "},
		{"task 500 with a reason", "x", func(hk *spawnHK) {
			hk.Handle(hkFails("GET /v1/tasks/42", http.StatusInternalServerError, `{"error":"internal"}`))
		}, "split-reason check skipped for task 42: handoffkeep: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, hub, hk, errOut := splitCheckFixture(t)
			tc.arrange(hk)
			s.SplitReason = tc.reason
			if err := a.SubmitSpawn(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			if len(hub.got) != 1 {
				t.Fatalf("hub submissions: %d, want 1", len(hub.got))
			}
			if got := errOut.String(); !strings.HasPrefix(got, tc.want) || strings.Count(got, "\n") != 1 {
				t.Fatalf("stderr %q, want one line starting %q", got, tc.want)
			}
			splitCheckNoWrite(t, hk)
		})
	}
}

// Acceptance 6: a dry run applies the rule and writes nothing.
func TestSplitCheckDryRun(t *testing.T) {
	t.Run("no reason is refused", func(t *testing.T) {
		a, s, _, hk, _ := splitCheckFixture(t)
		splitCheckWork(hk, s)
		out := &bytes.Buffer{}
		a.Out = out
		requireSplitRefusal(t, a.Run(t.Context(), []string{"work", "42", "--owner", "parent", "--dry-run"}))
		if out.Len() != 0 {
			t.Fatalf("a refused dry run printed %q", out.String())
		}
		splitCheckNoWrite(t, hk)
	})
	t.Run("stored reason", func(t *testing.T) {
		a, s, hub, hk, _ := splitCheckFixture(t)
		hk.SetDoc("spawn-split-reason/42", `{"schema":"spawn-split-reason/v1","task":42,"project":"panewire","expected":"24h0m0s",`+
			`"reasons":[{"text":"x","at":"2026-01-01T00:00:00Z","job":"j1"}],"spawns":[]}`)
		a.Config.Hub = map[string]any{"hub_url": "http://hub.invalid"}
		out := &bytes.Buffer{}
		a.Out = out
		if err := a.previewSpawn(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), "split-reason: would record for task 42 (stored reason)\n") || !strings.HasSuffix(out.String(), "hub plan\n") {
			t.Fatalf("dry-run output %q", out.String())
		}
		if len(hub.got) != 0 {
			t.Fatalf("hub submissions: %d, want 0", len(hub.got))
		}
		splitCheckNoWrite(t, hk)
	})
}

// A replay of an accepted request is not refused when the task has become
// covered since, and a command that differs from the saved one is still not
// sent.
func TestSplitCheckLetsASavedSubmissionReplay(t *testing.T) {
	a, s, hub, hk, errOut := splitCheckFixture(t)
	hk.SetTask("42", splitCheckTask(`,"kind":"implement","expected":"23h59m0s"`))
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	hk.SetTask("42", splitCheckTask(splitCheckCovered))
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatalf("replay of a saved submission: %v", err)
	}
	if len(hub.got) != 2 || hub.got[1].RequestID != hub.got[0].RequestID {
		t.Fatalf("hub submissions %+v, want the saved request twice", hub.got)
	}
	splitCheckNoWrite(t, hk)
	if errOut.Len() != 0 {
		t.Fatalf("stderr %q, want none", errOut.String())
	}

	s.Containment = "hk:13"
	err := a.SubmitSpawn(t.Context(), s)
	if ErrorCode(err) != exitDuplicate || len(hub.got) != 2 {
		t.Fatalf("changed command: exit %d err %v, hub submissions %d; want exit %d and 2", ErrorCode(err), err, len(hub.got), exitDuplicate)
	}
}

// An answer that names another task decides nothing: the check is skipped, not
// judged by that task's kind and expected duration.
func TestSplitCheckSkipsAnAnswerForAnotherTask(t *testing.T) {
	a, s, hub, hk, errOut := splitCheckFixture(t)
	hk.SetTask("42", `{"id":43,"title":"another (grade B, T1)","state":"ready","project":"panewire","kind":"implement","expected":"24h0m0s","refs":{}}`)
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if len(hub.got) != 1 {
		t.Fatalf("hub submissions: %d, want 1", len(hub.got))
	}
	if got, want := errOut.String(), "split-reason check skipped for task 42: task response ID mismatch\n"; got != want {
		t.Fatalf("stderr %q, want %q", got, want)
	}
	splitCheckNoWrite(t, hk)
}
