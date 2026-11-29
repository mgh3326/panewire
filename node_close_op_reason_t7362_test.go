package panewire

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 7362: a guarded close the pane check refused says which rule refused it, so
// the hub's owner notice can name it. The worktree rules already did; the pane
// rules left the reason empty, which the hub reported as close_refused.

func TestGuardedCloseRefusedByThePaneNamesItsRule_t7362(t *testing.T) {
	work, origin, commit := handoverRepo(t)
	inbox := t.TempDir()
	// The pane moved on from the stop's sequence (5) to 7 before the close.
	row := `{"pane_id":"w1:p1","name":"job-a","agent_status":"blocked","agent":"claude","cwd":"` + work + `","tab_id":"t1","state_change_seq":7}`
	fake := &nodeFakeHerdr{agents: []string{nodeAgentList(row)}, read: nodeReapScreen("Choose an option\n")}
	client := closeOpNode(t, inbox, fake)
	receipt, _ := json.Marshal(map[string]any{"kind": "job.spawned", "payload": map[string]any{"pane_id": "w1:p1", "label": "job-a", "role": "implementer", "herdr_session": "fleet", "cwd": work}})
	if err := os.WriteFile(filepath.Join(inbox, "jobs", closeOpJob, "events", closeOpAttempt), receipt, 0600); err != nil {
		t.Fatal(err)
	}
	args := closeOpArgs("op-moved-7362")
	args["cwd"] = work
	args["agent_status"] = "blocked"
	args["handover"] = map[string]any{"origin": origin, "branch": "wk/task", "commit": commit}
	args["stop_seq"] = 5
	result, code := nodeRun(t, client, nodeCommandPaneCloseOp, args)
	if code != "" || result["outcome"] != fleet.CloseOpRefused || result["reason"] != handoverPaneChanged {
		t.Fatalf("result=%v code=%q, want refused with reason %s", result, code, handoverPaneChanged)
	}
	if fake.called("pane", "close") != 0 {
		t.Fatalf("refused close ran herdr close: %v", fake.calls)
	}
}

func TestHandoverPaneRefusalReasonNamesOnlyThePaneRules_t7362(t *testing.T) {
	for outcome, want := range map[string]string{
		nodePaneChanged:      handoverPaneChanged,
		nodePaneQuestionOpen: handoverQuestionOpen,
		nodePaneGone:         "",
		fleet.CloseOpRefused: "",
	} {
		if got := handoverPaneRefusalReason(outcome); got != want {
			t.Fatalf("handoverPaneRefusalReason(%q)=%q, want %q", outcome, got, want)
		}
	}
}
