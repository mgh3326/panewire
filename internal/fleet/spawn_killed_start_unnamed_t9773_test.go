package fleet

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"
)

// hk 9773: the restart settle's close accepts an unnamed devin or cmd row. The
// proof a killed agent start and an unstarted spawn use does not: there the row
// must still bear the job's name.
func TestKilledAgentStartProofRefusesUnnamedRow_t9773(t *testing.T) {
	spawn := Spawn{Label: "label-a", CWD: "/work/a"}
	for _, tc := range []struct {
		name, agentName string
		refused         bool
	}{
		{"named row", "label-a", false},
		{"unnamed devin row", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeRunner{Do: func(c Command) Result {
				switch strings.Join(c.Args, " ") {
				case "agent list":
					return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","tab_id":"w:t1","name":"` + tc.agentName + `","agent":"devin","agent_status":"idle","cwd":"/work/a"}]}}`}
				case "pane list":
					return Result{Out: `{"result":{"panes":[{"pane_id":"w:p1","tab_id":"w:t1","cwd":"/work/a"}]}}`}
				case "tab list":
					return Result{Out: `{"result":{"tabs":[{"tab_id":"w:t1","label":"label-a"}]}}`}
				}
				return Result{Code: 1, Err: "unexpected call"}
			}}
			a := &App{Runner: f, Bins: map[string]string{}, Sleep: func(context.Context, time.Duration) error { return nil }, Now: time.Now, Out: io.Discard, Err: io.Discard}
			if err := a.proveKilledAgentStart(t.Context(), spawn, "w:t1", "w:p1"); (err != nil) != tc.refused {
				t.Fatalf("proveKilledAgentStart = %v, want refused %t", err, tc.refused)
			}
			if err := a.unstartedSpawnPane(t.Context(), spawn, "w:t1", "w:p1"); err == nil {
				t.Fatal("unstartedSpawnPane accepted a pane that runs an agent")
			}
		})
	}
}
