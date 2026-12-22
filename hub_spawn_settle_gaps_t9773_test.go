package panewire

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// hk 9773: three cases where the restart settle of a cut-off spawn left an idle
// own pane open and its row executing — the ledger writer's unpublished
// temporary file, the not-yet-named devin or cmd agent row, and herdr's stderr.

// wantCutOffClosed runs one settle and requires the recorded pane closed and
// the row lost as cut off before its brief.
func wantCutOffClosed(t *testing.T, f *settleFixture, herdr *nodeFakeHerdr) {
	t.Helper()
	settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal)
	result := f.stored(t)
	if settled != 1 || left != 0 || result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
		t.Fatalf("settled=%d left=%d stored=%+v, want lost: %s", settled, left, result, spawnLostCutOff)
	}
	if herdr.called("pane", "close", "w1:p1") != 1 || herdr.called("tab", "close") != 0 {
		t.Fatalf("want the recorded pane closed once: %v", herdr.calls)
	}
}

// wantCutOffLeftOpen runs one settle and requires nothing closed and the row
// still executing.
func wantCutOffLeftOpen(t *testing.T, f *settleFixture, herdr *nodeFakeHerdr) {
	t.Helper()
	if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 || f.stored(t) != nil {
		t.Fatalf("settled=%d left=%d stored=%+v, want the row left executing", settled, left, f.stored(t))
	}
	if herdr.called("pane", "close")+herdr.called("tab", "close") != 0 {
		t.Fatalf("a pane was closed: %v", herdr.calls)
	}
}

// plantEventFile writes a file as given into the fixture job's events directory.
func (f *settleFixture) plantEventFile(t *testing.T, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.jobs, "jobs", "job-a", "events", name), []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

// A dot name in the events directory is a record the ledger writer never
// published: it neither makes the ledger unreadable nor counts as an event,
// since nothing is typed before the writing commit returns.
func TestSpawnSettleUnpublishedRecordIsNotRead_t9773(t *testing.T) {
	for _, tc := range []struct {
		name string
		body func(requestID string) string
	}{
		{"empty", func(string) string { return "" }},
		{"a whole brief_submitting of this request", func(requestID string) string {
			return fmt.Sprintf(`{"kind":"job.brief_submitting","payload":{"pane_id":"w1:p1","node_request_id":%q}}`, requestID)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			herdr := cutOffHerdr()
			f := newSettleFixture(t, herdr.run)
			f.recordPaneOpened(t)
			f.plantEventFile(t, ".tmp-1.json", tc.body(f.orphan.RequestID))
			wantCutOffClosed(t, f, herdr)
		})
	}
}

// Only the unpublished name is skipped: a published record that does not decode
// still closes nothing.
func TestSpawnSettlePublishedUnreadableRecordStillClosesNothing_t9773(t *testing.T) {
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	f.plantEventFile(t, ".tmp-1.json", "")
	f.plantEventFile(t, "0003-job.brief_submitting.json", "")
	wantCutOffLeftOpen(t, f, herdr)
}

// unnamedRow is the agent row herdr shows for a devin or cmd pane the launch
// had not yet renamed. extra is appended as further JSON members.
func unnamedRow(name, kind, status, cwd, extra string) string {
	return fmt.Sprintf(`{"pane_id":"w1:p1","tab_id":"w:t1","name":%q,"agent":%q,"agent_status":%q,"cwd":%q%s}`, name, kind, status, cwd, extra)
}

// recordPaneOpenedKind is recordPaneOpened with the harness kind the record
// names; "" leaves the key out.
func (f *settleFixture) recordPaneOpenedKind(t *testing.T, kind string) {
	t.Helper()
	payload := f.paneOpenedPayload()
	if payload["kind"] = kind; kind == "" {
		delete(payload, "kind")
	}
	f.recordJobEvent(t, 2, "job.pane_opened", payload)
}

// devin and cmd panes get the job's name only once the agent is idle. Cut off
// before that, the unnamed row of the recorded kind is the spawn's own.
func TestSpawnSettleCutOffClosesUnnamedDevinOrCmdRow_t9773(t *testing.T) {
	for _, kind := range []string{"devin", "cmd"} {
		t.Run(kind, func(t *testing.T) {
			herdr := cutOffHerdr()
			herdr.agents = []string{nodeAgentList(unnamedRow("", kind, "idle", "/work/a", ""))}
			f := newSettleFixture(t, herdr.run)
			f.recordPaneOpenedKind(t, kind)
			wantCutOffClosed(t, f, herdr)
		})
	}
}

// Every condition of the unnamed row's acceptance is needed.
func TestSpawnSettleCutOffRefusesOtherUnnamedRows_t9773(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded string
		row      string
	}{
		{"another name", "devin", unnamedRow("other-job", "devin", "idle", "/work/a", "")},
		{"another kind", "devin", unnamedRow("", "cmd", "idle", "/work/a", "")},
		{"no kind on the row", "devin", unnamedRow("", "", "idle", "/work/a", "")},
		{"no kind on the record", "", unnamedRow("", "", "idle", "/work/a", "")},
		{"recorded kind claude", "claude", unnamedRow("", "claude", "idle", "/work/a", "")},
		{"working", "devin", unnamedRow("", "devin", "working", "/work/a", "")},
		{"blocked", "devin", unnamedRow("", "devin", "blocked", "/work/a", "")},
		{"focused", "devin", unnamedRow("", "devin", "idle", "/work/a", `,"focused":true`)},
		{"another cwd", "devin", unnamedRow("", "devin", "idle", "/elsewhere", "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			herdr := cutOffHerdr()
			herdr.agents = []string{nodeAgentList(tc.row)}
			f := newSettleFixture(t, herdr.run)
			f.recordPaneOpenedKind(t, tc.recorded)
			wantCutOffLeftOpen(t, f, herdr)
		})
	}
}

// refusingCloseHerdr points the fixture at a real herdr stand-in, run through
// the node's own exec runner, that shows the cut-off pane and fails its close
// with stderr only, as the herdr CLI reports a refusal.
func refusingCloseHerdr(t *testing.T, f *settleFixture, stderr string) {
	t.Helper()
	fake := filepath.Join(t.TempDir(), "herdr")
	script := `#!/bin/sh
case "$1 $2" in
"agent list") echo '{"result":{"agents":[]}}' ;;
"pane list") echo '{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/work/a","agent_status":""}]}}' ;;
"tab list") echo '{"result":{"tabs":[{"tab_id":"w:t1","label":"label-a"}]}}' ;;
"pane close") echo '` + stderr + `' >&2; exit 1 ;;
*) exit 2 ;;
esac
`
	if err := os.WriteFile(fake, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	previous := nodeHerdrExecutable
	nodeHerdrExecutable = fake
	t.Cleanup(func() { nodeHerdrExecutable = previous })
	f.client.nodeHerdr = nil
}

// herdr's refusal is on stderr: not_found there is a pane already closed.
func TestSpawnSettleHerdrNotFoundOnStderrIsClosed_t9773(t *testing.T) {
	f := newSettleFixture(t, cutOffHerdr().run)
	f.recordPaneOpened(t)
	refusingCloseHerdr(t, f, `{"error":{"code":"pane_not_found"}}`)
	settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal)
	if result := f.stored(t); settled != 1 || left != 0 || result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
		t.Fatalf("settled=%d left=%d stored=%+v, want lost: %s", settled, left, result, spawnLostCutOff)
	}
}

// Any other stderr text says why in the settle's warning, and the row stays
// executing.
func TestSpawnSettleHerdrStderrReachesTheWarning_t9773(t *testing.T) {
	f := newSettleFixture(t, cutOffHerdr().run)
	var warnings []string
	f.client.warn = func(message string) { warnings = append(warnings, message) }
	f.recordPaneOpened(t)
	refusingCloseHerdr(t, f, "pane is locked by another client")
	if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 || f.stored(t) != nil {
		t.Fatalf("settled=%d left=%d stored=%+v, want the row left executing", settled, left, f.stored(t))
	}
	if joined := strings.Join(warnings, "\n"); !strings.Contains(joined, "pane is locked by another client") {
		t.Fatalf("the warning does not say why herdr refused: %q", joined)
	}
}
