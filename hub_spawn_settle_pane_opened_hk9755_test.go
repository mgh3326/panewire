package panewire

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hk 9755: a node cut off after tab create and before the brief once left an
// idle pane and a row that never settled. job.pane_opened now names the pane
// the spawn opened and job.brief_submitting the point after which the brief
// may be running, and the restart settle ends the row itself.

// ledgerTime is t in the form the ledger records an event's created_at.
func ledgerTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05-07:00") }

// recordJobEvent writes one job event file in the fixture's ledger, numbered
// so the ledger sequence is the write order, recorded now.
func (f *settleFixture) recordJobEvent(t *testing.T, seq int, kind string, payload map[string]any) {
	t.Helper()
	f.writeJobEvent(t, seq, map[string]any{"kind": kind, "payload": payload, "created_at": ledgerTime(time.Now())})
}

// writeJobEvent writes one event file as given.
func (f *settleFixture) writeJobEvent(t *testing.T, seq int, body map[string]any) {
	t.Helper()
	dir := filepath.Join(f.jobs, "jobs", "job-a", "events")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	kind, _ := body["kind"].(string)
	event, _ := json.Marshal(body)
	if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%04d-%s.json", seq, kind)), event, 0600); err != nil {
		t.Fatal(err)
	}
}

// paneOpenedPayload is the record the dead process left when it was cut off
// after tab create and before anything typed.
func (f *settleFixture) paneOpenedPayload() map[string]any {
	return map[string]any{"pane_id": "w1:p1", "tab_id": "w:t1", "workspace": "workspace", "herdr_session": "worker", "label": "label-a", "kind": "cmd", "cwd": "/work/a", "node_request_id": f.orphan.RequestID}
}

func (f *settleFixture) recordPaneOpened(t *testing.T) {
	t.Helper()
	f.recordJobEvent(t, 1, "job.claim", map[string]any{"owner_lane": "owner"})
	f.recordJobEvent(t, 2, "job.pane_opened", f.paneOpenedPayload())
}

// cutOffHerdr is what herdr shows while the cut-off pane still sits at its
// bare shell: no agents, the pane row in the create's tab with the create's
// cwd, and the create's label on the tab row (herdr 0.9.5 labels the tab of a
// bare shell, not the pane row).
func cutOffHerdr() *nodeFakeHerdr {
	return &nodeFakeHerdr{
		agents: []string{nodeAgentList()},
		panes:  `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/work/a","agent_status":""}]}}`,
		tabs:   `{"result":{"tabs":[{"tab_id":"w:t1","label":"label-a"}]}}`,
	}
}

// The acceptance case: cut off after tab create and before the brief, the
// restart proves the recorded pane its own, closes it and ends the row lost
// as cut_off_before_brief, not retryable.
func TestSpawnSettleCutOffBeforeBriefClosesPaneAndEndsLost_hk9755(t *testing.T) {
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	f.client.runSpawnSettle(t.Context())
	result := f.stored(t)
	if result == nil || result.RC == 0 || result.Error != "spawn_failed" || result.Retryable || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
		t.Fatalf("settled as %+v", result)
	}
	if result.Pane != "w1:p1" {
		t.Fatalf("settled result names pane %q, want the recorded w1:p1", result.Pane)
	}
	if herdr.called("pane", "close", "w1:p1") != 1 || herdr.called("tab", "close") != 0 {
		t.Fatalf("want the proven pane closed exactly once and no tab close: %v", herdr.calls)
	}
	wire, _ := json.Marshal(spawnResultWire(*result, true))
	if parsed, ok := parseHubSpawnResult(wire); !ok || parsed.RC == 0 {
		t.Fatalf("hub rejects the settled result %s", wire)
	}
	if rows, err := f.journal.executing(t.Context()); err != nil || len(rows) != 0 {
		t.Fatalf("row still executing: %v %v", rows, err)
	}
	if len(*f.started) != 0 {
		t.Fatalf("watchers armed for a lost spawn: %v", *f.started)
	}
}

// An idle harness the launch started but never briefed is the attempt's own
// half-made agent row: the proof accepts it and the pane closes.
func TestSpawnSettleCutOffWithIdleHarnessClosesPane_hk9755(t *testing.T) {
	herdr := cutOffHerdr()
	herdr.agents = []string{nodeAgentList(nodeAgentJSON("w1:p1", "label-a", "idle", "/work/a"))}
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	f.client.runSpawnSettle(t.Context())
	result := f.stored(t)
	if result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
		t.Fatalf("settled as %+v", result)
	}
	if herdr.called("tab", "close")+herdr.called("pane", "close") != 1 {
		t.Fatalf("pane not closed: %v", herdr.calls)
	}
}

// With the pane gone from both of herdr's lists the row is lost as a recorded
// pane always was, and nothing is closed. A foreign pane that only bears the
// label is never taken as this job's own.
func TestSpawnSettleCutOffPaneGoneEndsLostPaneGone_hk9755(t *testing.T) {
	for _, tc := range []struct {
		name   string
		agents string
		panes  string
	}{
		{"nothing left", nodeAgentList(), `{"result":{"panes":[]}}`},
		{"only a label lookalike remains", nodeAgentList(nodeAgentJSON("w1:p9", "label-a", "idle", "/work/a")), `{"result":{"panes":[{"pane_id":"w1:p9","tab_id":"w:t9","label":"label-a","cwd":"/work/a"}]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			herdr := &nodeFakeHerdr{agents: []string{tc.agents}, panes: tc.panes, tabs: `{"result":{"tabs":[]}}`}
			f := newSettleFixture(t, herdr.run)
			f.recordPaneOpened(t)
			f.client.runSpawnSettle(t.Context())
			result := f.stored(t)
			if result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostPaneGone) || result.Retryable {
				t.Fatalf("settled as %+v", result)
			}
			if result.Pane != "w1:p1" {
				t.Fatalf("result pane %q, want the recorded w1:p1", result.Pane)
			}
			if herdr.called("tab", "close")+herdr.called("pane", "close") != 0 {
				t.Fatalf("a pane was closed although the recorded one was gone: %v", herdr.calls)
			}
		})
	}
}

// job.brief_submitting of this request means the brief may be running: the
// pane is never closed and the row stays executing, whatever herdr shows.
// The harness the brief was typed into bears the label, so the pre-records
// rule already leaves the row unproven; the record must not change that.
func TestSpawnSettleBriefSubmittingNeverCloses_hk9755(t *testing.T) {
	herdr := cutOffHerdr()
	herdr.agents = []string{nodeAgentList(nodeAgentJSON("w1:p1", "label-a", "working", "/work/a"))}
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	f.recordJobEvent(t, 3, "job.brief_submitting", map[string]any{"pane_id": "w1:p1", "node_request_id": f.orphan.RequestID})
	if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 || f.stored(t) != nil {
		t.Fatalf("settled=%d left=%d stored=%+v", settled, left, f.stored(t))
	}
	if herdr.called("tab", "close")+herdr.called("pane", "close") != 0 {
		t.Fatalf("a pane whose brief may be running was closed: %v", herdr.calls)
	}
}

// A present pane that the own-pane proof cannot accept is never closed, and
// the row stays executing for the next pass.
func TestSpawnSettleCutOffUnprovenPaneStaysExecuting_hk9755(t *testing.T) {
	cases := []struct {
		name   string
		agents string
		panes  string
		tabs   string
	}{
		{"a working agent runs in the pane", nodeAgentList(nodeAgentJSON("w1:p1", "label-a", "working", "/work/a")), `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/work/a","agent_status":"working"}]}}`, `{"result":{"tabs":[{"tab_id":"w:t1","label":"label-a"}]}}`},
		{"another name holds the pane", nodeAgentList(nodeAgentJSON("w1:p1", "other-job", "idle", "/work/a")), `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/work/a","agent_status":""}]}}`, `{"result":{"tabs":[{"tab_id":"w:t1","label":"label-a"}]}}`},
		{"the pane moved tab", nodeAgentList(), `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t9","cwd":"/work/a","agent_status":""}]}}`, `{"result":{"tabs":[{"tab_id":"w:t1","label":"label-a"}]}}`},
		{"the pane moved cwd", nodeAgentList(), `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/elsewhere","agent_status":""}]}}`, `{"result":{"tabs":[{"tab_id":"w:t1","label":"label-a"}]}}`},
		{"the tab changed label", nodeAgentList(), `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/work/a","agent_status":""}]}}`, `{"result":{"tabs":[{"tab_id":"w:t1","label":"someone-else"}]}}`},
		{"the tab is gone", nodeAgentList(), `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/work/a","agent_status":""}]}}`, `{"result":{"tabs":[]}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			herdr := &nodeFakeHerdr{agents: []string{tc.agents}, panes: tc.panes, tabs: tc.tabs}
			f := newSettleFixture(t, herdr.run)
			f.recordPaneOpened(t)
			if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 || f.stored(t) != nil {
				t.Fatalf("settled=%d left=%d stored=%+v", settled, left, f.stored(t))
			}
			if herdr.called("tab", "close")+herdr.called("pane", "close") != 0 {
				t.Fatalf("an unproven pane was closed: %v", herdr.calls)
			}
		})
	}
}

// Records of another node request never count, in either direction: a foreign
// pane_opened is no evidence of this row's pane, and a foreign
// brief_submitting does not stop this row's close.
func TestSpawnSettleRecordsOfAnotherRequestNeverCount_hk9755(t *testing.T) {
	t.Run("foreign pane_opened is never this row's pane", func(t *testing.T) {
		// The pane row carries the label here, so the pre-records rule leaves
		// the row executing on the label match. If the foreign record counted
		// as this row's own, the proof would accept the pane and close it.
		herdr := cutOffHerdr()
		herdr.panes = `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","label":"label-a","cwd":"/work/a","agent_status":""}]}}`
		f := newSettleFixture(t, herdr.run)
		foreign := f.paneOpenedPayload()
		foreign["node_request_id"] = "00000000-0000-4000-8000-000000000999"
		f.recordJobEvent(t, 1, "job.claim", map[string]any{"owner_lane": "owner"})
		f.recordJobEvent(t, 2, "job.pane_opened", foreign)
		if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 {
			t.Fatalf("settled=%d left=%d", settled, left)
		}
		if herdr.called("tab", "close")+herdr.called("pane", "close") != 0 {
			t.Fatalf("a pane another request recorded was closed: %v", herdr.calls)
		}
	})
	t.Run("foreign brief_submitting does not protect the pane", func(t *testing.T) {
		herdr := cutOffHerdr()
		f := newSettleFixture(t, herdr.run)
		f.recordPaneOpened(t)
		f.recordJobEvent(t, 3, "job.brief_submitting", map[string]any{"pane_id": "w1:p1", "node_request_id": "00000000-0000-4000-8000-000000000999"})
		f.client.runSpawnSettle(t.Context())
		if result := f.stored(t); result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
			t.Fatalf("settled as %+v", result)
		}
		if herdr.called("tab", "close")+herdr.called("pane", "close") != 1 {
			t.Fatalf("pane not closed: %v", herdr.calls)
		}
	})
}

// A terminal event after the claim — the hub's job.revoked among them — is not
// the settle's evidence and never stops it.
func TestSpawnSettleRevokedAfterClaimDoesNotStopSettle_hk9755(t *testing.T) {
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	f.recordJobEvent(t, 3, "job.revoked", map[string]any{"owner_lane": "owner"})
	f.client.runSpawnSettle(t.Context())
	if result := f.stored(t); result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
		t.Fatalf("settled as %+v", result)
	}
	if herdr.called("tab", "close")+herdr.called("pane", "close") != 1 {
		t.Fatalf("pane not closed: %v", herdr.calls)
	}
}

// Killed between the pane close and the row's completion — here the close
// itself cancels the pass, as the process dying there leaves it — the row is
// still executing, and the next pass ends it lost: the pane it closed is in
// neither list now.
func TestSpawnSettleKilledBetweenCloseAndCompletionEndsLostNextPass_hk9755(t *testing.T) {
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	pass, cancel := context.WithCancel(context.Background())
	defer cancel()
	herdr.onClose = func() {
		// herdr forgets the pane with the close; the process dies before the
		// row completes.
		herdr.panes = `{"result":{"panes":[]}}`
		herdr.tabs = `{"result":{"tabs":[]}}`
		cancel()
	}
	if settled, _ := f.client.settleExecutingSpawns(pass, f.journal); f.stored(t) != nil {
		t.Fatalf("the row completed although the pass died at the close: %+v", f.stored(t))
	} else if settled != 0 {
		t.Fatalf("settled=%d of a dead pass", settled)
	}
	if rows, err := f.journal.executing(context.Background()); err != nil || len(rows) != 1 {
		t.Fatalf("row not left executing: %v %v", rows, err)
	}
	f.client.runSpawnSettle(context.Background())
	result := f.stored(t)
	if result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostPaneGone) || result.Retryable {
		t.Fatalf("next pass settled as %+v, want lost pane_gone", result)
	}
}

// The close branch needs a fully read ledger: a job.brief_submitting the
// settle cannot read — undecodable, unreadable or oversize — must not read as
// "no brief record", or a pane whose brief may be running would close. The
// same holds for any other event file that cannot be read: the ledger is not
// fully read, the branch closes nothing and the row stays executing. The
// pane-gone branch is unchanged: it closes nothing either way.
func TestSpawnSettleUnreadableLedgerClosesNothing_hk9755(t *testing.T) {
	writeCorrupt := func(t *testing.T, f *settleFixture, name string, body []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(f.jobs, "jobs", "job-a", "events", name), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	oversize := append([]byte(`{"kind":"job.brief_submitting","payload":{"node_request_id":"`), make([]byte, 17<<10)...)
	for _, tc := range []struct {
		name  string
		plant func(t *testing.T, f *settleFixture)
	}{
		{"an undecodable brief_submitting", func(t *testing.T, f *settleFixture) {
			writeCorrupt(t, f, "0003-job.brief_submitting.json", []byte(`{not json`))
		}},
		{"an unreadable brief_submitting", func(t *testing.T, f *settleFixture) {
			// A directory named like the record reads as a read error on every
			// platform, as root too.
			if err := os.Mkdir(filepath.Join(f.jobs, "jobs", "job-a", "events", "0003-job.brief_submitting.json"), 0700); err != nil {
				t.Fatal(err)
			}
		}},
		{"an oversize brief_submitting", func(t *testing.T, f *settleFixture) {
			writeCorrupt(t, f, "0003-job.brief_submitting.json", oversize)
		}},
		{"an unrelated undecodable event", func(t *testing.T, f *settleFixture) {
			writeCorrupt(t, f, "0003-quota_pool.record.json", []byte(`{not json`))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			herdr := cutOffHerdr()
			f := newSettleFixture(t, herdr.run)
			f.recordPaneOpened(t)
			tc.plant(t, f)
			if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 || f.stored(t) != nil {
				t.Fatalf("settled=%d left=%d stored=%+v", settled, left, f.stored(t))
			}
			if herdr.called("tab", "close")+herdr.called("pane", "close") != 0 {
				t.Fatalf("a pane was closed although the ledger was not fully read: %v", herdr.calls)
			}
		})
	}
}

// With the corrupt file repaired the next pass reads a full ledger and closes
// the proven pane, as before.
func TestSpawnSettleRepairedLedgerClosesNextPass_hk9755(t *testing.T) {
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	corrupt := filepath.Join(f.jobs, "jobs", "job-a", "events", "0003-quota_pool.record.json")
	if err := os.WriteFile(corrupt, []byte(`{not json`), 0600); err != nil {
		t.Fatal(err)
	}
	if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 {
		t.Fatalf("settled=%d left=%d", settled, left)
	}
	if err := os.WriteFile(corrupt, []byte(`{"kind":"quota_pool.record","payload":{"pool":"codex"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	f.client.runSpawnSettle(t.Context())
	if result := f.stored(t); result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
		t.Fatalf("settled as %+v", result)
	}
	if herdr.called("tab", "close")+herdr.called("pane", "close") != 1 {
		t.Fatalf("pane not closed once the ledger read whole: %v", herdr.calls)
	}
}

// otherRequestID is a second attempt of the same job (--job-dup-ok).
const otherRequestID = "00000000-0000-4000-8000-000000000999"

// The close is bounded by the record's age on the node clock (hk 9780): a pane
// idle and proven is closed 9 minutes after its job.pane_opened and not 11
// minutes after, since someone may have used it by then. A record with no
// readable time has no known age and closes nothing. A pane gone from both
// lists ends lost whatever the age.
func TestSpawnSettleCutOffClosesOnlyInsideTheWindow_hk9780(t *testing.T) {
	recorded := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		at     any // the record's created_at; nil leaves the key out
		age    time.Duration
		gone   bool
		reason string // "" leaves the row executing
	}{
		{"9 minutes old", ledgerTime(recorded), 9 * time.Minute, false, spawnLostCutOff},
		{"11 minutes old", ledgerTime(recorded), 11 * time.Minute, false, ""},
		{"dated after the node clock", ledgerTime(recorded), -time.Minute, false, ""},
		{"no event time", nil, time.Minute, false, ""},
		{"a time that does not parse", "yesterday", time.Minute, false, ""},
		{"a time that is not a string", 1767323045, time.Minute, false, ""},
		{"11 minutes old and the pane gone", ledgerTime(recorded), 11 * time.Minute, true, spawnLostPaneGone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			herdr := cutOffHerdr()
			if tc.gone {
				herdr.panes = `{"result":{"panes":[]}}`
			}
			f := newSettleFixture(t, herdr.run)
			f.client.now = func() time.Time { return recorded.Add(tc.age) }
			opened := map[string]any{"kind": "job.pane_opened", "payload": f.paneOpenedPayload()}
			if tc.at != nil {
				opened["created_at"] = tc.at
			}
			f.writeJobEvent(t, 2, opened)
			settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal)
			result, closes := f.stored(t), herdr.called("pane", "close")+herdr.called("tab", "close")
			if tc.reason == "" {
				if settled != 0 || left != 1 || result != nil || closes != 0 {
					t.Fatalf("settled=%d left=%d stored=%+v closes=%d, want the row left executing and nothing closed", settled, left, result, closes)
				}
				return
			}
			if result == nil || !strings.Contains(result.StdoutTail, "lost: "+tc.reason) {
				t.Fatalf("settled as %+v, want lost: %s", result, tc.reason)
			}
			if want := map[bool]int{false: 1, true: 0}[tc.gone]; closes != want {
				t.Fatalf("closes=%d, want %d: %v", closes, want, herdr.calls)
			}
		})
	}
}

// Any job.brief_submitting of this request protects the pane, not only the
// newest: two overlapping attempts can order their records so that the other
// one's comes last (hk 9780).
func TestSpawnSettleAnyBriefSubmittingOfTheRequestProtects_hk9780(t *testing.T) {
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	foreign := f.paneOpenedPayload()
	foreign["node_request_id"], foreign["pane_id"] = otherRequestID, "w1:p7"
	f.recordJobEvent(t, 1, "job.claim", map[string]any{"owner_lane": "owner"})
	f.recordJobEvent(t, 2, "job.pane_opened", foreign)
	f.recordJobEvent(t, 3, "job.pane_opened", f.paneOpenedPayload())
	f.recordJobEvent(t, 4, "job.brief_submitting", map[string]any{"pane_id": "w1:p1", "node_request_id": f.orphan.RequestID})
	f.recordJobEvent(t, 5, "job.brief_submitting", map[string]any{"pane_id": "w1:p7", "node_request_id": otherRequestID})
	if settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal); settled != 0 || left != 1 || f.stored(t) != nil {
		t.Fatalf("settled=%d left=%d stored=%+v", settled, left, f.stored(t))
	}
	if herdr.called("pane", "close")+herdr.called("tab", "close") != 0 {
		t.Fatalf("a pane whose brief was submitted was closed: %v", herdr.calls)
	}
}

// Another attempt's later job.pane_opened does not hide this request's own:
// its pane is still the one the settle proves and closes.
func TestSpawnSettleLaterForeignPaneOpenedKeepsOurs_hk9780(t *testing.T) {
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	foreign := f.paneOpenedPayload()
	foreign["node_request_id"], foreign["pane_id"] = otherRequestID, "w1:p7"
	f.recordJobEvent(t, 3, "job.pane_opened", foreign)
	f.client.runSpawnSettle(t.Context())
	if result := f.stored(t); result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) || result.Pane != "w1:p1" {
		t.Fatalf("settled as %+v, want this request's pane cut off", result)
	}
	if herdr.called("pane", "close", "w1:p1") != 1 || herdr.called("pane", "close")+herdr.called("tab", "close") != 1 {
		t.Fatalf("want only this request's pane closed: %v", herdr.calls)
	}
}

// With job.brief_submitting of this request and no job.spawned, the label
// rules never decide (hk 9780): only this request's recorded pane gone from
// both lists ends the row, as pane_gone. Every other case stays executing.
func TestSpawnSettleSubmittingNeverUsesLabelFallback_hk9780(t *testing.T) {
	lookalike := `{"result":{"panes":[{"pane_id":"w1:p9","tab_id":"w:t9","label":"label-a","cwd":"/work/a"}]}}`
	for _, tc := range []struct {
		name     string
		panes    string
		openedBy string // the request of the job.pane_opened record; "" writes none
		lost     bool
	}{
		{"recorded pane present, no matching label", cutOffHerdr().panes, "ours", false},
		{"recorded pane gone, no matching label", `{"result":{"panes":[]}}`, "ours", true},
		{"recorded pane gone, a label lookalike remains", lookalike, "ours", true},
		{"no pane record, no matching label", `{"result":{"panes":[]}}`, "", false},
		{"only another request's pane record", `{"result":{"panes":[]}}`, otherRequestID, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			herdr := cutOffHerdr()
			herdr.panes = tc.panes
			f := newSettleFixture(t, herdr.run)
			if tc.openedBy != "" {
				opened := f.paneOpenedPayload()
				if tc.openedBy != "ours" {
					opened["node_request_id"] = tc.openedBy
				}
				f.recordJobEvent(t, 2, "job.pane_opened", opened)
			}
			f.recordJobEvent(t, 3, "job.brief_submitting", map[string]any{"pane_id": "w1:p1", "node_request_id": f.orphan.RequestID})
			settled, left := f.client.settleExecutingSpawns(t.Context(), f.journal)
			result := f.stored(t)
			if !tc.lost {
				if settled != 0 || left != 1 || result != nil {
					t.Fatalf("settled=%d left=%d stored=%+v, want the row left executing", settled, left, result)
				}
			} else if result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostPaneGone) || result.Pane != "w1:p1" || result.Retryable {
				t.Fatalf("settled as %+v, want lost: pane_gone of w1:p1", result)
			}
			if herdr.called("pane", "close")+herdr.called("tab", "close") != 0 {
				t.Fatalf("a pane whose brief may be running was closed: %v", herdr.calls)
			}
		})
	}
}

// The settle closes the proven pane only (hk 9780): a sibling pane someone
// added to the same tab survives, and no tab close is sent.
func TestSpawnSettleCutOffClosesOnlyTheProvenPane_hk9780(t *testing.T) {
	herdr := cutOffHerdr()
	herdr.agents = []string{nodeAgentList(nodeAgentJSON("w1:p2", "other-work", "working", "/work/a"))}
	herdr.panes = `{"result":{"panes":[{"pane_id":"w1:p1","tab_id":"w:t1","cwd":"/work/a","agent_status":""},{"pane_id":"w1:p2","tab_id":"w:t1","cwd":"/work/a","agent_status":"working"}]}}`
	// open is what herdr would still hold: a tab close takes every pane of
	// the tab, a pane close only the one it names.
	open := map[string]bool{"w1:p1": true, "w1:p2": true}
	f := newSettleFixture(t, func(ctx context.Context, args ...string) ([]byte, error) {
		switch strings.Join(args[:2], " ") {
		case "pane close":
			delete(open, args[2])
		case "tab close":
			clear(open)
		}
		return herdr.run(ctx, args...)
	})
	f.recordPaneOpened(t)
	f.client.runSpawnSettle(t.Context())
	if result := f.stored(t); result == nil || !strings.Contains(result.StdoutTail, "lost: "+spawnLostCutOff) {
		t.Fatalf("settled as %+v", result)
	}
	if open["w1:p1"] || !open["w1:p2"] {
		t.Fatalf("panes left %v, want only the sibling w1:p2: %v", open, herdr.calls)
	}
	if herdr.called("tab", "close") != 0 {
		t.Fatalf("the settle sent a tab close: %v", herdr.calls)
	}
}
