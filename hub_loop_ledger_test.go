package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The loop ledger (hk 5116, track A1) records every hub mechanism, writes one
// daily row and notices a silent stop. Day buckets scope every rule to the
// current UTC date; flow mechanisms count first-seen items per day, scan
// mechanisms count ticks and errors only.

func loopLedgerTestHub(t *testing.T, now *time.Time, logs *bytes.Buffer) *HubServer {
	t.Helper()
	var writer *bytes.Buffer
	if logs != nil {
		writer = logs
	} else {
		writer = &bytes.Buffer{}
	}
	h, err := NewHubServer(HubServerConfig{
		Tokens:         map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"},
		InboxStorePath: filepath.Join(t.TempDir(), "inbox.sqlite3"),
		Now:            func() time.Time { return now.UTC() },
		Logger:         slog.New(slog.NewTextHandler(writer, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func loopLedgerCountLines(logs *bytes.Buffer, substr string) int {
	n := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, substr) {
			n++
		}
	}
	return n
}

// Missing epochs are the legacy two-field payload. Their never-ticked rows
// age from the machine's first heartbeat rather than the latest receipt.
func TestNodeLoopMissingEpochGoesStaleAfterMinimumQuietTime(t *testing.T) {
	start := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	now := start
	h := loopLedgerTestHub(t, &now, nil)
	loops := &hubNodeLoopsPayload{Date: loopDateOf(start), Epoch: "previous-process", Rows: []hubNodeLoopRow{{
		Mechanism: string(nodeTaskPaneSweep), IntervalS: int64(10 * time.Second / time.Second),
	}}}
	h.observeNodeLoops("machine-a", loops, start)
	loops.Epoch = ""
	h.observeNodeLoops("machine-a", loops, start.Add(time.Second))

	now = start.Add(61 * time.Second)
	hits := h.nodeLoopNoticeHits(now)
	for _, hit := range hits {
		if hit.Machine == "machine-a" && hit.Mechanism == loopMechanism(nodeTaskPaneSweep) && strings.Contains(hit.Reason, "intervals") {
			return
		}
	}
	t.Fatalf("missing-epoch never-ticked loop did not go stale after 61s: %+v", hits)
}

func TestNodeLoopEpochStartPersistsAcrossDateAndReports(t *testing.T) {
	first := time.Date(2026, 11, 18, 23, 59, 50, 0, time.UTC)
	now := first
	h := loopLedgerTestHub(t, &now, nil)
	loops := func(date string) *hubNodeLoopsPayload {
		return &hubNodeLoopsPayload{Date: date, Epoch: "process-a", Rows: []hubNodeLoopRow{{
			Mechanism: string(nodeTaskPaneSweep), IntervalS: int64(10),
		}}}
	}
	h.observeNodeLoops("machine-a", loops(loopDateOf(first)), first)

	nextDate := time.Date(2026, 11, 19, 0, 0, 5, 0, time.UTC)
	now = nextDate
	h.observeNodeLoops("machine-a", loops(loopDateOf(nextDate)), nextDate)
	st := h.loopLedger()
	st.mu.Lock()
	receipt := st.nodeEpochReceipts["machine-a"]
	report := st.nodeReports["machine-a"][loopDateOf(nextDate)]["process-a"]
	st.mu.Unlock()
	if !receipt.Started.Equal(first) || !report.EpochStarted.Equal(first) {
		t.Fatalf("same epoch start reset across UTC date: receipt=%v report=%v want %v", receipt.Started, report.EpochStarted, first)
	}

	later := nextDate.Add(time.Minute)
	now = later
	h.observeNodeLoops("machine-a", loops(loopDateOf(later)), later)
	st.mu.Lock()
	receipt = st.nodeEpochReceipts["machine-a"]
	report = st.nodeReports["machine-a"][loopDateOf(later)]["process-a"]
	st.mu.Unlock()
	if !receipt.Started.Equal(first) || !report.EpochStarted.Equal(first) {
		t.Fatalf("later same-epoch report reset Started: receipt=%v report=%v want %v", receipt.Started, report.EpochStarted, first)
	}
}

// A store error in the spawn coordinator scan shows in the ledger, logs one
// line per streak and counts once per streak, and names the mechanism in the
// daily row and the notice.
func TestLoopLedgerSpawnScanErrorCountsLogsRowAndNotice(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	var logs bytes.Buffer
	h := loopLedgerTestHub(t, &now, &logs)
	ctx := context.Background()

	h.inbox.store.abort()
	h.spawnCoordinatorScan(ctx, func(hubSpawnTask, spawnDrainMarks) bool { return true })
	h.spawnCoordinatorScan(ctx, func(hubSpawnTask, spawnDrainMarks) bool { return true })

	snap := h.loopSnapshot()
	if snap[loopSpawnCoordinator].Errors != 3 || snap[loopSpawnCoordinator].SilentErrors != 3 {
		t.Fatalf("spawn coordinator errors=%d silent=%d, want 3 and 3 (one per failing path per streak, not per sweep)",
			snap[loopSpawnCoordinator].Errors, snap[loopSpawnCoordinator].SilentErrors)
	}
	if got := loopLedgerCountLines(&logs, "hub loop silent error"); got != 3 {
		t.Fatalf("silent log lines=%d, want 3 (one per failing path per streak), log:\n%s", got, logs.String())
	}

	doc := h.loopsRowDocument(loopDateOf(now), now)
	rowByMechanism := make(map[string]loopsRowEntry, len(doc.Rows))
	for _, row := range doc.Rows {
		rowByMechanism[row.Mechanism] = row
	}
	row, ok := rowByMechanism[string(loopSpawnCoordinator)]
	if !ok {
		t.Fatalf("daily row has no spawn_coordinator row: %+v", doc.Rows)
	}
	if row.SilentErrors < 1 {
		t.Fatalf("row silent_errors=%d, want >= 1", row.SilentErrors)
	}

	found := false
	for _, hit := range h.loopNoticeHits(now) {
		if hit.Mechanism == loopSpawnCoordinator && strings.Contains(hit.Reason, "silent") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no silent notice hit for spawn_coordinator: %+v", h.loopNoticeHits(now))
	}
}

// A loop that stops ticking notices after three intervals on a fake clock.
func TestLoopLedgerStaleNoticeAfterMinimumQuietTime(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)

	for _, m := range loopMechanisms {
		h.loopTick(m)
	}
	if hits := h.loopsStaleHits(now); len(hits) != 0 {
		t.Fatalf("fresh ledger stale hits=%v, want none", hits)
	}
	now = now.Add(loopStaleFloor + time.Second)
	hits := h.loopsStaleHits(now)
	found := false
	for _, m := range hits {
		if m == loopSpawnCoordinator {
			found = true
		}
	}
	if !found {
		t.Fatalf("stale hits=%v, want spawn_coordinator after minimum quiet time", hits)
	}
}

func TestLoopStaleFloorForShortHubInterval(t *testing.T) {
	start := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	now := start
	h := loopLedgerTestHub(t, &now, nil)
	h.loopTick(loopInbox)

	now = start.Add(time.Second)
	if hits := h.loopsStaleHits(now); containsLoopMechanism(hits, loopInbox) {
		t.Fatalf("inbox stale after 1s: %v", hits)
	}

	now = start.Add(61 * time.Second)
	hits := h.loopsStaleHits(now)
	if !containsLoopMechanism(hits, loopInbox) {
		t.Fatalf("inbox not stale after 61s: %v", hits)
	}
	for _, hit := range h.loopNoticeHits(now) {
		if hit.Mechanism == loopInbox {
			if hit.Reason != "last_tick older than 3 intervals (min 60s)" {
				t.Fatalf("inbox stale reason = %q", hit.Reason)
			}
			return
		}
	}
	t.Fatal("inbox stale notice missing")
}

func TestLoopStaleFloorForNeverTickedHubMechanism(t *testing.T) {
	start := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	now := start
	h := loopLedgerTestHub(t, &now, nil)
	h.startedAt = start

	now = start.Add(60 * time.Second)
	if hits := h.loopsStaleHits(now); containsLoopMechanism(hits, loopInbox) {
		t.Fatalf("never-ticked inbox stale at 60s: %v", hits)
	}

	now = start.Add(61 * time.Second)
	if hits := h.loopsStaleHits(now); !containsLoopMechanism(hits, loopInbox) {
		t.Fatalf("never-ticked inbox not stale after 61s: %v", hits)
	}
}

func TestNodeLoopLongIntervalKeepsThreeIntervalThreshold(t *testing.T) {
	start := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	now := start
	h := loopLedgerTestHub(t, &now, nil)
	h.observeNodeLoops("machine-a", &hubNodeLoopsPayload{
		Date: loopDateOf(start),
		Rows: []hubNodeLoopRow{{Mechanism: string(nodeTaskPaneSweep), IntervalS: 300, LastTick: start.Format(time.RFC3339)}},
	}, start)

	now = start.Add(900 * time.Second)
	if hits := h.nodeLoopNoticeHits(now); hasNodeStaleHit(hits, "machine-a", loopMechanism(nodeTaskPaneSweep)) {
		t.Fatalf("300s node interval stale at exactly 900s: %+v", hits)
	}

	now = start.Add(901 * time.Second)
	hits := h.nodeLoopNoticeHits(now)
	if !hasNodeStaleHit(hits, "machine-a", loopMechanism(nodeTaskPaneSweep)) {
		t.Fatalf("300s node interval not stale after 901s: %+v", hits)
	}
}

func containsLoopMechanism(hits []loopMechanism, want loopMechanism) bool {
	for _, hit := range hits {
		if hit == want {
			return true
		}
	}
	return false
}

func hasNodeStaleHit(hits []loopNoticeHit, machine string, mechanism loopMechanism) bool {
	for _, hit := range hits {
		if hit.Machine == machine && hit.Mechanism == mechanism && strings.Contains(hit.Reason, "last_tick older") {
			return true
		}
	}
	return false
}

// A healthy run has rows for every mechanism and no notice.
func TestLoopLedgerHealthyRunRowsPresentNoNotice(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)

	for _, m := range loopMechanisms {
		h.loopTick(m)
		if loopKindOf(m) == loopKindFlow {
			h.loopNoteMade(m, "item-1")
			h.loopNoteDone(m, "item-1")
		}
	}
	doc := h.loopsRowDocument(loopDateOf(now), now)
	if len(doc.Rows) != len(loopMechanisms) {
		t.Fatalf("rows=%d, want %d", len(doc.Rows), len(loopMechanisms))
	}
	for _, row := range doc.Rows {
		if row.Machine != "hub" {
			t.Fatalf("row machine=%q, want hub", row.Machine)
		}
		if row.Ticks != 1 {
			t.Fatalf("row %+v, want ticks=1", row)
		}
	}
	if hits := h.loopNoticeHits(now); len(hits) != 0 {
		t.Fatalf("healthy run notice hits=%v, want none", hits)
	}
}

// The midnight boundary writes each date's row once, from that date's
// bucket, at the first tick of the next date — even across a restart.
func TestLoopLedgerDailyRowOncePerDayAcrossRestart(t *testing.T) {
	now := time.Date(2026, 11, 18, 23, 59, 0, 0, time.UTC)
	published := map[string]int{}
	bodies := map[string]string{}
	existing := map[string]bool{}
	h := loopLedgerTestHub(t, &now, nil)
	h.loopsDocPublish = func(_ context.Context, key, body string) error {
		published[key]++
		existing[key] = true
		bodies[key] = body
		return nil
	}
	h.loopsDocExists = func(_ context.Context, key string) (bool, error) { return existing[key], nil }
	ctx := context.Background()

	for _, m := range loopMechanisms {
		h.loopTick(m)
	}
	h.maybeWriteLoopsRow(ctx)
	if len(published) != 0 {
		t.Fatalf("same-day publishes=%v, want none", published)
	}

	now = time.Date(2026, 11, 19, 0, 1, 0, 0, time.UTC)
	h.maybeWriteLoopsRow(ctx)
	if got := published[loopsRowKey("2026-11-18")]; got != 1 {
		t.Fatalf("previous-day publishes=%d, want 1", got)
	}
	h.maybeWriteLoopsRow(ctx)
	if got := published[loopsRowKey("2026-11-18")]; got != 1 {
		t.Fatalf("repeat publishes=%d, want 1", got)
	}

	restarted := loopLedgerTestHub(t, &now, nil)
	restarted.loopsDocPublish = func(_ context.Context, key, body string) error {
		published[key]++
		existing[key] = true
		bodies[key] = body
		return nil
	}
	restarted.loopsDocExists = func(_ context.Context, key string) (bool, error) { return existing[key], nil }
	for _, m := range loopMechanisms {
		restarted.loopTick(m)
	}
	now = time.Date(2026, 11, 20, 0, 1, 0, 0, time.UTC)
	restarted.maybeWriteLoopsRow(ctx)
	if got := published[loopsRowKey("2026-11-18")]; got != 1 {
		t.Fatalf("restarted hub rewrote 2026-11-18: publishes=%d, want 1", got)
	}
	if got := published[loopsRowKey("2026-11-19")]; got != 1 {
		t.Fatalf("restarted hub publishes for 2026-11-19=%d, want 1", got)
	}
}

// The progress notice fires on made >= 20 with nothing (or nearly nothing)
// done in the current date, and stays quiet below the floor.
func TestLoopLedgerProgressNotice(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)

	h.loopTick(loopConsultCoordinator)
	for i := range 19 {
		h.loopNoteMade(loopConsultCoordinator, "consult-"+string(rune('a'+i)))
	}
	if hits := h.loopsProgressHits(); len(hits) != 0 {
		t.Fatalf("below-floor progress hits=%v, want none", hits)
	}
	h.loopNoteMade(loopConsultCoordinator, "consult-t")
	found := false
	for _, m := range h.loopsProgressHits() {
		if m == loopConsultCoordinator {
			found = true
		}
	}
	if !found {
		t.Fatalf("made=20 done=0 has no progress hit: %+v", h.loopsProgressHits())
	}

	h2 := loopLedgerTestHub(t, &now, nil)
	h2.loopTick(loopConsultCoordinator)
	for i := range 100 {
		h2.loopNoteMade(loopConsultCoordinator, "consult-"+string(rune('a'+i%26))+string(rune('0'+i/26)))
	}
	for i := range 5 {
		h2.loopNoteDone(loopConsultCoordinator, "consult-"+string(rune('a'+i))+string(rune('0')))
	}
	found = false
	for _, m := range h2.loopsProgressHits() {
		if m == loopConsultCoordinator {
			found = true
		}
	}
	if !found {
		t.Fatalf("done/made=5%% has no progress hit")
	}

	var body string
	h.loopsDocPublish = func(_ context.Context, _, b string) error { body = b; return nil }
	h.loopsDocExists = func(_ context.Context, _ string) (bool, error) { return false, nil }
	now = time.Date(2026, 11, 19, 0, 1, 0, 0, time.UTC)
	h.maybeWriteLoopsRow(context.Background())
	var doc loopsRowDoc
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatalf("row body is not JSON: %v", err)
	}
	if doc.V != loopsRowVersion || doc.Machine != "hub" {
		t.Fatalf("row header=%+v, want v=%d machine=hub", doc, loopsRowVersion)
	}
}

// Several reasons for one mechanism still send at most one notice per
// mechanism per day.
func TestLoopLedgerNoticeAtMostOnePerMechanismPerDay(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()

	h.loopTick(loopInbox)
	h.loopNoteSilentError(loopInbox, "hub_inbox.go:pendingBatches", errors.New("boom"))
	now = now.Add(61 * time.Second)
	inboxHits := 0
	for _, hit := range h.loopNoticeHits(now) {
		if hit.Mechanism == loopInbox {
			inboxHits++
		}
	}
	if inboxHits < 2 {
		t.Fatalf("inbox hits=%d, want >= 2 (stale plus silent)", inboxHits)
	}
	h.maybeSendLoopsNotice(ctx)
	h.maybeSendLoopsNotice(ctx)
	st := h.loopLedger()
	sent := 0
	st.mu.Lock()
	for key := range st.noticeSent {
		if strings.HasPrefix(key, string(loopInbox)+"|") {
			sent++
		}
	}
	st.mu.Unlock()
	if sent != 1 {
		t.Fatalf("inbox notices sent=%d, want 1", sent)
	}
}

// Loops whose interval is configured off never tick, and must not be
// reported as stopped: a non-positive interval is excluded from the stale
// check.
func TestLoopLedgerDisabledLoopsExcludedFromStale(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	h.poolTriggerInterval = 0
	for _, m := range []loopMechanism{loopFleetStatus, loopPaneSweep, loopPoolTriggers, loopPoolExhaustedSweep} {
		if got := h.loopInterval(m); got != 0 {
			t.Fatalf("%s interval=%v, want 0 when disabled", m, got)
		}
	}
	now = now.Add(2 * time.Hour)
	for _, m := range h.loopsStaleHits(now) {
		if m == loopFleetStatus || m == loopPaneSweep || m == loopPoolTriggers || m == loopPoolExhaustedSweep {
			t.Fatalf("disabled loop %s flagged stale: %v", m, h.loopsStaleHits(now))
		}
	}
}

// An unreadable row is neither absent nor present: the write is skipped, the
// failure counts, and a later sweep retries the read instead of overwriting
// the day's counts with a restart-fresh ledger. A failed read backs off so
// the maintenance tick does not wait on hk every pass.
func TestLoopLedgerUnreadableRowSkipsWriteAndRetries(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	published := 0
	reads := 0
	readErr := errors.New("hk timeout")
	h := loopLedgerTestHub(t, &now, nil)
	h.loopsDocPublish = func(_ context.Context, _, _ string) error { published++; return nil }
	h.loopsDocExists = func(_ context.Context, _ string) (bool, error) { reads++; return false, readErr }
	ctx := context.Background()

	for _, m := range loopMechanisms {
		h.loopTick(m)
	}
	now = time.Date(2026, 11, 19, 0, 1, 0, 0, time.UTC)
	h.maybeWriteLoopsRow(ctx)
	if published != 0 {
		t.Fatalf("unreadable row published=%d, want 0", published)
	}
	h.maybeWriteLoopsRow(ctx)
	if reads != 1 {
		t.Fatalf("row reads=%d, want 1: an unreadable row backs off instead of reading every tick", reads)
	}
	readErr = nil
	now = now.Add(2 * loopsRowRetryAfter)
	h.maybeWriteLoopsRow(ctx)
	if published != 1 {
		t.Fatalf("retried publishes=%d, want 1", published)
	}
}

// A notice whose lane.event persist fails is not marked sent, so the next
// sweep retries it instead of losing it for the day.
func TestLoopLedgerNoticeRetryWhenPersistFails(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()

	h.loopNoteSilentError(loopInbox, "hub_inbox.go:pendingBatches", errors.New("boom"))
	h.inbox.store.abort()
	h.maybeSendLoopsNotice(ctx)
	st := h.loopLedger()
	st.mu.Lock()
	_, marked := st.noticeSent[string(loopInbox)+"|"+now.Format("2006-01-02")]
	st.mu.Unlock()
	if marked {
		t.Fatalf("failed notice was marked sent; the next sweep would skip it")
	}
}

// An idle hub owes no drain lines, so the drain sweep counts no made: the
// made >= 20 progress notice must not fire on a healthy idle hub.
func TestLoopLedgerDrainIdleCountsNoMade(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"x-design":{"machine":"machine-a","pane":"w1:p1"}}}`)
	ctx := context.Background()
	h.sweepDrainWakes(ctx, now)
	h.sweepDrainWakes(ctx, now)
	if got := h.loopSnapshot()[loopLaneStallDrainWake].Made; got != 0 {
		t.Fatalf("idle drain made=%d, want 0", got)
	}
}

// A backoff pause is an intentional gate, not a stopped loop: the inbox
// records last_tick even while nextAttempt is in the future.
func TestLoopLedgerInboxBackoffStillTicks(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	h.inbox.nextAttempt = now.Add(time.Minute)
	h.flushInbox()
	if last := h.loopSnapshot()[loopInbox].LastTick; last.IsZero() {
		t.Fatalf("inbox last_tick not recorded during backoff")
	}
}

// An owed drain edge counts one made; sweeps while the line stays owed
// without progress count nothing, so an interval-gated line cannot trip the
// progress notice.
func TestLoopLedgerDrainOwedEdgeCountsOnce(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"x-design":{"machine":"machine-a","pane":"w1:p1"}}}`)
	ctx := context.Background()
	h.drainWake = map[string]*drainWakeLane{"x-design": {known: true, drained: false}}
	h.sweepDrainWakes(ctx, now)
	snap := h.loopSnapshot()[loopLaneStallDrainWake]
	if snap.Made != 1 || snap.Done != 0 {
		t.Fatalf("owed edge made=%d done=%d, want 1 and 0", snap.Made, snap.Done)
	}
	// The line stays owed behind the interval gate: no further counts.
	h.drainWake["x-design"].lastSent = now
	h.sweepDrainWakes(ctx, now)
	snap = h.loopSnapshot()[loopLaneStallDrainWake]
	if snap.Made != 1 || snap.Done != 0 {
		t.Fatalf("gated sweep made=%d done=%d, want still 1 and 0", snap.Made, snap.Done)
	}
}

// A busy lane clears its owed line without a send: the clear counts as
// done, balancing the edge's made.
func TestLoopLedgerDrainBusyClearCountsDone(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"x-design":{"machine":"machine-a","pane":"w1:p1"}}}`)
	ctx := context.Background()
	h.mu.Lock()
	h.nodes["machine-a"] = &hubNodeRecord{machineID: "machine-a", state: "connected", activeReported: true, activeJobs: map[string]HubActiveJob{"job-1": {JobID: "job-1", OwnerLane: "x-design"}}}
	h.mu.Unlock()
	h.drainWake = map[string]*drainWakeLane{"x-design": {known: true, drained: true, pending: true}}
	h.sweepDrainWakes(ctx, now)
	snap := h.loopSnapshot()[loopLaneStallDrainWake]
	if snap.Made != 0 || snap.Done != 1 {
		t.Fatalf("busy clear made=%d done=%d, want 0 and 1", snap.Made, snap.Done)
	}
}

// A steady population observed on every tick counts once: one pending spawn
// re-scanned 25 times makes 1, so the progress rule stays quiet.
func TestLoopLedgerSteadyPopulationCountsOnce(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: spawnJobsFixture{}, Out: out, Err: errout}, nil
	}
	req := durableSpawnRequest()
	raw, _ := json.Marshal(req)
	r := httptest.NewRequest("POST", "/v1/spawns", bytes.NewReader(raw))
	r.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	w := httptest.NewRecorder()
	h.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusAccepted {
		t.Fatalf("spawn submit=%d, want 202", w.Code)
	}
	for range 25 {
		h.spawnCoordinatorScan(ctx, func(hubSpawnTask, spawnDrainMarks) bool { return false })
	}
	snap := h.loopSnapshot()[loopSpawnCoordinator]
	if snap.Made != 1 || snap.Done != 0 {
		t.Fatalf("steady spawn made=%d done=%d, want 1 and 0", snap.Made, snap.Done)
	}
	found := false
	for _, m := range h.loopsProgressHits() {
		if m == loopSpawnCoordinator {
			found = true
		}
	}
	if found {
		t.Fatalf("steady population trips the progress rule: %+v", snap)
	}
}

// One long consult pending across many polls counts once: 20 polls of the
// same consult make 1, so the progress rule stays quiet.
func TestLoopLedgerLongConsultCountsOnce(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()
	if _, err := h.storeConsult(ctx, hubConsult{
		ID: "c-long", IdemKey: "idem-long", State: consultQueued,
		RequestID: "missing-op", Created: now,
		ClaimUntil: now.Add(time.Hour), Deadline: now.Add(2 * time.Hour),
	}, false); err != nil {
		t.Fatalf("insert consult: %v", err)
	}
	for range 20 {
		h.reconcileConsults(ctx)
	}
	snap := h.loopSnapshot()[loopConsultCoordinator]
	if snap.Made != 1 || snap.Done != 0 {
		t.Fatalf("long consult made=%d done=%d, want 1 and 0", snap.Made, snap.Done)
	}
	found := false
	for _, m := range h.loopsProgressHits() {
		if m == loopConsultCoordinator {
			found = true
		}
	}
	if found {
		t.Fatalf("long consult trips the progress rule: %+v", snap)
	}
}

// An idle hub has no pending placement snapshots, but the placement pass
// still ticks: no stale notice for an idle placement loop.
func TestLoopLedgerIdlePlacementStillTicks(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()
	h.flushPlacementRecords(ctx)
	if last := h.loopSnapshot()[loopPlacementRecords].LastTick; last.IsZero() {
		t.Fatalf("placement last_tick not recorded on an idle pass")
	}
	now = now.Add(10 * time.Second)
	h.flushPlacementRecords(ctx)
	for _, m := range h.loopsStaleHits(now) {
		if m == loopPlacementRecords {
			t.Fatalf("idle placement flagged stale: %v", h.loopsStaleHits(now))
		}
	}
}

// Each date's row carries only that date's counts: work done on D+1 never
// lands in D's row.
func TestLoopLedgerDayBoundaryCarriesOnlyItsDate(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	bodies := map[string]string{}
	h := loopLedgerTestHub(t, &now, nil)
	h.loopsDocPublish = func(_ context.Context, key, body string) error { bodies[key] = body; return nil }
	h.loopsDocExists = func(_ context.Context, _ string) (bool, error) { return false, nil }
	ctx := context.Background()

	h.loopTick(loopSpawnCoordinator)
	h.loopNoteMade(loopSpawnCoordinator, "r-1")
	h.loopNoteDone(loopSpawnCoordinator, "r-1")
	h.loopTick(loopConsultCoordinator)
	h.loopNoteMade(loopConsultCoordinator, "c-1")
	now = time.Date(2026, 11, 19, 0, 1, 0, 0, time.UTC)
	h.maybeWriteLoopsRow(ctx)
	var day18 loopsRowDoc
	if err := json.Unmarshal([]byte(bodies[loopsRowKey("2026-11-18")]), &day18); err != nil {
		t.Fatalf("day-18 body is not JSON: %v", err)
	}
	byMechanism := map[string]loopsRowEntry{}
	for _, row := range day18.Rows {
		byMechanism[row.Mechanism] = row
	}
	if got := byMechanism[string(loopSpawnCoordinator)]; got.Made != 1 || got.Done != 1 {
		t.Fatalf("day-18 spawn made=%d done=%d, want 1 and 1", got.Made, got.Done)
	}
	if got := byMechanism[string(loopConsultCoordinator)]; got.Made != 1 {
		t.Fatalf("day-18 consult made=%d, want 1", got.Made)
	}

	h.loopTick(loopSpawnCoordinator)
	h.loopNoteMade(loopSpawnCoordinator, "r-2")
	now = time.Date(2026, 11, 20, 0, 1, 0, 0, time.UTC)
	h.maybeWriteLoopsRow(ctx)
	var day19 loopsRowDoc
	if err := json.Unmarshal([]byte(bodies[loopsRowKey("2026-11-19")]), &day19); err != nil {
		t.Fatalf("day-19 body is not JSON: %v", err)
	}
	byMechanism = map[string]loopsRowEntry{}
	for _, row := range day19.Rows {
		byMechanism[row.Mechanism] = row
	}
	if got := byMechanism[string(loopSpawnCoordinator)]; got.Made != 1 || got.Done != 0 {
		t.Fatalf("day-19 spawn made=%d done=%d, want 1 and 0", got.Made, got.Done)
	}
	if got := byMechanism[string(loopConsultCoordinator)]; got.Made != 0 {
		t.Fatalf("day-19 consult made=%d, want 0", got.Made)
	}
}

// One transient silent error notices on its own date only: the next date
// starts clean even though the lifetime streak already ended.
func TestLoopLedgerTransientSilentErrorNoticesOnce(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)

	h.loopNoteSilentError(loopInbox, "hub_inbox.go:pendingBatches", errors.New("boom"))
	h.loopClearSilent("hub_inbox.go:pendingBatches")
	found := false
	for _, m := range h.loopsSilentHits() {
		if m == loopInbox {
			found = true
		}
	}
	if !found {
		t.Fatalf("no silent hit on the error's date")
	}
	now = time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	for _, m := range h.loopsSilentHits() {
		if m == loopInbox {
			t.Fatalf("silent hit leaks into the next date")
		}
	}
}

// A failed row PUT backs off like an unreadable row: the next tick makes
// no new PUT until the backoff has passed.
func TestLoopLedgerFailedPublishBacksOff(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	publishes := 0
	publishErr := errors.New("hk unreachable")
	h := loopLedgerTestHub(t, &now, nil)
	h.loopsDocPublish = func(_ context.Context, _, _ string) error { publishes++; return publishErr }
	h.loopsDocExists = func(_ context.Context, _ string) (bool, error) { return false, nil }
	ctx := context.Background()

	h.loopTick(loopSpawnCoordinator)
	now = time.Date(2026, 11, 19, 0, 1, 0, 0, time.UTC)
	h.maybeWriteLoopsRow(ctx)
	if publishes != 1 {
		t.Fatalf("publishes=%d, want 1", publishes)
	}
	h.maybeWriteLoopsRow(ctx)
	if publishes != 1 {
		t.Fatalf("publishes=%d after an immediate retry, want still 1", publishes)
	}
	publishErr = nil
	now = now.Add(2 * loopsRowRetryAfter)
	h.maybeWriteLoopsRow(ctx)
	if publishes != 2 {
		t.Fatalf("publishes=%d after the backoff, want 2", publishes)
	}
}

// Liveness is process-lifetime, not bucketed: ticks just before UTC
// midnight keep every mechanism fresh on the first sweep of the new date,
// so no false stall notice fires and no daily notice is consumed.
func TestLoopLedgerMidnightRolloverKeepsLiveness(t *testing.T) {
	now := time.Date(2026, 11, 18, 23, 59, 50, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()
	h.startedAt = now.Add(-2 * time.Hour)

	for _, m := range loopMechanisms {
		h.loopTick(m)
	}
	now = time.Date(2026, 11, 19, 0, 0, 5, 0, time.UTC)
	slow := map[loopMechanism]bool{
		loopPaneSweep: true, loopPoolTriggers: true, loopFleetStatus: true,
		loopReviewerEnd: true, loopQuotaLadder: true,
	}
	for _, m := range h.loopsStaleHits(now) {
		if slow[m] {
			t.Fatalf("slow loop %s flagged stale right after midnight: %v", m, h.loopsStaleHits(now))
		}
	}
	for _, hit := range h.loopNoticeHits(now) {
		if slow[hit.Mechanism] && strings.Contains(hit.Reason, "intervals") {
			t.Fatalf("post-midnight stall notice for slow loop %s: %+v", hit.Mechanism, h.loopNoticeHits(now))
		}
	}
	h.maybeSendLoopsNotice(ctx)
	st := h.loopLedger()
	st.mu.Lock()
	defer st.mu.Unlock()
	for key := range st.noticeSent {
		for m := range slow {
			if strings.HasPrefix(key, string(m)+"|") {
				t.Fatalf("slow loop notice sent right after midnight: %s", key)
			}
		}
	}
}

// A hub without a clock (a lightweight test fixture with no time source)
// must not panic in the ledger: every call becomes a no-op.
func TestLoopLedgerNilClockIsNoOp(t *testing.T) {
	h := &HubServer{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	now := time.Now()
	h.loopTick(loopSpawnCoordinator)
	h.loopNoteMade(loopSpawnCoordinator, "r-1")
	h.loopNoteDone(loopSpawnCoordinator, "r-1")
	h.loopSetOldestPending(loopSpawnCoordinator, time.Second)
	h.loopNoteError(loopSpawnCoordinator)
	h.loopNoteSilentError(loopSpawnCoordinator, "hub_spawn_async.go:pendingSpawnPage", errors.New("boom"))
	h.loopClearSilent("hub_spawn_async.go:pendingSpawnPage")
	_ = h.loopSnapshot()
	_ = h.loopsSilentHits()
	_ = h.loopsStaleHits(now)
	_ = h.loopsProgressHits()
	_ = h.loopNoticeHits(now)
	h.maybeWriteLoopsRow(ctx)
	h.maybeSendLoopsNotice(ctx)
	if got := h.loopSnapshot()[loopSpawnCoordinator].Ticks; got != 0 {
		t.Fatalf("clockless ledger ticks=%d, want 0", got)
	}
}

// A settle that finds a live job is not an exit: the consult stays open and
// counts no done, no matter how many passes observe it.
func TestLoopLedgerLiveSettleCountsNoDone(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: spawnJobsFixture{record: map[string]any{"state": "claimed"}}, Out: out, Err: errout}, nil
	}
	req := durableSpawnRequest()
	if _, _, err := h.inbox.store.claimSpawn(ctx, req, "consult-live-job", "parent", now); err != nil {
		t.Fatalf("claim spawn: %v", err)
	}
	if _, err := h.storeConsult(ctx, hubConsult{ID: "c-live", IdemKey: "i-live", State: consultQueued, RequestID: req.RequestID, Job: "consult-live-job", Deadline: now.Add(2 * time.Hour), Created: now}, false); err != nil {
		t.Fatalf("store consult: %v", err)
	}
	h.reconcileConsults(ctx)
	h.reconcileConsults(ctx)
	snap := h.loopSnapshot()[loopConsultCoordinator]
	if snap.Made != 1 || snap.Done != 0 {
		t.Fatalf("live consult made=%d done=%d, want 1 and 0", snap.Made, snap.Done)
	}
	if hits := h.loopsProgressHits(); len(hits) != 0 {
		t.Fatalf("live consult trips the progress rule: %+v", snap)
	}
}

// A respawned consult is still queued work, not a completion: a successful
// respawn counts no done.
func TestLoopLedgerRespawnCountsNoDone(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	h := loopLedgerTestHub(t, &now, nil)
	ctx := context.Background()
	h.consultPlan = func(_ context.Context, _ fleet.ConsultPlanInput) (fleet.ConsultPlan, error) {
		return consultPlanFixture("consult-respawn-job"), nil
	}
	if _, _, err := h.inbox.store.claimSpawn(ctx, consultAuthorRequest(), "author-job", "parent", now); err != nil {
		t.Fatalf("claim author spawn: %v", err)
	}
	if _, err := h.storeConsult(ctx, hubConsult{ID: "c-respawn", IdemKey: "i-respawn", State: consultRunning, RequestID: "missing-op", Job: "consult-respawn-job", AuthorJob: "author-job", Respawns: 0, Deadline: now.Add(2 * time.Hour), Created: now}, false); err != nil {
		t.Fatalf("store consult: %v", err)
	}
	h.reconcileConsults(ctx)
	snap := h.loopSnapshot()[loopConsultCoordinator]
	if snap.Made != 1 || snap.Done != 0 {
		t.Fatalf("respawned consult made=%d done=%d, want 1 and 0", snap.Made, snap.Done)
	}
}

// A pool action whose node reports CloseOpClosed without Settled is still
// pending: no done until a durable terminal transition lands it.
func TestLoopLedgerPoolActionPendingCountsNoDone(t *testing.T) {
	f, _ := poolActionFixture(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.hub.reconcilePoolActions(t.Context())
	}()
	command := nodeCommandRead(t, f.node)
	var op string
	if json.Unmarshal(command["op"], &op) != nil || op != nodeCommandPaneCloseStatus {
		t.Fatalf("command=%s, want %s", command["op"], nodeCommandPaneCloseStatus)
	}
	reply := poolStatus(fleet.CloseOpClosed, false, false)
	nodeCommandReplyTo(t, f.node, command, map[string]any{"result": reply.result})
	<-done
	snap := f.hub.loopSnapshot()[loopPoolActions]
	if snap.Made != 1 || snap.Done != 0 {
		t.Fatalf("pending pool action made=%d done=%d, want 1 and 0", snap.Made, snap.Done)
	}
}

// endWaitingSpawn reports whether the row actually left waiting, so a
// refusal or cancellation that fails to land counts no done.
func TestLoopLedgerEndWaitingReportsTransition(t *testing.T) {
	h := asyncSpawnHub(t)
	ctx := context.Background()
	task := waitingSpawnFixture(t, h, 7, []fleet.StartCondition{{Kind: "task", TaskID: "42", State: "merged"}})
	if !h.endWaitingSpawn(ctx, task, "refused", "nope", 78) {
		t.Fatalf("first endWaitingSpawn did not report a transition")
	}
	if h.endWaitingSpawn(ctx, task, "refused", "nope", 78) {
		t.Fatalf("repeated endWaitingSpawn reported a transition")
	}
}

// An outage that spans UTC midnight counts on the new date too: the streak
// suppresses repeats within a day, not across days.
func TestLoopLedgerStreakSpanningMidnightCountsAgain(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	var logs bytes.Buffer
	h := loopLedgerTestHub(t, &now, &logs)
	h.loopNoteSilentError(loopInbox, "hub_inbox.go:persistDisabled", nil)
	now = time.Date(2026, 11, 19, 0, 1, 0, 0, time.UTC)
	h.loopNoteSilentError(loopInbox, "hub_inbox.go:persistDisabled", nil)
	snap := h.loopSnapshot()
	if snap[loopInbox].SilentErrors != 1 || snap[loopInbox].Errors != 1 {
		t.Fatalf("day-2 silent=%d errors=%d, want 1 and 1", snap[loopInbox].SilentErrors, snap[loopInbox].Errors)
	}
	found := false
	for _, m := range h.loopsSilentHits() {
		if m == loopInbox {
			found = true
		}
	}
	if !found {
		t.Fatalf("no silent hit on day 2 of an ongoing outage")
	}
	if got := loopLedgerCountLines(&logs, "hub loop skipped"); got != 2 {
		t.Fatalf("silent log lines=%d, want 2 (one per date)", got)
	}
}
