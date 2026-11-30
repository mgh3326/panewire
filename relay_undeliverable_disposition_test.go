package panewire

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func dispositionHub(t *testing.T, storePath string) (*HubServer, *fakeHandoffkeep, func()) {
	t.Helper()
	fake, hk, closeServer := newFakeHandoffkeep(t)
	h, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": ackStateOperatorToken, "node-a": ackStateNodeAToken},
		ReportRelayPath:    r20LanesFile(t, `{"lanes":{"lane-sender":{"machine":"node-a","pane":"source-pane"}}}`),
		DeliveryPolicyPath: "default", InboxStorePath: storePath,
		handoffkeep: hk,
		Now:         func() time.Time { return time.Date(2026, 11, 30, 7, 9, 41, 0, time.UTC) },
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		closeServer()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h, fake, closeServer
}

func dispositionEvent(id string) hubJobEventPayload {
	return hubJobEventPayload{JobID: laneEventTransportID("lane-dead", id), Epoch: 1, OwnerLane: "lane-dead", EventID: id, Text: "review requested", PaneID: "source-pane", SourceLane: "lane-sender"}
}

func addEndedDispositionJob(h *HubServer, at time.Time) {
	h.mu.Lock()
	h.jobs["job-ended"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-ended", AgentLabel: "lane-dead", OwnerLane: "lane-owner", Pane: "dead-pane"}, Node: "node-b", Completed: true, PaneGone: true, PaneGoneAt: at, PaneGoneReason: "pane_absent"}
	h.mu.Unlock()
}

func TestUndeliverableInboxOnlyNoticeFailureRecovers(t *testing.T) {
	h, fake, closeServer := dispositionHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"))
	defer closeServer()
	closedAt := h.now().Add(-time.Minute)
	addEndedDispositionJob(h, closedAt)
	event := dispositionEvent("inbox-only-recovery")
	event.DeliveryClass = "inbox"
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "inbox", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable decision was not recorded")
	}
	pending, err := h.inbox.store.pendingUndeliverableNotices()
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending=%d err=%v", len(pending), err)
	}
	var stage string
	if err := h.inbox.store.db.QueryRow(`SELECT delivery_stage FROM lane_inbox WHERE event_key=?`, key).Scan(&stage); err != nil || stage != laneInboxStageUndeliverable {
		t.Fatalf("inbox-only row stage=%q err=%v", stage, err)
	}
	fake.mu.Lock()
	fake.failPostOwnerLane = "lane-sender"
	fake.mu.Unlock()
	h.retryUndeliverableInboxNotices(t.Context())
	fake.mu.Lock()
	fake.failPostOwnerLane = ""
	fake.mu.Unlock()
	h.retryUndeliverableInboxNotices(t.Context())
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 1 {
		t.Fatalf("recovered sender notices=%d owner=%d, want 1", got, len(undeliverableNoticeRows(t, h, "lane-owner")))
	}
	var filed int
	if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_notices_filed FROM lane_inbox WHERE event_key=?`, key).Scan(&filed); err != nil || filed != 1 {
		t.Fatalf("notices_filed=%d err=%v", filed, err)
	}
	var retired int
	if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_relay_retired FROM lane_inbox WHERE event_key=?`, key).Scan(&retired); err != nil || retired != 1 {
		t.Fatalf("inbox-only relay_retired=%d err=%v", retired, err)
	}
}

func TestUndeliverableDiscoveryRetriesFailedDispositionWrite(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("disposition-write-retry")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := h.inbox.store.db.Exec(`CREATE TRIGGER fail_disposition BEFORE UPDATE ON lane_inbox WHEN NEW.delivery_stage='undeliverable' BEGIN SELECT RAISE(FAIL, 'injected disposition failure'); END`); err != nil {
		t.Fatal(err)
	}
	if h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("disposition unexpectedly committed with injected failure")
	}
	if _, err := h.inbox.store.db.Exec(`DROP TRIGGER fail_disposition`); err != nil {
		t.Fatal(err)
	}
	h.retryUndeliverableInboxNotices(t.Context())
	var stage string
	if err := h.inbox.store.db.QueryRow(`SELECT delivery_stage FROM lane_inbox WHERE event_key=?`, key).Scan(&stage); err != nil || stage != laneInboxStageUndeliverable {
		t.Fatalf("reconciled stage=%q err=%v", stage, err)
	}
}

func TestUndeliverableDiscoveryFindsPaneGoneAfterReceipt(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	h.mu.Lock()
	h.jobs["job-ended"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-ended", AgentLabel: "lane-dead", OwnerLane: "lane-owner", Pane: "dead-pane"}, Node: "node-b"}
	h.mu.Unlock()
	event := dispositionEvent("gone-after-receipt")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	h.retryUndeliverableInboxNotices(t.Context())
	var stage string
	if err := h.inbox.store.db.QueryRow(`SELECT delivery_stage FROM lane_inbox WHERE event_key=?`, key).Scan(&stage); err != nil || stage != laneInboxStageQueued {
		t.Fatalf("live job stage=%q err=%v", stage, err)
	}
	h.mu.Lock()
	h.jobs["job-ended"].Completed = true
	h.jobs["job-ended"].PaneGone = true
	h.jobs["job-ended"].PaneGoneAt = h.now()
	h.jobs["job-ended"].PaneGoneReason = "pane_absent"
	h.mu.Unlock()
	h.retryUndeliverableInboxNotices(t.Context())
	if err := h.inbox.store.db.QueryRow(`SELECT delivery_stage FROM lane_inbox WHERE event_key=?`, key).Scan(&stage); err != nil || stage != laneInboxStageUndeliverable {
		t.Fatalf("reconciled pane-gone stage=%q err=%v", stage, err)
	}
}

func TestUndeliverableSkipsDeliveredMustAckRow(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("delivered-must-ack")
	event.NotifyType = "decision"
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := h.inbox.store.recordDelivery(key, "node-c", "w1:p1", h.now()); err != nil {
		t.Fatal(err)
	}
	if h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("delivered must-ack row accepted an undeliverable disposition")
	}
	var stage string
	if err := h.inbox.store.db.QueryRow(`SELECT delivery_stage FROM lane_inbox WHERE event_key=?`, key).Scan(&stage); err != nil || stage != laneInboxStageDelivered {
		t.Fatalf("delivered row stage=%q err=%v", stage, err)
	}
}

func TestUndeliverableRelayUnavailableDistinguishesInboxOnly(t *testing.T) {
	t.Run("inbox only", func(t *testing.T) {
		h, _, _ := deliveryStageHub(t)
		h.handoffkeep = nil
		addEndedDispositionJob(h, h.now().Add(-time.Minute))
		event := dispositionEvent("inbox-only-no-relay")
		event.SourceLane, event.DeliveryClass = "panewire-design", "inbox"
		key := relayEventDedupeKey("lane.event", event)
		if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "inbox", event, h.now(), 0, 0); err != nil {
			t.Fatal(err)
		}
		if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
			t.Fatal("inbox-only disposition was not recorded")
		}
		h.retryUndeliverableInboxNotices(t.Context())
		var retired int
		if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_relay_retired FROM lane_inbox WHERE event_key=?`, key).Scan(&retired); err != nil || retired != 1 {
			t.Fatalf("inbox-only relay_retired=%d err=%v", retired, err)
		}
	})
	t.Run("linked relay waits for client", func(t *testing.T) {
		h, _, _ := deliveryStageHub(t)
		addEndedDispositionJob(h, h.now().Add(-time.Minute))
		event := dispositionEvent("relay-client-unavailable")
		key := relayEventDedupeKey("lane.event", event)
		if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := h.inbox.store.db.Exec(`UPDATE lane_inbox SET relay_id=77 WHERE event_key=?`, key); err != nil {
			t.Fatal(err)
		}
		h.handoffkeep = nil
		if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
			t.Fatal("linked disposition was not recorded")
		}
		h.retryUndeliverableInboxNotices(t.Context())
		var retired int
		if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_relay_retired FROM lane_inbox WHERE event_key=?`, key).Scan(&retired); err != nil || retired != 0 {
			t.Fatalf("linked relay state retired=%d err=%v", retired, err)
		}
	})
}

func TestUndeliverableInterruptWithoutRelayCompletesRetirement(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("interrupt-without-relay")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable disposition was not recorded")
	}
	var noRelay, retired int
	if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_no_relay,undeliverable_relay_retired FROM lane_inbox WHERE event_key=?`, key).Scan(&noRelay, &retired); err != nil || noRelay != 1 || retired != 1 {
		t.Fatalf("no_relay=%d relay_retired=%d err=%v, want both flags set", noRelay, retired, err)
	}
}

func TestUndeliverableRecoveryUsesLogicalKeyAcrossStoredDialects(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dialect sqlDialect
		owner   string
	}{
		{name: "postgres", dialect: postgresDialect{}, owner: "lane-dead"},
		{name: "mysql oversized", dialect: mysqlDialect{}, owner: strings.Repeat("o", mysqlEventKeyMax)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, _ := deliveryStageHub(t)
			store := h.inbox.store
			event := dispositionEvent("logical-key-" + strings.ReplaceAll(tc.name, " ", "-"))
			event.OwnerLane = tc.owner
			key := relayEventDedupeKey("lane.event", event)
			if _, err := store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
				t.Fatal(err)
			}
			storedKey := tc.dialect.storedKey(key)
			if _, err := store.db.Exec(`UPDATE lane_inbox SET event_key=? WHERE event_id=?`, storedKey, event.EventID); err != nil {
				t.Fatal(err)
			}
			store.dialect = tc.dialect
			undecided, err := store.undecidedUndeliverableEvents()
			if err != nil || len(undecided) != 1 || undecided[0].key != key {
				t.Fatalf("undecided=%+v err=%v, want logical key %q", undecided, err, key)
			}
			changed, err := store.declareUndeliverable(undecided[0].key, "job-ended", h.now().Add(-time.Minute), "pane_absent", event.SourceLane, "lane-owner", 0, false, h.now())
			if err != nil || !changed {
				t.Fatalf("declare changed=%t err=%v", changed, err)
			}
			pending, err := store.pendingUndeliverableNotices()
			if err != nil || len(pending) != 1 || pending[0].key != key {
				t.Fatalf("pending=%+v err=%v, want logical key %q", pending, err, key)
			}
			if err := store.markUndeliverableWork(pending[0].key, true, true); err != nil {
				t.Fatal(err)
			}
			var stage string
			var noticesFiled, relayRetired int
			if err := store.db.QueryRow(`SELECT delivery_stage,undeliverable_notices_filed,undeliverable_relay_retired FROM lane_inbox WHERE event_id=?`, event.EventID).Scan(&stage, &noticesFiled, &relayRetired); err != nil || stage != laneInboxStageUndeliverable || noticesFiled != 1 || relayRetired != 1 {
				t.Fatalf("stage=%q notices=%d retired=%d err=%v", stage, noticesFiled, relayRetired, err)
			}
		})
	}
}

type dispositionFlagCapture struct{ args []driver.Value }

type dispositionFlagConnector struct{ capture *dispositionFlagCapture }

func (c dispositionFlagConnector) Connect(context.Context) (driver.Conn, error) {
	return dispositionFlagConn{capture: c.capture}, nil
}
func (c dispositionFlagConnector) Driver() driver.Driver {
	return dispositionFlagDriver{capture: c.capture}
}

type dispositionFlagDriver struct{ capture *dispositionFlagCapture }

func (d dispositionFlagDriver) Open(string) (driver.Conn, error) {
	return dispositionFlagConn{capture: d.capture}, nil
}

type dispositionFlagConn struct{ capture *dispositionFlagCapture }

func (c dispositionFlagConn) Prepare(query string) (driver.Stmt, error) {
	return dispositionFlagStmt{capture: c.capture, query: query}, nil
}
func (dispositionFlagConn) Close() error              { return nil }
func (dispositionFlagConn) Begin() (driver.Tx, error) { return dispositionFlagTx{}, nil }
func (dispositionFlagConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return dispositionFlagTx{}, nil
}

type dispositionFlagTx struct{}

func (dispositionFlagTx) Commit() error   { return nil }
func (dispositionFlagTx) Rollback() error { return nil }

type dispositionFlagStmt struct {
	capture *dispositionFlagCapture
	query   string
}

func (dispositionFlagStmt) Close() error  { return nil }
func (dispositionFlagStmt) NumInput() int { return -1 }
func (s dispositionFlagStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.capture.args = append([]driver.Value(nil), args...)
	return driver.RowsAffected(1), nil
}
func (dispositionFlagStmt) Query([]driver.Value) (driver.Rows, error) {
	event, _ := json.Marshal(dispositionEvent("integer-flags"))
	return &dispositionFlagRows{values: []driver.Value{false, event, "interrupt", int64(0)}}, nil
}

type dispositionFlagRows struct {
	values []driver.Value
	done   bool
}

func (*dispositionFlagRows) Columns() []string {
	return []string{"settled", "payload", "class", "relay_id"}
}
func (*dispositionFlagRows) Close() error { return nil }
func (r *dispositionFlagRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.values)
	return nil
}

func TestUndeliverableDispositionBindsIntegerFlags(t *testing.T) {
	capture := &dispositionFlagCapture{}
	db := sql.OpenDB(dispositionFlagConnector{capture: capture})
	store := newLaneInboxStore(db, postgresDialect{})
	t.Cleanup(func() { _ = store.close() })
	changed, err := store.declareUndeliverable(relayEventDedupeKey("lane.event", dispositionEvent("integer-flags")), "job-ended", time.Now().Add(-time.Minute), "pane_absent", "lane-sender", "lane-owner", 0, false, time.Now())
	if err != nil || !changed {
		t.Fatalf("changed=%t err=%v", changed, err)
	}
	if len(capture.args) < 10 || capture.args[8] != int64(1) || capture.args[9] != int64(1) {
		t.Fatalf("no-relay flags have types/values %T(%v), %T(%v); want integer 1, 1", capture.args[8], capture.args[8], capture.args[9], capture.args[9])
	}
}

func TestRetireRelayReplayDefersWithoutHandoffkeepClient(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	h.handoffkeep = nil
	if h.retireRelayReplay(handoffkeepRelayEvent{ID: 77, Kind: "lane.event", OwnerLane: "lane-dead"}, relayUndeliverableReason) {
		t.Fatal("retirement succeeded without a handoffkeep client")
	}
}

func TestUndeliverableWorkerDoesNotReenterOnDesignInboxNotice(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("design-notice-no-reentry")
	event.SourceLane = "panewire-design"
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable decision was not recorded")
	}
	h.retryUndeliverableInboxNotices(t.Context())
	var filed int
	if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_notices_filed FROM lane_inbox WHERE event_key=?`, key).Scan(&filed); err != nil || filed != 1 {
		t.Fatalf("notices_filed=%d err=%v", filed, err)
	}
	if got := len(undeliverableNoticeRows(t, h, "panewire-design")); got != 1 {
		t.Fatalf("design inbox notice rows=%d, want 1", got)
	}
}

func TestUndeliverableProducerResendDoesNotInjectAfterRouteReturns(t *testing.T) {
	h, fake, closeServer := dispositionHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"))
	defer closeServer()
	closedAt := h.now().Add(-time.Minute)
	addEndedDispositionJob(h, closedAt)
	fake.mu.Lock()
	fake.deliveredStatus = http.StatusServiceUnavailable
	fake.mu.Unlock()
	event := dispositionEvent("undeliverable-resend-no-inject")
	agent := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	if result := h.relayLaneEvent(event, agent); result.PersistFailed {
		t.Fatalf("initial relay failed: %+v", result)
	}
	h.mu.Lock()
	h.jobs["job-successor"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-successor", AgentLabel: "lane-successor", OwnerLane: "lane-dead", Pane: "new-pane"}, Node: "node-c"}
	h.nodes["node-c"] = &hubNodeRecord{machineID: "node-c", state: "connected", agent: agent}
	h.mu.Unlock()
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-dead":{"machine":"node-c","pane":"new-pane","job":"job-successor"}}}`)
	h.mu.Lock()
	h.relayDedupe = make(map[string]int64)
	h.lanePersisted = make(map[string]int64)
	h.laneEventSHA = make(map[string]string)
	h.lanePersistedOrder = lruIndex[string]{}
	h.laneEventSHAOrder = lruIndex[string]{}
	h.mu.Unlock()
	result := h.relayLaneEvent(event, agent)
	if result.Routed || len(agent.relays) != 0 {
		t.Fatalf("undeliverable resend was injected: result=%+v relays=%d", result, len(agent.relays))
	}
}

func TestUndeliverableInboxlessReloadPreservesSourceLane(t *testing.T) {
	fake, hk, closeServer := newFakeHandoffkeep(t)
	defer closeServer()
	closedAt := time.Date(2026, 11, 30, 7, 9, 41, 0, time.UTC)
	event := dispositionEvent("inboxless-source-reload")
	fake.seedUndelivered(handoffkeepRelayEvent{ID: 91, Kind: "lane.event", JobID: event.JobID, Epoch: 1, OwnerLane: event.OwnerLane, EventID: event.EventID, Text: event.Text, Machine: "node-a", PaneID: event.PaneID})
	h, err := NewHubServer(HubServerConfig{
		Tokens:          map[string]string{"operator": ackStateOperatorToken, "node-a": ackStateNodeAToken},
		ReportRelayPath: r20LanesFile(t, `{"lanes":{"lane-sender":{"machine":"node-a","pane":"source-pane"}}}`),
		handoffkeep:     hk,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	addEndedDispositionJob(h, closedAt)
	agent := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	result := h.relayLaneEvent(event, agent)
	if result.PersistFailed || result.Routed {
		t.Fatalf("inbox-less duplicate relay=%+v", result)
	}
	wantID := undeliverableNoticeID(event.OwnerLane, event.EventID)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	for _, stored := range fake.stored {
		if stored.OwnerLane == "lane-sender" && stored.EventID == wantID {
			return
		}
	}
	t.Fatal("inbox-less reload did not file the notice to the captured source lane")
}

func TestUndeliverableRetireFailureRetriesAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	h, fake, closeServer := dispositionHub(t, path)
	defer closeServer()
	closedAt := h.now().Add(-time.Minute)
	addEndedDispositionJob(h, closedAt)
	event := dispositionEvent("retire-restart")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := h.inbox.store.db.Exec(`UPDATE lane_inbox SET relay_id=77 WHERE event_key=?`, key); err != nil {
		t.Fatal(err)
	}
	fake.seedUndelivered(handoffkeepRelayEvent{ID: 77, Kind: "lane.event", OwnerLane: event.OwnerLane, EventID: event.EventID, JobID: event.JobID, Machine: "node-a", PaneID: event.PaneID})
	fake.mu.Lock()
	fake.deliveredFailIDs = map[int64]bool{77: true}
	fake.mu.Unlock()
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable decision was not recorded")
	}
	beforeRetires := fake.count(http.MethodPost, "/v1/relay/events/77/delivered")
	if !h.replayInboxAfterAgeGate(handoffkeepRelayEvent{ID: 77, Kind: "lane.event", OwnerLane: event.OwnerLane, EventID: event.EventID, JobID: event.JobID, Machine: "node-a", PaneID: event.PaneID}) {
		t.Fatal("age gate did not settle the disposition")
	}
	if got := fake.count(http.MethodPost, "/v1/relay/events/77/delivered"); got != beforeRetires {
		t.Fatalf("age gate retired before notices were filed: calls=%d", got)
	}
	h.retryUndeliverableInboxNotices(t.Context())
	_ = h.Close()
	fake.mu.Lock()
	fake.deliveredFailIDs = nil
	fake.mu.Unlock()
	h2, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": ackStateOperatorToken, "node-a": ackStateNodeAToken},
		ReportRelayPath:    r20LanesFile(t, `{"lanes":{"lane-sender":{"machine":"node-a","pane":"source-pane"}}}`),
		DeliveryPolicyPath: "default", InboxStorePath: path, handoffkeep: h.handoffkeep,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h2.Close() })
	h2.retryUndeliverableInboxNotices(t.Context())
	var retired int
	if err := h2.inbox.store.db.QueryRow(`SELECT undeliverable_relay_retired FROM lane_inbox WHERE event_key=?`, key).Scan(&retired); err != nil || retired != 1 {
		t.Fatalf("relay_retired=%d err=%v", retired, err)
	}
}

func TestUndeliverableRetireCompletionBitRetriesAfterCommittedRetire(t *testing.T) {
	h, fake, closeServer := dispositionHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"))
	defer closeServer()
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("retire-bit-retry")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := h.inbox.store.db.Exec(`UPDATE lane_inbox SET relay_id=78 WHERE event_key=?`, key); err != nil {
		t.Fatal(err)
	}
	fake.seedUndelivered(handoffkeepRelayEvent{ID: 78, Kind: "lane.event", OwnerLane: event.OwnerLane, EventID: event.EventID, JobID: event.JobID, Machine: "node-a", PaneID: event.PaneID})
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("disposition was not recorded")
	}
	if _, err := h.inbox.store.db.Exec(`CREATE TRIGGER fail_retire_bit BEFORE UPDATE ON lane_inbox WHEN NEW.undeliverable_relay_retired=1 AND OLD.undeliverable_relay_retired=0 BEGIN SELECT RAISE(FAIL, 'injected completion-bit failure'); END`); err != nil {
		t.Fatal(err)
	}
	h.retryUndeliverableInboxNotices(t.Context())
	if got := fake.count(http.MethodPost, "/v1/relay/events/78/delivered"); got != 1 {
		t.Fatalf("first retire attempts=%d, want one", got)
	}
	if _, err := h.inbox.store.db.Exec(`DROP TRIGGER fail_retire_bit`); err != nil {
		t.Fatal(err)
	}
	h.retryUndeliverableInboxNotices(t.Context())
	var retired int
	if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_relay_retired FROM lane_inbox WHERE event_key=?`, key).Scan(&retired); err != nil || retired != 1 {
		t.Fatalf("relay_retired=%d err=%v", retired, err)
	}
}

func TestUndeliverableSupersededResendFilesNoNotice(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("superseded-no-bounce")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := h.inbox.store.db.Exec(`UPDATE lane_inbox SET superseded_at=? WHERE event_key=?`, h.now().UnixMilli(), key); err != nil {
		t.Fatal(err)
	}
	if h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("superseded row accepted an undeliverable decision")
	}
	h.retryUndeliverableInboxNotices(t.Context())
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 0 {
		t.Fatalf("superseded row filed %d notices", got)
	}
}

func TestUndeliverableRecoveryUsesRecordedSourceLane(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("source-lane-reuse")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable decision was not recorded")
	}
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-reused":{"machine":"node-a","pane":"source-pane"}}}`)
	h.retryUndeliverableInboxNotices(t.Context())
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 1 {
		t.Fatalf("original source lane notices=%d, want 1", got)
	}
	if got := len(undeliverableNoticeRows(t, h, "lane-reused")); got != 0 {
		t.Fatalf("reused pane occupant received %d notices", got)
	}
}

func TestLaneEventSourceLaneIsHubOwnedAtReceipt(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	h.mu.Lock()
	h.jobs["source-job"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "source-job", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"}
	h.mu.Unlock()
	event := dispositionEvent("source-lane-provenance")
	event.SourceLane = "producer-forgery"
	if got := h.relayLaneEvent(event, &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 2), persisted: make(chan hubRelayPersistedEvent, 2)}); got.PersistFailed {
		t.Fatalf("relay failed: %+v", got)
	}
	var payload string
	if err := h.inbox.store.db.QueryRow(`SELECT payload FROM lane_inbox WHERE event_id=?`, event.EventID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var stored hubJobEventPayload
	if err := json.Unmarshal([]byte(payload), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.SourceLane != "lane-sender" {
		t.Fatalf("stored source lane=%q, want hub-resolved lane-sender", stored.SourceLane)
	}
}

func TestUndeliverableNoticeReloadDoesNotBounceHubNotice(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	closedAt := h.now().Add(-time.Minute)
	addEndedDispositionJob(h, closedAt)
	h.mu.Lock()
	h.jobs["job-sender"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-sender", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"}
	h.mu.Unlock()
	event := dispositionEvent("original-to-dead-lane")
	if got := h.relayLaneEvent(event, &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}); got.PersistFailed {
		t.Fatalf("relay failed: %+v", got)
	}
	rows := undeliverableNoticeRows(t, h, "lane-sender")
	if len(rows) != 1 {
		t.Fatalf("initial notices=%d, want one", len(rows))
	}
	var notice hubJobEventPayload
	if err := json.Unmarshal([]byte(rows[0]), &notice); err != nil {
		t.Fatal(err)
	}
	// Rebuild process-local relay identities to exercise the durable 200 reload.
	h.mu.Lock()
	h.relayDedupe = make(map[string]int64)
	h.lanePersisted = make(map[string]int64)
	h.laneEventSHA = make(map[string]string)
	h.lanePersistedOrder = lruIndex[string]{}
	h.laneEventSHAOrder = lruIndex[string]{}
	h.mu.Unlock()
	h.relayLaneEvent(notice, nil)
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 1 {
		t.Fatalf("reloaded hub notice bounced into %d notices", got)
	}
}

func TestClearHubJobPaneGoneAllowsSecondClosureTime(t *testing.T) {
	first := time.Date(2026, 11, 30, 7, 0, 0, 0, time.UTC)
	second := first.Add(time.Hour)
	hk := &ownerFenceHK{record: map[string]any{"state": "spawned", "owner_node": "machine-b", "owner_epoch": float64(2)}}
	h, _ := ownerFenceHub(t, hk)
	rec := h.jobs["fenced-job"]
	markHubJobPaneGone(rec, first, "first")
	intent := hubOwnerTransfer{Job: "fenced-job", From: "machine-a", To: "machine-b", Epoch: 1}
	if err := h.saveOwnerTransfer(intent); err != nil {
		t.Fatal(err)
	}
	if !h.recoverOwnerTransfer(t.Context(), intent) {
		t.Fatal("owner transfer did not recover")
	}
	markHubJobPaneGone(rec, second, "second")
	if !rec.PaneGone || !rec.PaneGoneAt.Equal(second) || rec.PaneGoneReason != "second" {
		t.Fatalf("second pane closure=%+v", rec)
	}
}
