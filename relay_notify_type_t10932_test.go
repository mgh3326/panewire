package panewire

// hk 10932: relay.inject carries a lane.event's notify_type to a node that
// announces relay_notify_type_v1, the node keeps it on a held row, and an info
// moves only the delivery time of its pane, not the order time.

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestRelayNotifyTypeOnTheWire: the first send and the replay after a hub
// restart carry notify_type to a node that announced the capability, and send
// today's bytes, byte for byte, to one that did not.
func TestRelayNotifyTypeOnTheWire(t *testing.T) {
	older := slices.DeleteFunc(slices.Clone(hubSpawnCapabilities), func(c string) bool { return c == hubCapabilityRelayNotifyType })
	for _, node := range []struct {
		name         string
		capabilities []string
		announced    bool
	}{
		{name: "announced", capabilities: hubSpawnCapabilities, announced: true},
		{name: "older node", capabilities: older},
	} {
		for _, notifyType := range []string{"info", "order"} {
			t.Run(node.name+" "+notifyType, func(t *testing.T) {
				rig := t989Start(t, "w1:pA")
				rig.hub.Close()
				rig.inboxPath = filepath.Join(t.TempDir(), "inbox.sqlite3")
				rig.startHub()
				rig.helloFrom("host-a", rig.dest, node.capabilities)
				t650Send(t, rig.hub, "host-b", rig.src, "lane.event", map[string]any{"owner_lane": t989Lane, "event_id": "typed-1", "text": "note", "notify_type": notifyType, "epoch": 1})

				check := func(step string) {
					t.Helper()
					directive := rig.directive()
					want := fmt.Sprintf(`{"type":"relay.inject","kind":"lane.event","job_id":%q,"pane":"w1:pA","text":%q,"lane":%q,"event_id":%d,"deliver":"idle"`,
						laneEventTransportID(t989Lane, "typed-1"), laneEventRelayText(hubJobEventPayload{OwnerLane: t989Lane, Text: "note"}), t989Lane, directive.EventID)
					if node.announced {
						want += fmt.Sprintf(`,"notify_type":%q`, notifyType)
					}
					want += "}"
					wire, err := json.Marshal(directive)
					if err != nil {
						t.Fatal(err)
					}
					if string(wire) != want {
						t.Fatalf("%s wire:\n got %s\nwant %s", step, wire, want)
					}
					if _, ok := parseHubOutbound(wire); !ok {
						t.Fatalf("%s: node rejected %s", step, wire)
					}
				}
				check("first send")

				// The restarted hub rebuilds the event from its handoffkeep
				// record, which has no notify_type.
				if err := rig.hub.Close(); err != nil {
					t.Fatal(err)
				}
				rig.startHub()
				t.Cleanup(func() { rig.hub.Close() })
				rig.helloFrom("host-a", rig.dest, node.capabilities)
				check("replay")
			})
		}
	}
}

// TestRelayNotifyTypeNeverOnHeldBatch: a held batch can hold orders, so no
// directive for one carries a type, on the released batch or for any event id
// with the held- prefix.
func TestRelayNotifyTypeNeverOnHeldBatch(t *testing.T) {
	event := quietEvent("held-20261228T000000.000000000Z-x", "[batch 1]")
	event.NotifyType = relayNotifyTypeInfo
	if got := relayInjectDirective("lane.event", event, reportRelayRoute{Pane: "w1:p1"}, 7); got.NotifyType != "" {
		t.Fatalf("held batch directive notify_type = %q", got.NotifyType)
	}

	h, a, now, _, _ := holdHub(t, "", true)
	a.relayNotifyType.Store(true)
	holdNotice(t, h, a, "first", "ready", "READY ready for review")
	holdNotice(t, h, a, "second", "findings", "FINDINGS review complete")
	h.flushInbox()
	holdIdle(h, *now)
	h.flushInbox()
	d := holdReceive(t, a)
	if !strings.HasPrefix(d.Text, "[batch 2:") || d.NotifyType != "" {
		t.Fatalf("batch = %+v", d)
	}
}

func TestRelayNotifyTypeNodeParser(t *testing.T) {
	const durable = `"type":"relay.inject","kind":"lane.event","job_id":"job-1","pane":"w1:p1","text":"note","lane":"lane-a","event_id":7,"deliver":"idle"`
	const short = `"type":"relay.inject","job_id":"job-1","pane":"w1:p1","text":"note"`
	for _, tc := range []struct {
		name   string
		fields string
		ok     bool
		want   string
	}{
		{name: "eight fields", fields: durable, ok: true},
		{name: "info", fields: durable + `,"notify_type":"info"`, ok: true, want: "info"},
		{name: "hyphen", fields: durable + `,"notify_type":"idle-wake"`, ok: true, want: "idle-wake"},
		{name: "unknown type", fields: durable + `,"notify_type":"some_new-type"`, ok: true, want: "some_new-type"},
		{name: "32 bytes", fields: durable + `,"notify_type":"` + strings.Repeat("a", 32) + `"`, ok: true, want: strings.Repeat("a", 32)},
		{name: "33 bytes", fields: durable + `,"notify_type":"` + strings.Repeat("a", 33) + `"`},
		{name: "uppercase", fields: durable + `,"notify_type":"Info"`},
		{name: "space", fields: durable + `,"notify_type":"an info"`},
		{name: "digit", fields: durable + `,"notify_type":"info2"`},
		{name: "number", fields: durable + `,"notify_type":1`},
		{name: "null", fields: durable + `,"notify_type":null`},
		{name: "object", fields: durable + `,"notify_type":{}`},
		{name: "another ninth field", fields: durable + `,"priority":"low"`},
		{name: "ten fields", fields: durable + `,"notify_type":"info","priority":"low"`},
		{name: "four fields", fields: short, ok: true},
		{name: "five fields", fields: short + `,"kind":"lane.event"`, ok: true},
		{name: "notify_type in place of kind", fields: short + `,"notify_type":"info"`},
		{name: "six fields", fields: short + `,"kind":"lane.event","notify_type":"info"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message, ok := parseHubOutbound([]byte("{" + tc.fields + "}"))
			if ok != tc.ok || message.NotifyType != tc.want {
				t.Fatalf("parsed=%t notify_type=%q, want %t %q", ok, message.NotifyType, tc.ok, tc.want)
			}
		})
	}
}

// TestRelayNotifyTypeSurvivesHoldReopenAndRelease: the type is on the held row
// from the offer, through a store reopen and a rearm, to the delivery record. A
// row without the column reads as unknown and counts as an order.
func TestRelayNotifyTypeSurvivesHoldReopenAndRelease(t *testing.T) {
	for _, tc := range []struct {
		name       string
		notifyType string
		legacy     bool
		wantOrder  bool
	}{
		{name: "info", notifyType: "info"},
		{name: "order", notifyType: "order", wantOrder: true},
		{name: "row written without the column", notifyType: "info", legacy: true, wantOrder: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r27GuardInbox(t)
			path := filepath.Join(t.TempDir(), "store.db")
			store, err := OpenStore(path)
			if err != nil {
				t.Fatal(err)
			}
			busy := &r27FakeHerdr{t: t, getStatus: "working", waitStatus: "idle", waitGate: make(chan struct{}), started: make(chan struct{}, 8)}
			client, _, _ := r27Node(t, store, busy)
			ctx, stop := context.WithCancel(t.Context())
			message := r27Directive(10932, "typed note", "idle")
			message.NotifyType = tc.notifyType
			client.relayBusyManager().offer(ctx, message)
			r27WaitStarted(t, busy)
			// The held row is checked on the offering node, then that node
			// stops.
			held, found, err := store.RelayHeldByKey(t.Context(), "lane-a", 10932)
			if err != nil || !found || held.NotifyType != tc.notifyType {
				t.Fatalf("held = %+v found=%t err=%v", held, found, err)
			}
			stop()
			want := tc.notifyType
			if tc.legacy {
				want = ""
				if _, err := store.db.Exec(`ALTER TABLE relay_held DROP COLUMN notify_type`); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := OpenStore(path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			all, err := reopened.RelayHeldAll(t.Context())
			if err != nil || len(all) != 1 || all[0].NotifyType != want {
				t.Fatalf("after reopen = %+v err=%v, want notify_type %q", all, err, want)
			}
			idle := &r27FakeHerdr{t: t, getStatus: "idle", waitStatus: "idle", waitGate: make(chan struct{}), started: make(chan struct{}, 8)}
			openGate := sync.OnceFunc(func() { close(idle.waitGate) })
			defer openGate()
			next, _, events := r27Node(t, reopened, idle)
			// The first send fails, so the row is held again before it lands.
			sends := 0
			next.relayInject = func(context.Context, string, string) bool {
				sends++
				return sends > 1
			}
			releaseCtx, stopRelease := context.WithCancel(t.Context())
			defer stopRelease()
			next.relayBusyManager().release(releaseCtx, "fixture-pane", false)
			rearmed, found, err := reopened.RelayHeldByKey(t.Context(), "lane-a", 10932)
			if err != nil || !found || rearmed.NotifyType != want || rearmed.Attempts != 1 {
				t.Fatalf("rearmed = %+v found=%t err=%v, want notify_type %q", rearmed, found, err, want)
			}
			// The failed send armed a waiter; its wait ending delivers the row.
			openGate()
			awaitClientEvent(t, 5*time.Second, events, "relay.delivered")

			_, ordered, err := reopened.RelayFirstDeliveryNotice(t.Context(), "fixture-pane")
			if err != nil {
				t.Fatal(err)
			}
			_, delivered, err := reopened.RelayFirstDeliveredLastAt(t.Context(), "fixture-pane")
			if err != nil {
				t.Fatal(err)
			}
			if !delivered || ordered != tc.wantOrder {
				t.Fatalf("delivered=%t ordered=%t, want true %t", delivered, ordered, tc.wantOrder)
			}
		})
	}
}

// relayOrderRow is one pane's first-delivery row, times as offsets from base; a
// zero column reads as -1.
type relayOrderRow struct {
	delivered, order, other time.Duration
	head                    string
}

func readRelayOrderRow(t *testing.T, store *Store, pane string, base time.Time) relayOrderRow {
	t.Helper()
	var delivered, order, other int64
	var row relayOrderRow
	if err := store.db.QueryRow(`SELECT delivered_at, order_at, other_at, blocked_head FROM relay_pane_first_delivery WHERE pane=?`, pane).Scan(&delivered, &order, &other, &row.head); err != nil {
		t.Fatal(err)
	}
	offset := func(ms int64) time.Duration {
		if ms == 0 {
			return -1
		}
		return time.UnixMilli(ms).Sub(base)
	}
	row.delivered, row.order, row.other = offset(delivered), offset(order), offset(other)
	return row
}

func TestRelayOrderTimeRecording(t *testing.T) {
	base := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	other := typedLaneEvent("[lane] do this")
	type delivery struct {
		id         int64
		at         time.Duration
		text       string
		notifyType string
	}
	order := func(id int64, at time.Duration) delivery { return delivery{id, at, other, "order"} }
	info := func(id int64, at time.Duration) delivery { return delivery{id, at, other, "info"} }
	blocked := func(id int64, at time.Duration) delivery { return delivery{id, at, testBlockedNotice, "blocked"} }
	const none = time.Duration(-1)
	for _, tc := range []struct {
		name string
		in   []delivery
		want relayOrderRow
	}{
		{name: "order", in: []delivery{order(1, time.Second)}, want: relayOrderRow{delivered: time.Second, order: time.Second, other: time.Second}},
		{name: "unknown type", in: []delivery{{1, time.Second, other, ""}}, want: relayOrderRow{delivered: time.Second, order: time.Second, other: time.Second}},
		{name: "info only", in: []delivery{info(1, time.Second)}, want: relayOrderRow{delivered: time.Second, order: none, other: none}},
		{name: "order then info", in: []delivery{order(1, time.Second), info(2, time.Minute)}, want: relayOrderRow{delivered: time.Minute, order: time.Second, other: time.Second}},
		{name: "info then order", in: []delivery{info(1, time.Second), order(2, time.Minute)}, want: relayOrderRow{delivered: time.Minute, order: time.Minute, other: time.Minute}},
		{name: "info then a late older order", in: []delivery{info(1, time.Minute), blocked(2, time.Second)}, want: relayOrderRow{delivered: time.Minute, order: time.Second, other: none, head: "abc1234"}},
		{name: "blocked notice then info", in: []delivery{blocked(1, time.Second), info(2, time.Minute)}, want: relayOrderRow{delivered: time.Minute, order: time.Second, other: none, head: "abc1234"}},
		{name: "blocked notice and info in one millisecond", in: []delivery{blocked(1, time.Second), info(2, time.Second)}, want: relayOrderRow{delivered: time.Second, order: time.Second, other: none, head: "abc1234"}},
		{name: "blocked and other in one millisecond", in: []delivery{blocked(1, time.Second), order(2, time.Second)}, want: relayOrderRow{delivered: time.Second, order: time.Second, other: time.Second}},
		{name: "blocked notice newer than an order, after a newer info", in: []delivery{order(1, time.Second), info(2, time.Hour), blocked(3, time.Minute)}, want: relayOrderRow{delivered: time.Hour, order: time.Minute, other: time.Second, head: "abc1234"}},
		{name: "replay of an info", in: []delivery{order(1, time.Second), info(2, time.Minute), {2, time.Hour, testBlockedNotice, "order"}}, want: relayOrderRow{delivered: time.Minute, order: time.Second, other: time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMemoryStore(t)
			defer store.Close()
			for _, d := range tc.in {
				if err := store.RecordRelayDeliveredText(t.Context(), "lane-a", d.id, "pane-a", d.text, d.notifyType, base.Add(d.at)); err != nil {
					t.Fatal(err)
				}
			}
			if got := readRelayOrderRow(t, store, "pane-a", base); got != tc.want {
				t.Fatalf("row = %+v, want %+v", got, tc.want)
			}
			first, ok, err := store.RelayFirstDeliveryNotice(t.Context(), "pane-a")
			if err != nil || ok != (tc.want.order != none) || ok && !first.At.Equal(base.Add(tc.want.order)) {
				t.Fatalf("notice = %+v ok=%t err=%v, want order_at %v", first, ok, err, tc.want.order)
			}
			last, found, err := store.RelayFirstDeliveredLastAt(t.Context(), "pane-a")
			if err != nil || !found || !last.Equal(base.Add(tc.want.delivered)) {
				t.Fatalf("delivered = %v found=%t err=%v", last, found, err)
			}
		})
	}
}

// TestRelayOrderTimeOnOpen: a store made before order_at takes it from
// delivered_at, an open never moves it for an info, and an older binary's
// other delivery after a rollback raises it.
func TestRelayOrderTimeOnOpen(t *testing.T) {
	base := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "store.db")
	var store *Store
	reopen := func() {
		t.Helper()
		if store != nil {
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		if store, err = OpenStore(path); err != nil {
			t.Fatal(err)
		}
	}
	record := func(id int64, pane, notifyType string, at time.Duration) {
		t.Helper()
		if err := store.RecordRelayDeliveredText(t.Context(), "lane-a", id, pane, "text "+strconv.FormatInt(id, 10), notifyType, base.Add(at)); err != nil {
			t.Fatal(err)
		}
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := store.db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	check := func(step, pane string, want relayOrderRow) {
		t.Helper()
		if got := readRelayOrderRow(t, store, pane, base); got != want {
			t.Fatalf("%s: %s = %+v, want %+v", step, pane, got, want)
		}
	}

	reopen()
	record(1, "pane-a", "order", time.Second)
	exec(`ALTER TABLE relay_pane_first_delivery DROP COLUMN order_at`)
	exec(`ALTER TABLE relay_pane_first_delivery DROP COLUMN info_at`)
	reopen()
	check("migrated", "pane-a", relayOrderRow{delivered: time.Second, order: time.Second, other: time.Second})

	record(2, "pane-a", "info", time.Minute)
	record(3, "pane-info", "info", time.Minute)
	reopen()
	check("reopened", "pane-a", relayOrderRow{delivered: time.Minute, order: time.Second, other: time.Second})
	check("reopened", "pane-info", relayOrderRow{delivered: time.Minute, order: -1, other: -1})

	// An older binary moves delivered_at and other_at, and leaves order_at.
	exec(`UPDATE relay_pane_first_delivery SET delivered_at=?, other_at=? WHERE pane='pane-a'`, base.Add(time.Hour).UnixMilli(), base.Add(time.Hour).UnixMilli())
	reopen()
	check("after rollback", "pane-a", relayOrderRow{delivered: time.Hour, order: time.Hour, other: time.Hour})

	// A pane the seed adds on open starts with order_at at its delivery time.
	exec(`DELETE FROM relay_pane_first_delivery WHERE pane='pane-a'`)
	reopen()
	defer store.Close()
	check("seeded", "pane-a", relayOrderRow{delivered: time.Minute, order: time.Minute, other: time.Minute})
}

// TestRelayOrderTimeAfterRolledBackNotice: an older binary's blocked-head
// notice moves only delivered_at, and still counts as an order on the next
// open, at its own time and with its head. A later info does not.
func TestRelayOrderTimeAfterRolledBackNotice(t *testing.T) {
	base := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		before []string // notify_type of each delivery before the rollback
	}{
		{name: "new pane"},
		{name: "after an order", before: []string{"order"}},
		{name: "after an info", before: []string{"info"}},
		{name: "after an order and an info", before: []string{"order", "info"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "store.db")
			store, err := OpenStore(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { store.Close() }()
			record := func(id int64, notifyType string, at time.Duration) {
				t.Helper()
				if err := store.RecordRelayDeliveredText(t.Context(), "lane-a", id, "pane-a", "text", notifyType, base.Add(at)); err != nil {
					t.Fatal(err)
				}
			}
			reopen := func() {
				t.Helper()
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				if store, err = OpenStore(path); err != nil {
					t.Fatal(err)
				}
			}
			check := func(step string, delivered time.Duration) {
				t.Helper()
				first, ok, err := store.RelayFirstDeliveryNotice(t.Context(), "pane-a")
				if err != nil || !ok || !first.At.Equal(base.Add(time.Hour)) || first.BlockedHead != "abc1234" {
					t.Fatalf("%s: notice = %+v ok=%t err=%v, want the order at +1h", step, first, ok, err)
				}
				if got := readRelayOrderRow(t, store, "pane-a", base); got.delivered != delivered {
					t.Fatalf("%s: delivered = %v, want %v", step, got.delivered, delivered)
				}
			}
			for i, notifyType := range tc.before {
				record(int64(i+1), notifyType, time.Duration(i+1)*time.Second)
			}
			// The statement a binary without order_at records a blocked-head
			// notice with.
			if _, err := store.db.Exec(`INSERT INTO relay_pane_first_delivery(pane,delivered_at,blocked_head,other_at) VALUES(?,?,?,?)
ON CONFLICT(pane) DO UPDATE SET
 blocked_head=CASE
  WHEN excluded.delivered_at > relay_pane_first_delivery.delivered_at THEN excluded.blocked_head
  WHEN excluded.delivered_at = relay_pane_first_delivery.delivered_at AND excluded.blocked_head <> relay_pane_first_delivery.blocked_head THEN ''
  ELSE relay_pane_first_delivery.blocked_head END,
 delivered_at=MAX(relay_pane_first_delivery.delivered_at, excluded.delivered_at),
 other_at=MAX(relay_pane_first_delivery.other_at, excluded.other_at)`, "pane-a", base.Add(time.Hour).UnixMilli(), "abc1234", 0); err != nil {
				t.Fatal(err)
			}
			reopen()
			check("after rollback", time.Hour)
			record(10, "info", 2*time.Hour)
			reopen()
			check("info after it", 2*time.Hour)
		})
	}
}
