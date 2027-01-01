package panewire

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// typedLaneEvent is the text the node records for a lane.event whose notice is
// body: the typed line, built by the same function the relay uses.
func typedLaneEvent(body string) string {
	return laneEventRelayText(hubJobEventPayload{OwnerLane: "lane-a", Text: body})
}

var (
	testBlockedNotice = typedLaneEvent("[mergewake] BLOCKED owner/repo#12 head=abc1234 | review stalled")
	testFindingsText  = typedLaneEvent("[mergewake] FINDINGS owner/repo#12 head=abc1234 | 2 findings")
)

// TestBlockedHeadNotice: the pure function that decides a relay text is a
// blocked-head notice, and names its head, shape by shape.
func TestBlockedHeadNotice(t *testing.T) {
	for _, tc := range []struct {
		name string
		text string
		want string
	}{
		{name: "blocked notice", text: "[mergewake] BLOCKED owner/repo#12 head=abc1234 | please fix", want: "abc1234"},
		{name: "review stalled blocked notice", text: testBlockedNotice, want: "abc1234"},
		{name: "full 40 hex head", text: "[mergewake] BLOCKED o/r#1 head=0123456789abcdef0123456789abcdef01234567 | x", want: "0123456789abcdef0123456789abcdef01234567"},
		{name: "trailing newline is still one line", text: testBlockedNotice + "\n", want: "abc1234"},
		{name: "bare notice without the lane.event prefix", text: "[mergewake] BLOCKED owner/repo#12 head=abc1234 | please fix", want: "abc1234"},
		{name: "findings", text: testFindingsText},
		{name: "findings with the lane.event prefix", text: typedLaneEvent("[mergewake] FINDINGS owner/repo#12 head=abc1234 | 2 findings")},
		{name: "prefix without the separator", text: "(같은 내용이 두 번 보이면 재실행 금지) [event] lane-a [mergewake] BLOCKED owner/repo#12 head=abc1234 | x"},
		{name: "review blocked", text: "[mergewake] REVIEW BLOCKED owner/repo#12 head=abc1234 | x"},
		{name: "batch of blocked and findings", text: testBlockedNotice + "\n" + testFindingsText},
		{name: "batch of two blocked notices", text: testBlockedNotice + "\n[mergewake] BLOCKED owner/repo#13 head=def5678 | x"},
		{name: "second marker on the line", text: testBlockedNotice + " [mergewake] x"},
		{name: "another event before the notice", text: "order from lane\n" + testBlockedNotice},
		{name: "uppercase hex", text: "[mergewake] BLOCKED owner/repo#12 head=ABC1234 | x"},
		{name: "hex shorter than 7", text: "[mergewake] BLOCKED owner/repo#12 head=abc123 | x"},
		{name: "hex longer than 40", text: "[mergewake] BLOCKED owner/repo#12 head=0123456789abcdef0123456789abcdef012345678 | x"},
		{name: "not hex", text: "[mergewake] BLOCKED owner/repo#12 head=xyz1234 | x"},
		{name: "no bar after head", text: "[mergewake] BLOCKED owner/repo#12 head=abc1234 x"},
		{name: "empty", text: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := blockedHeadNotice(tc.text); got != tc.want {
				t.Fatalf("blockedHeadNotice(%q) = %q, want %q", tc.text, got, tc.want)
			}
		})
	}
}

// TestRelayFirstDeliveryNoticeRecording: the pane's first-delivery row follows
// Desired 2 through the cases the brief names.
func TestRelayFirstDeliveryNoticeRecording(t *testing.T) {
	store := NewMemoryStore(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
	at := func(d time.Duration) time.Time { return base.Add(d) }
	pane := "pane-a"

	// check reads the pane's row and compares it with the expected head, first
	// delivery and other delivery (zero other means none).
	check := func(step string, wantAt time.Time, wantHead string, wantOther time.Time) {
		t.Helper()
		got, ok, err := store.RelayFirstDeliveryNotice(ctx, pane)
		if err != nil || !ok {
			t.Fatalf("%s: row ok=%t err=%v", step, ok, err)
		}
		if got.At.UnixMilli() != wantAt.UnixMilli() || got.BlockedHead != wantHead {
			t.Fatalf("%s: first delivery = (%v, %q), want (%v, %q)", step, got.At, got.BlockedHead, wantAt, wantHead)
		}
		if wantOther.IsZero() != got.OtherAt.IsZero() || got.OtherAt.UnixMilli() != wantOther.UnixMilli() {
			t.Fatalf("%s: other delivery = %v, want %v", step, got.OtherAt, wantOther)
		}
	}

	// First delivery is a notice.
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 1, pane, testBlockedNotice, "", at(0)); err != nil {
		t.Fatal(err)
	}
	check("first notice", at(0), "abc1234", time.Time{})

	// An other delivery after it: the head is cleared, other_at moves.
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 2, pane, testFindingsText, "", at(time.Minute)); err != nil {
		t.Fatal(err)
	}
	check("other after notice", at(time.Minute), "", at(time.Minute))

	// A notice after the other: the head is back, other_at stays.
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 3, pane, testBlockedNotice, "", at(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	check("notice after other", at(2*time.Minute), "abc1234", at(time.Minute))

	// A replay of an event already recorded changes none of the three columns,
	// even with other text for the key.
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 3, pane, testFindingsText, "", at(3*time.Minute)); err != nil {
		t.Fatal(err)
	}
	check("replay", at(2*time.Minute), "abc1234", at(time.Minute))

	// A late-recorded older delivery never replaces the newest one's head, and
	// an older other delivery moves other_at only if it is newer.
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 4, pane, testFindingsText, "", at(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	check("late older other", at(2*time.Minute), "abc1234", at(time.Minute))
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 5, pane, typedLaneEvent("[mergewake] BLOCKED owner/repo#12 head=fff0000 | x"), "", at(90*time.Second)); err != nil {
		t.Fatal(err)
	}
	check("late older notice", at(2*time.Minute), "abc1234", at(time.Minute))

	// A plain RecordRelayDelivered has no text at hand: it is an other delivery.
	if err := store.RecordRelayDelivered(ctx, "lane-a", 6, pane, "sha", at(4*time.Minute)); err != nil {
		t.Fatal(err)
	}
	check("plain record", at(4*time.Minute), "", at(4*time.Minute))

	// Two deliveries in the same millisecond that disagree leave the head empty;
	// agreeing ones keep it.
	same := at(5 * time.Minute)
	paneB := "pane-b"
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 7, paneB, testBlockedNotice, "", same); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 8, paneB, typedLaneEvent("[mergewake] BLOCKED owner/repo#13 head=def5678 | x"), "", same); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := store.RelayFirstDeliveryNotice(ctx, paneB); got.BlockedHead != "" || !got.OtherAt.IsZero() {
		t.Fatalf("same millisecond, different heads: head=%q other=%v, want empty head and no other", got.BlockedHead, got.OtherAt)
	}
	paneC := "pane-c"
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 9, paneC, testBlockedNotice, "", same); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 10, paneC, testBlockedNotice, "", same); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := store.RelayFirstDeliveryNotice(ctx, paneC); got.BlockedHead != "abc1234" {
		t.Fatalf("same millisecond, same head: head=%q, want abc1234", got.BlockedHead)
	}
	paneD := "pane-d"
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 11, paneD, testBlockedNotice, "", same); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 12, paneD, testFindingsText, "", same); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := store.RelayFirstDeliveryNotice(ctx, paneD); got.BlockedHead != "" || got.OtherAt.UnixMilli() != same.UnixMilli() {
		t.Fatalf("same millisecond, notice then other: head=%q other=%v", got.BlockedHead, got.OtherAt)
	}
}

// TestRelayFirstDeliveryColumnsOnOpen: a store made before the columns opens,
// keeps delivered_at, starts other_at from it, and a second open changes nothing.
func TestRelayFirstDeliveryColumnsOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	ctx := context.Background()
	base := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)

	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 1, "pane-a", testBlockedNotice, "", base); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDelivered(ctx, "lane-b", 2, "pane-b", "sha", base.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	// Turn the store into one an older binary made: the two columns are gone.
	for _, q := range []string{
		`ALTER TABLE relay_pane_first_delivery DROP COLUMN blocked_head`,
		`ALTER TABLE relay_pane_first_delivery DROP COLUMN other_at`,
	} {
		if _, err := store.db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	gotA, ok, err := reopened.RelayFirstDeliveryNotice(ctx, "pane-a")
	if err != nil || !ok {
		t.Fatalf("pane-a after upgrade: ok=%t err=%v", ok, err)
	}
	if gotA.At.UnixMilli() != base.UnixMilli() || gotA.BlockedHead != "" || gotA.OtherAt.UnixMilli() != base.UnixMilli() {
		t.Fatalf("pane-a after upgrade = %+v, want delivered_at kept, no head, other_at at delivered_at", gotA)
	}
	before := relayFirstDeliveryRows(t, reopened)
	if err := reopened.db.Close(); err != nil {
		t.Fatal(err)
	}

	// A second open with both columns present changes nothing.
	again, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	after := relayFirstDeliveryRows(t, again)
	if before != after {
		t.Fatalf("second open changed rows:\nbefore %s\nafter  %s", before, after)
	}

	// A pane the seed adds on open gets other_at at its delivery time too, and a
	// later open does not reset a value the seed left.
	if _, err := again.db.Exec(`DELETE FROM relay_pane_first_delivery`); err != nil {
		t.Fatal(err)
	}
	if err := again.db.Close(); err != nil {
		t.Fatal(err)
	}
	seeded, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seeded.db.Close()
	gotB, ok, err := seeded.RelayFirstDeliveryNotice(ctx, "pane-b")
	if err != nil || !ok || gotB.OtherAt.UnixMilli() != base.Add(time.Hour).UnixMilli() {
		t.Fatalf("seeded pane-b = %+v ok=%t err=%v, want other_at at its delivery", gotB, ok, err)
	}
	if err := seeded.RecordRelayDeliveredText(ctx, "lane-a", 3, "pane-b", testBlockedNotice, "", base.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := seeded.RelayFirstDeliveryNotice(ctx, "pane-b"); got.BlockedHead != "abc1234" || got.OtherAt.UnixMilli() != base.Add(time.Hour).UnixMilli() {
		t.Fatalf("after a notice on a seeded pane = %+v", got)
	}
}

// relayFirstDeliveryRows renders every first-delivery row, for comparing two
// states of the table.
func relayFirstDeliveryRows(t *testing.T, store *Store) string {
	t.Helper()
	rows, err := store.db.Query(`SELECT pane, delivered_at, blocked_head, other_at, order_at FROM relay_pane_first_delivery ORDER BY pane`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := ""
	for rows.Next() {
		var pane, head string
		var at, other, order int64
		if err := rows.Scan(&pane, &at, &head, &other, &order); err != nil {
			t.Fatal(err)
		}
		out += pane + "|" + head + "|" + time.UnixMilli(at).UTC().Format(time.RFC3339Nano) + "|" + time.UnixMilli(other).UTC().Format(time.RFC3339Nano) + "|" + time.UnixMilli(order).UTC().Format(time.RFC3339Nano) + ";"
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRelayPaneReplyLastAt(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "store.sqlite3")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 1, "pane-a", "answer", "order", base.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 1, "pane-a", "answer", "order", base.Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDeliveredText(ctx, "lane-a", 2, "pane-a", "older answer", "decision", base); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.RelayPaneReplyLastAt(ctx, "pane-a")
	if err != nil || !ok || got.UnixMilli() != base.Add(time.Minute).UnixMilli() {
		t.Fatalf("reply last at = %v ok=%t err=%v, want %v", got, ok, err, base.Add(time.Minute))
	}
	if _, err := store.db.Exec("DROP TABLE relay_pane_reply"); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	upgraded, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer upgraded.db.Close()
	got, ok, err = upgraded.RelayPaneReplyLastAt(ctx, "pane-a")
	if err != nil || ok {
		t.Fatalf("reply last at after adding empty table = %v ok=%t err=%v, want none", got, ok, err)
	}
}
