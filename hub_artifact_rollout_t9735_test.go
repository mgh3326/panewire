package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
)

// hk 9735: the artifact rollout state survives a hub restart. Each restart test
// closes a hub and opens a second one on the same store.

// t9735Hub is a hub that records the rollout notices it sends.
type t9735Hub struct {
	*HubServer
	mu     sync.Mutex
	sent   []string // event ids of the notices that were accepted
	refuse map[string]bool
	before func(hubJobEventPayload) // runs ahead of each delivery
}

// t9735Open is a hub on the store at path with lanes routed and *clock as its
// time. It has read no stored rollout state yet.
func t9735Open(t *testing.T, path string, clock *time.Time, lanes ...string) *t9735Hub {
	t.Helper()
	t.Setenv(crashReportDSNEnv, "")
	routes := make([]string, len(lanes))
	for i, lane := range lanes {
		routes[i] = fmt.Sprintf(`"%s":{"machine":"machine-b","pane":"w1:p%d"}`, lane, i+1)
	}
	server, err := NewHubServer(HubServerConfig{
		Tokens:          map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"},
		InboxStorePath:  path,
		ReportRelayPath: r20LanesFile(t, `{"lanes":{`+strings.Join(routes, ",")+`}}`),
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:             func() time.Time { return *clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	h := &t9735Hub{HubServer: server, refuse: map[string]bool{}}
	server.artifactNotify = func(event hubJobEventPayload) bool {
		if h.before != nil {
			h.before(event)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.refuse[event.OwnerLane] {
			return false
		}
		h.sent = append(h.sent, event.EventID)
		return true
	}
	return h
}

// t9735Start is t9735Open followed by the read serveHub does before serving.
func t9735Start(t *testing.T, path string, clock *time.Time, lanes ...string) *t9735Hub {
	t.Helper()
	h := t9735Open(t, path, clock, lanes...)
	if err := h.loadArtifactRollouts(t.Context()); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *t9735Hub) observe(reports ...artifactReport) {
	h.HubServer.mu.Lock()
	defer h.HubServer.mu.Unlock()
	h.observeArtifactsLocked(&hubNodeRecord{}, reports)
}

func (h *t9735Hub) pass() {
	h.artifactPassMu.Lock()
	defer h.artifactPassMu.Unlock()
	h.deliverArtifactRollouts()
}

func (h *t9735Hub) told() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(h.sent, ",")
}

func (h *t9735Hub) pending(head string) bool {
	h.HubServer.mu.Lock()
	defer h.HubServer.mu.Unlock()
	return h.artifactRollouts[hubArtifactRolloutKey{"rstack", t9735Head(head)}] != nil
}

func t9735Head(digit string) string { return strings.Repeat(digit, 40) }

// t9735Installed is a node's report of installing head over previous.
func t9735Installed(head, previous string, at time.Time) artifactReport {
	return artifactReport{Artifact: "rstack", State: "installed", InstalledHead: t9735Head(head), Previous: t9735Head(previous), Notice: "rstack is now " + head, At: at}
}

func t9735Event(head, lane string) string {
	return "rstack-rollout-" + strings.Repeat(head, 7) + "-" + lane
}

// t9735Rows is the stored state, one line per row.
func t9735Rows(t *testing.T, db *sql.DB) []string {
	t.Helper()
	var out []string
	for _, query := range []string{
		`SELECT 'rollout ' || substr(head,1,1) || ' ' || observed_ms || ' settled=' || settled || ' ' || parents || ' ' || lanes FROM artifact_rollouts ORDER BY artifact,head`,
		`SELECT 'told ' || lane || ' ' || substr(head,1,1) || ' ' || told_ms FROM artifact_lane_heads ORDER BY artifact,lane`,
	} {
		rows, err := db.QueryContext(t.Context(), query)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			out = append(out, line)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func t9735Exec(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), query); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactSettledRolloutStaysSettledAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design")
	report := t9735Installed("a", "0", clock)
	old.observe(report)
	old.pass()
	if got := old.told(); got != t9735Event("a", "alpha-design") || old.pending("a") {
		t.Fatalf("before the restart: told %q, pending %v", got, old.pending("a"))
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	clock = clock.Add(time.Hour)
	current := t9735Start(t, path, &clock, "alpha-design", "beta-design")
	current.observe(report)
	// A registration write, the other way a lane joins a pending rollout.
	current.enrollArtifactLane("beta-design", clock)
	current.pass()
	current.pass()
	if got := current.told(); got != "" || current.pending("a") {
		t.Fatalf("a settled rollout was reopened: told %q, pending %v", got, current.pending("a"))
	}
}

func TestArtifactOwedLaneAloneToldAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design", "beta-design")
	old.refuse["beta-design"] = true
	old.observe(t9735Installed("a", "0", clock))
	old.pass()
	if got := old.told(); got != t9735Event("a", "alpha-design") || !old.pending("a") {
		t.Fatalf("before the restart: told %q, pending %v", got, old.pending("a"))
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	current := t9735Start(t, path, &clock, "alpha-design", "beta-design")
	// No node report: the maintenance tick's pass is enough.
	current.startArtifactPass(false)
	eventually(t, 5*time.Second, "the owed lane is told", func() bool { return current.told() != "" })
	current.pass()
	if got := current.told(); got != t9735Event("a", "beta-design") || current.pending("a") {
		t.Fatalf("after the restart: told %q, pending %v", got, current.pending("a"))
	}
}

func TestArtifactWindowCountsFromStoredObservationAcrossRestart(t *testing.T) {
	for _, node := range []struct {
		name string
		skew time.Duration
	}{{"node clock ahead", 2 * time.Hour}, {"node clock behind", -2 * time.Hour}} {
		for _, after := range []struct {
			name string
			wait time.Duration
			told bool
		}{{"inside", 23 * time.Hour, true}, {"past", 24*time.Hour + time.Second, false}} {
			t.Run(node.name+" "+after.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "hub.sqlite3")
				clock := time.Now().UTC()
				first := clock
				report := t9735Installed("a", "0", first.Add(node.skew))
				old := t9735Start(t, path, &clock)
				old.observe(report)
				old.pass()
				if !old.pending("a") {
					t.Fatal("a rollout with no lane yet is not pending")
				}
				if err := old.Close(); err != nil {
					t.Fatal(err)
				}

				clock = first.Add(after.wait)
				current := t9735Start(t, path, &clock, "alpha-design")
				current.observe(report)
				current.pass()
				current.pass()
				want := ""
				if after.told {
					want = t9735Event("a", "alpha-design")
				}
				if got := current.told(); got != want {
					t.Fatalf("told %q, want %q", got, want)
				}
			})
		}
	}
}

func TestArtifactOlderHeadNotAnnouncedAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design")
	old.observe(t9735Installed("b", "a", clock))
	old.pass()
	if got := old.told(); got != t9735Event("b", "alpha-design") {
		t.Fatalf("before the restart: told %q", got)
	}
	// Another node gives a second parent of the same head, after its row was
	// stored.
	old.observe(t9735Installed("b", "9", clock))
	old.pass()
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	clock = clock.Add(time.Hour)
	current := t9735Start(t, path, &clock, "alpha-design")
	// Late nodes install older heads, which the hub never saw installed.
	current.observe(t9735Installed("a", "0", clock), t9735Installed("9", "0", clock))
	current.pass()
	current.pass()
	// Settled, not merely held: the stored parents of b order both behind it.
	if got := current.told(); got != "" || current.pending("a") || current.pending("9") {
		t.Fatalf("older heads: told %q, pending a=%v 9=%v", got, current.pending("a"), current.pending("9"))
	}
	current.observe(t9735Installed("c", "b", clock))
	current.pass()
	if got := current.told(); got != t9735Event("c", "alpha-design") {
		t.Fatalf("newer head: told %q", got)
	}
}

func TestArtifactLastToldHeadExpires(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "hub.sqlite3")
			clock := time.Now().UTC()
			first := clock
			h := t9735Start(t, path, &clock, "alpha-design")
			h.observe(t9735Installed("a", "0", clock))
			h.pass()

			// Unrelated to a: nothing orders it, so it waits for the last head.
			clock = first.Add(47 * time.Hour)
			h.observe(t9735Installed("c", "d", clock))
			h.pass()
			if got := h.told(); got != t9735Event("a", "alpha-design") || !h.pending("c") {
				t.Fatalf("at 47h: told %q, c pending %v", got, h.pending("c"))
			}
			if rows := t9735Rows(t, h.inbox.store.db); !slices.ContainsFunc(rows, func(row string) bool { return strings.HasPrefix(row, "told alpha-design a ") }) {
				t.Fatalf("at 47h: %q", rows)
			}

			clock = first.Add(48*time.Hour + time.Second)
			want := t9735Event("a", "alpha-design") + "," + t9735Event("c", "alpha-design")
			if restart {
				if err := h.Close(); err != nil {
					t.Fatal(err)
				}
				h = t9735Start(t, path, &clock, "alpha-design")
				want = t9735Event("c", "alpha-design")
			}
			// Refused, so the pass leaves the pruned state for us to read.
			h.refuse["alpha-design"] = true
			h.pass()
			for _, row := range t9735Rows(t, h.inbox.store.db) {
				if strings.HasPrefix(row, "told ") || strings.HasPrefix(row, "rollout a ") {
					t.Fatalf("row kept past 48h: %q", row)
				}
			}
			h.refuse["alpha-design"] = false
			h.pass()
			if got := h.told(); got != want {
				t.Fatalf("told %q, want %q", got, want)
			}
		})
	}
}

func TestArtifactRolloutRowIsStoredBeforeTheFirstLaneIsTold(t *testing.T) {
	clock := time.Now().UTC()
	h := t9735Start(t, filepath.Join(t.TempDir(), "hub.sqlite3"), &clock, "alpha-design", "beta-design")
	db := h.inbox.store.db
	var seen [][]string
	h.before = func(hubJobEventPayload) { seen = append(seen, t9735Rows(t, db)) }
	t9735Exec(t, db, `CREATE TRIGGER fail_rollout BEFORE INSERT ON artifact_rollouts BEGIN SELECT RAISE(ABORT, 'fixture'); END`)
	h.observe(t9735Installed("a", "0", clock))
	h.pass()
	if got := h.told(); got != "" || len(seen) != 0 {
		t.Fatalf("told %q (%d attempts) with the row unwritten", got, len(seen))
	}
	t9735Exec(t, db, `DROP TRIGGER fail_rollout`)
	h.pass()
	if got, want := h.told(), t9735Event("a", "alpha-design")+","+t9735Event("a", "beta-design"); got != want {
		t.Fatalf("the next pass told %q, want %q", got, want)
	}
	// At the first delivery the row already held both lanes as owed; at the
	// second, alpha's result and last head were stored.
	owed := `{"delivered":{"alpha-design":false,"beta-design":false}}`
	if len(seen) != 2 || len(seen[0]) != 1 || !strings.HasSuffix(seen[0][0], " "+owed) {
		t.Fatalf("stored before the first delivery: %q", seen)
	}
	if len(seen[1]) != 2 || !strings.Contains(seen[1][0], `"alpha-design":true,"beta-design":false`) || !strings.HasPrefix(seen[1][1], "told alpha-design a ") {
		t.Fatalf("stored before the second delivery: %q", seen[1])
	}
}

func TestArtifactLaneResultAndLastHeadShareOneTransaction(t *testing.T) {
	clock := time.Now().UTC()
	h := t9735Start(t, filepath.Join(t.TempDir(), "hub.sqlite3"), &clock, "alpha-design")
	db := h.inbox.store.db
	t9735Exec(t, db, `CREATE TRIGGER fail_told BEFORE INSERT ON artifact_lane_heads BEGIN SELECT RAISE(ABORT, 'fixture'); END`)
	h.observe(t9735Installed("a", "0", clock))
	h.pass()
	rows := t9735Rows(t, db)
	if h.told() != t9735Event("a", "alpha-design") || len(rows) != 1 || !strings.Contains(rows[0], `settled=0`) || !strings.Contains(rows[0], `"alpha-design":false`) {
		t.Fatalf("the lane's result was stored without its last head: told %q, rows %q", h.told(), rows)
	}
	t9735Exec(t, db, `DROP TRIGGER fail_told`)
	// The retry runs from the pass startArtifactPass chooses.
	h.startArtifactPass(false)
	eventually(t, 5*time.Second, "both rows are stored", func() bool {
		rows := t9735Rows(t, db)
		return len(rows) == 2 && strings.Contains(rows[0], `"alpha-design":true`) && strings.HasPrefix(rows[1], "told alpha-design a ")
	})
	if got := h.told(); got != t9735Event("a", "alpha-design") {
		t.Fatalf("told %q, want one notice", got)
	}
}

// The write that settles a rollout fails with no rollout left to deliver. A
// later pass still makes it.
func TestArtifactSettlementIsStoredByALaterPass(t *testing.T) {
	clock := time.Now().UTC()
	h := t9735Start(t, filepath.Join(t.TempDir(), "hub.sqlite3"), &clock, "alpha-design")
	db := h.inbox.store.db
	t9735Exec(t, db, `CREATE TRIGGER fail_settle BEFORE INSERT ON artifact_rollouts WHEN NEW.settled=1 BEGIN SELECT RAISE(ABORT, 'fixture'); END`)
	h.observe(t9735Installed("a", "0", clock))
	h.pass()
	if rows := t9735Rows(t, db); h.pending("a") || len(rows) != 2 || !strings.Contains(rows[0], `settled=0`) {
		t.Fatalf("pending %v, rows %q; want a settled rollout whose row is unwritten", h.pending("a"), rows)
	}
	t9735Exec(t, db, `DROP TRIGGER fail_settle`)
	h.startArtifactPass(false)
	eventually(t, 5*time.Second, "the settlement is stored", func() bool {
		return strings.Contains(t9735Rows(t, db)[0], `settled=1`)
	})
}

// t9735Filed is the heads of the notices in a lane's inbox, oldest first.
func t9735Filed(t *testing.T, h *t9735Hub, lane string) string {
	t.Helper()
	rows, err := h.inbox.store.db.QueryContext(t.Context(), `SELECT event_key FROM lane_inbox WHERE lane=? ORDER BY id`, lane)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var heads string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		for _, head := range []string{"a", "b"} {
			if strings.Contains(key, t9735Event(head, lane)) {
				heads += head
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return heads
}

// A hub can stop between any two steps of a rollout. Wherever it stopped, the
// next one sends no lane an older head after a newer one, and does not open a
// rollout whose recipients were all told. b follows a; a late node reports a.
func TestArtifactRestartAtEachStopPoint(t *testing.T) {
	for _, point := range []struct {
		name         string
		fail         string // the write that never commits before the stop
		unfiled      bool   // the notice does not reach the inbox either
		alpha, gamma string // the heads in each inbox afterwards, in filing order
	}{
		{name: "before the row is stored", fail: `BEFORE INSERT ON artifact_rollouts`, alpha: "ab", gamma: "ab"},
		{name: "before the notice is filed", unfiled: true, alpha: "ab", gamma: "ab"},
		{name: "before the result is stored", fail: `BEFORE INSERT ON artifact_lane_heads`, alpha: "b", gamma: "a"},
		{name: "before the settlement is stored", fail: `BEFORE INSERT ON artifact_rollouts WHEN NEW.settled=1`, alpha: "b", gamma: "a"},
		{name: "after everything is stored", alpha: "b", gamma: "a"},
	} {
		t.Run(point.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "hub.sqlite3")
			clock := time.Now().UTC()
			old := t9735Start(t, path, &clock, "alpha-design")
			old.artifactNotify = nil // the real relay
			if point.unfiled {
				old.artifactNotify = func(hubJobEventPayload) bool { return false }
			}
			if point.fail != "" {
				t9735Exec(t, old.inbox.store.db, `CREATE TRIGGER stop `+point.fail+` BEGIN SELECT RAISE(ABORT, 'fixture'); END`)
			}
			old.observe(t9735Installed("b", "a", clock))
			old.pass()
			if err := old.Close(); err != nil {
				t.Fatal(err)
			}

			current := t9735Open(t, path, &clock, "alpha-design", "gamma-design")
			current.artifactNotify = nil
			t9735Exec(t, current.inbox.store.db, `DROP TRIGGER IF EXISTS stop`)
			if err := current.loadArtifactRollouts(t.Context()); err != nil {
				t.Fatal(err)
			}
			current.observe(t9735Installed("a", "0", clock.Add(-time.Hour)), t9735Installed("b", "a", clock))
			current.pass()
			current.pass()
			if alpha, gamma := t9735Filed(t, current, "alpha-design"), t9735Filed(t, current, "gamma-design"); alpha != point.alpha || gamma != point.gamma {
				t.Fatalf("inboxes hold alpha=%q gamma=%q, want %q and %q", alpha, gamma, point.alpha, point.gamma)
			}
		})
	}
}

// The older head is already owed when the newer one reaches the lane, and the
// hub stops before it stores that. An earlier head was recorded in the same
// millisecond, so the recovered notice has to win a tie.
func TestArtifactOwedOlderHeadStaysBehindAFiledNewerOne(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design")
	old.artifactNotify = func(event hubJobEventPayload) bool {
		if event.EventID == t9735Event("a", "alpha-design") {
			return false
		}
		return old.relayLaneEventContext(old.closeCtx, event, nil).ID != 0
	}
	old.observe(t9735Installed("9", "0", clock.Add(-2*time.Hour)))
	old.pass()
	old.observe(t9735Installed("a", "9", clock.Add(-time.Hour)))
	old.pass()
	t9735Exec(t, old.inbox.store.db, `CREATE TRIGGER stop BEFORE INSERT ON artifact_lane_heads BEGIN SELECT RAISE(ABORT, 'fixture'); END`)
	old.observe(t9735Installed("b", "a", clock))
	old.pass()
	if got := t9735Filed(t, old, "alpha-design"); got != "b" {
		t.Fatalf("before the stop the inbox holds %q, want b", got)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	current := t9735Open(t, path, &clock, "alpha-design")
	current.artifactNotify = nil
	t9735Exec(t, current.inbox.store.db, `DROP TRIGGER stop`)
	if err := current.loadArtifactRollouts(t.Context()); err != nil {
		t.Fatal(err)
	}
	current.pass()
	current.pass()
	if got := t9735Filed(t, current, "alpha-design"); got != "b" {
		t.Fatalf("inbox holds %q, want the newer head alone", got)
	}
}

// Two notices to one lane filed in the same millisecond, neither result stored:
// the one filed later is the lane's last head, whichever row is read first. The
// pass stores a result before it files a later head, so the rows are written
// here directly.
func TestArtifactRecoveredNoticesAreOrderedByFiling(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design")
	// a descends from b through c. a's row is read first, b's last.
	row := func(head string, parents ...string) artifactRolloutRow {
		return artifactRolloutRow{key: hubArtifactRolloutKey{"rstack", t9735Head(head)}, observedMS: clock.UnixMilli(), installedMS: clock.UnixMilli(), parents: parents, lanes: artifactRolloutLanes{Delivered: map[string]bool{"alpha-design": false}}}
	}
	rows := []artifactRolloutRow{row("a", t9735Head("b"), t9735Head("c")), row("b")}
	if err := old.inbox.store.writeArtifactChanges(t.Context(), artifactChanges{rollouts: rows}); err != nil {
		t.Fatal(err)
	}
	for _, head := range []string{"b", "a"} {
		id := t9735Event(head, "alpha-design")
		event := hubJobEventPayload{EventID: id, JobID: laneEventTransportID("alpha-design", id), OwnerLane: "alpha-design", NotifyType: "order", Text: "rstack is now " + head, Host: "hub", Epoch: 1}
		if old.relayLaneEventContext(old.closeCtx, event, nil).ID == 0 {
			t.Fatal("the notice was not filed")
		}
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	current := t9735Start(t, path, &clock, "alpha-design")
	current.artifactNotify = nil
	current.observe(t9735Installed("c", "b", clock))
	current.pass()
	var filed int
	if err := current.inbox.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM lane_inbox WHERE lane='alpha-design'`).Scan(&filed); err != nil {
		t.Fatal(err)
	}
	if filed != 2 {
		t.Fatalf("the inbox holds %d notices, want 2: c is older than the last head a", filed)
	}
}

// A head is installed again after its rollout was pruned, and the hub stops
// before telling. The inbox still holds the first notice. The lane's last head is
// still set from this rollout, so an older one stays behind it.
func TestArtifactEarlierNoticeIsNotTheNextRolloutsReceipt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design")
	old.artifactNotify = nil
	old.observe(t9735Installed("a", "b", clock))
	old.pass()
	clock = clock.Add(artifactStateRetention + time.Hour)
	old.pass() // prunes both rows
	old.artifactNotify = func(hubJobEventPayload) bool { return false }
	old.observe(t9735Installed("a", "b", clock))
	old.pass()
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	current := t9735Start(t, path, &clock, "alpha-design")
	current.artifactNotify = nil
	current.pass()
	current.observe(t9735Installed("b", "0", clock.Add(-time.Hour)))
	current.pass()
	if got := t9735Filed(t, current, "alpha-design"); got != "a" {
		t.Fatalf("inbox holds %q, want the newer head alone", got)
	}
}

// A lane registers while the stored rows cannot be read, and they are read only
// after the window has closed.
func TestArtifactLaneRegisteredDuringAFailedLoadIsStillOwed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design")
	old.refuse["alpha-design"] = true
	old.observe(t9735Installed("a", "0", clock))
	old.pass()
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	clock = clock.Add(time.Hour)
	current := t9735Open(t, path, &clock, "alpha-design", "beta-design")
	db := current.inbox.store.db
	var lanes string
	if err := db.QueryRowContext(t.Context(), `SELECT lanes FROM artifact_rollouts`).Scan(&lanes); err != nil {
		t.Fatal(err)
	}
	t9735Exec(t, db, `UPDATE artifact_rollouts SET lanes='{'`)
	if current.loadArtifactRollouts(t.Context()) == nil {
		t.Fatal("an unreadable row loaded")
	}
	current.enrollArtifactLane("beta-design", clock)
	// c is first seen after the lane registered, so it had no entry to join.
	current.observe(t9735Installed("c", "a", clock))
	current.pass()
	clock = clock.Add(artifactRolloutRetention)
	if _, err := db.ExecContext(t.Context(), `UPDATE artifact_rollouts SET lanes=?`, lanes); err != nil {
		t.Fatal(err)
	}
	current.pass()
	if got, want := current.told(), t9735Event("a", "beta-design")+","+t9735Event("c", "beta-design"); got != want {
		t.Fatalf("told %q, want both heads to the lane that registered in time: %q", got, want)
	}
}

// Another rollout's write can store a registration before the pass has made the
// lane a recipient. Every recipient told does not settle such a row.
func TestArtifactStoredRegistrationKeepsARolloutOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design")
	old.observe(t9735Installed("a", "0", clock))
	old.pass()
	if _, err := old.inbox.store.db.ExecContext(t.Context(), `UPDATE artifact_rollouts SET settled=0, lanes=?`,
		fmt.Sprintf(`{"delivered":{"alpha-design":true},"registered":{"beta-design":%d}}`, clock.UnixMilli())); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(artifactRolloutRetention + time.Hour)
	current := t9735Start(t, path, &clock, "alpha-design", "beta-design")
	current.pass()
	if got := current.told(); got != t9735Event("a", "beta-design") {
		t.Fatalf("told %q, want the lane that had registered", got)
	}
}

// Nothing is left to deliver or to write, and the rows still go.
func TestArtifactIdleHubExpiresStoredRows(t *testing.T) {
	clock := time.Now().UTC()
	h := t9735Start(t, filepath.Join(t.TempDir(), "hub.sqlite3"), &clock, "alpha-design")
	h.observe(t9735Installed("a", "0", clock))
	h.pass()
	db := h.inbox.store.db
	if rows := t9735Rows(t, db); len(rows) != 2 || h.pending("a") {
		t.Fatalf("rows %q, pending %v; want a settled rollout and its last head", rows, h.pending("a"))
	}
	clock = clock.Add(artifactStateRetention + time.Minute)
	h.startArtifactPass(false)
	eventually(t, 5*time.Second, "both rows are deleted", func() bool { return len(t9735Rows(t, db)) == 0 })
}

// The window is judged the same with and without a restart, to the fraction of
// a millisecond.
func TestArtifactWindowIsTheSameAfterARestartWithinAMillisecond(t *testing.T) {
	var inTime []bool
	for _, restart := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "hub.sqlite3")
		clock := time.Now().UTC().Truncate(time.Millisecond).Add(900 * time.Microsecond)
		h := t9735Start(t, path, &clock, "alpha-design")
		h.refuse["alpha-design"] = true
		h.observe(t9735Installed("a", "0", clock))
		h.pass()
		if restart {
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			h = t9735Start(t, path, &clock, "alpha-design")
		}
		h.enrollArtifactLane("beta-design", clock.Truncate(time.Millisecond).Add(artifactRolloutRetention+500*time.Microsecond))
		h.HubServer.mu.Lock()
		_, registered := h.artifactRollouts[hubArtifactRolloutKey{"rstack", t9735Head("a")}].registered["beta-design"]
		h.HubServer.mu.Unlock()
		inTime = append(inTime, registered)
	}
	if inTime[0] != inTime[1] {
		t.Fatalf("registered without a restart %v, after one %v", inTime[0], inTime[1])
	}
}

func TestArtifactFailedLoadWritesNothingAndLoadsLater(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	old := t9735Start(t, path, &clock, "alpha-design", "beta-design")
	old.refuse["beta-design"] = true
	old.observe(t9735Installed("a", "0", clock))
	old.pass()
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	clock = clock.Add(time.Hour)
	current := t9735Open(t, path, &clock, "alpha-design", "beta-design")
	db := current.inbox.store.db
	var lanes string
	if err := db.QueryRowContext(t.Context(), `SELECT lanes FROM artifact_rollouts`).Scan(&lanes); err != nil {
		t.Fatal(err)
	}
	// An unreadable row: the read fails while a write would succeed.
	t9735Exec(t, db, `UPDATE artifact_rollouts SET lanes='{'`)
	stored := t9735Rows(t, db)
	if current.loadArtifactRollouts(t.Context()) == nil {
		t.Fatal("an unreadable row loaded")
	}
	current.observe(t9735Installed("a", "9", clock), t9735Installed("c", "a", clock))
	current.pass()
	current.pass()
	if got := current.told(); got != "" {
		t.Fatalf("told %q with the stored state unread", got)
	}
	if got := t9735Rows(t, db); !slices.Equal(got, stored) {
		t.Fatalf("stored rows were written over:\n got %q\nwant %q", got, stored)
	}

	if _, err := db.ExecContext(t.Context(), `UPDATE artifact_rollouts SET lanes=?`, lanes); err != nil {
		t.Fatal(err)
	}
	// The pass is chosen for a failed load even when nothing else asks for it.
	current.HubServer.mu.Lock()
	clear(current.artifactRollouts)
	clear(current.artifactChanged)
	current.HubServer.mu.Unlock()
	current.startArtifactPass(false)
	eventually(t, 5*time.Second, "the stored state is read", func() bool {
		current.HubServer.mu.Lock()
		defer current.HubServer.mu.Unlock()
		return current.artifactLoaded
	})
	current.pass()
	if got := current.told(); got != t9735Event("a", "beta-design") {
		t.Fatalf("after the load: told %q, want only the owed lane", got)
	}
}

func TestArtifactLoadKeepsWhatWasSeenBeforeIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	clock := time.Now().UTC()
	first := clock
	old := t9735Start(t, path, &clock)
	old.observe(t9735Installed("a", "0", first))
	old.pass()
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	clock = first.Add(23 * time.Hour)
	current := t9735Open(t, path, &clock)
	// The node reports a again with a parent the stored row lacks, and two
	// lanes register: one inside the stored window, one past it.
	report := t9735Installed("a", "9", first)
	current.observe(report)
	current.enrollArtifactLane("alpha-design", clock)
	clock = first.Add(25 * time.Hour)
	current.enrollArtifactLane("beta-design", clock)
	current.pass()
	if got := current.told(); got != t9735Event("a", "alpha-design") {
		t.Fatalf("told %q, want the lane that registered in time", got)
	}
	rows := t9735Rows(t, current.inbox.store.db)
	want := fmt.Sprintf(`rollout a %d settled=1 ["%s","%s"] `, first.UnixMilli(), t9735Head("0"), t9735Head("9"))
	if len(rows) != 2 || !strings.HasPrefix(rows[0], want) || strings.Contains(rows[0], "beta-design") {
		t.Fatalf("stored row %q, want prefix %q and no beta-design", rows, want)
	}
}

// serveHub reads the state before it answers a node, and serves even when it
// cannot read it.
func TestArtifactRolloutStateLoadedByServeHub(t *testing.T) {
	for _, readable := range []bool{true, false} {
		t.Run(fmt.Sprintf("readable=%v", readable), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "hub.sqlite3")
			clock := time.Now().UTC()
			old := t9735Start(t, path, &clock, "alpha-design")
			old.observe(t9735Installed("a", "0", clock))
			old.pass()
			if !readable {
				t9735Exec(t, old.inbox.store.db, `UPDATE artifact_rollouts SET parents='{'`)
			}
			if err := old.Close(); err != nil {
				t.Fatal(err)
			}

			current := t9735Open(t, path, &clock, "alpha-design")
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithCancel(t.Context())
			exit := make(chan int, 1)
			go func() { exit <- serveHub(ctx, current.HubServer, []net.Listener{listener}, time.Second) }()
			t.Cleanup(func() { stop(); <-exit })
			response, err := http.Get("http://" + listener.Addr().String() + "/healthz")
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			current.HubServer.mu.Lock()
			defer current.HubServer.mu.Unlock()
			if response.StatusCode != http.StatusOK || current.artifactLoaded != readable || len(current.artifactRolloutSeen) != map[bool]int{true: 1}[readable] {
				t.Fatalf("status %d, loaded %v, seen %d", response.StatusCode, current.artifactLoaded, len(current.artifactRolloutSeen))
			}
		})
	}
}

// A store that does not answer stalls the artifact pass and nothing else: no
// store call is made under h.mu or on a node's heartbeat reader.
func TestArtifactHeartbeatCompletesWhileStoreIsBlocked(t *testing.T) {
	for _, blockedIn := range []string{"load", "write"} {
		t.Run(blockedIn, func(t *testing.T) {
			clock := time.Now().UTC()
			h := t9735Open(t, filepath.Join(t.TempDir(), "hub.sqlite3"), &clock, "alpha-design")
			if blockedIn == "write" {
				if err := h.loadArtifactRollouts(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			server := httptest.NewServer(h.Handler())
			t.Cleanup(server.Close)
			node := t14Node(t, h.HubServer, server, false)
			if err := wsjson.Write(t.Context(), node, map[string]any{"type": "hello", "machine_id": "machine-a", "version": "test", "accepting": false, "capabilities": []string{artifactInstallCapability}}); err != nil {
				t.Fatal(err)
			}
			eventually(t, 5*time.Second, "the node is registered", func() bool {
				h.HubServer.mu.Lock()
				defer h.HubServer.mu.Unlock()
				record := h.nodes["machine-a"]
				return record != nil && record.capabilities[artifactInstallCapability]
			})
			// SQLite has one connection: holding it stalls every store call.
			db := h.inbox.store.db
			held, err := db.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			released := false
			release := func() {
				if !released {
					released = true
					_ = held.Close()
				}
			}
			defer release()
			heartbeat := func(head, previous string) {
				if err := wsjson.Write(t.Context(), node, map[string]any{"type": "event", "kind": "heartbeat",
					"payload": hubHeartbeatPayload{Status: "alive", Checks: map[string]HubCheckStatus{}, HostSignals: &HubHostSignals{Artifacts: []artifactReport{t9735Installed(head, previous, clock)}}},
				}); err != nil {
					t.Fatal(err)
				}
				eventually(t, 5*time.Second, "heartbeat "+head+" is handled", func() bool {
					// TryLock: a lock held across the blocked store fails the
					// wait instead of hanging it.
					if !h.HubServer.mu.TryLock() {
						return false
					}
					defer h.HubServer.mu.Unlock()
					reports := h.nodes["machine-a"].artifactReports
					return len(reports) == 1 && reports[0].InstalledHead == t9735Head(head)
				})
			}
			waits := db.Stats().WaitCount
			heartbeat("a", "0")
			eventually(t, 5*time.Second, "the pass waits on the store", func() bool { return db.Stats().WaitCount > waits })
			heartbeat("b", "a")
			h.enrollArtifactLane("alpha-design", clock)
			if h.artifactPassMu.TryLock() {
				h.artifactPassMu.Unlock()
				t.Fatal("the pass is not running")
			}
			if got := h.told(); got != "" {
				t.Fatalf("told %q before the store answered", got)
			}
			release()
			eventually(t, 5*time.Second, "the newest head is told", func() bool {
				h.startArtifactPass(false)
				return strings.Contains(h.told(), t9735Event("b", "alpha-design"))
			})
		})
	}
}

// The store functions answer the same on every backend. Postgres and MySQL run
// in CI, whose database jobs select tests by name: keep LaneInboxStore in it.
func TestLaneInboxStoreArtifactRolloutContract(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			open := backend.fresh(t)
			s := open()
			observed := time.Now().UnixMilli()
			upper := artifactRolloutRow{key: hubArtifactRolloutKey{"Rstack", t9735Head("a")}, observedMS: observed, installedMS: observed - 5, text: "", parents: []string{}, settled: true}
			lower := artifactRolloutRow{key: hubArtifactRolloutKey{"rstack", t9735Head("a")}, observedMS: observed, installedMS: observed + 5, text: "notice 한글", parents: []string{t9735Head("0"), t9735Head("9")},
				lanes: artifactRolloutLanes{Delivered: map[string]bool{"alpha-design": true, "beta-design": false}, Registered: map[string]int64{"beta-design": observed + 7}}}
			told := artifactToldRow{key: hubArtifactLaneKey{"rstack", "alpha-design"}, head: t9735Head("a"), toldMS: observed}
			write := func(changes artifactChanges) {
				t.Helper()
				if err := s.writeArtifactChanges(t.Context(), changes); err != nil {
					t.Fatal(err)
				}
			}
			check := func(rollouts []artifactRolloutRow, heads []artifactToldRow) {
				t.Helper()
				got, gotHeads, err := s.artifactRolloutState(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				slices.SortFunc(got, func(a, b artifactRolloutRow) int { return strings.Compare(a.key.name, b.key.name) })
				if fmt.Sprintf("%+v %+v", got, gotHeads) != fmt.Sprintf("%+v %+v", rollouts, heads) {
					t.Fatalf("stored\n %+v %+v\nwant\n %+v %+v", got, gotHeads, rollouts, heads)
				}
			}
			check(nil, nil)
			// The load finds a filed notice by its key; ids grow in filing order.
			receipt := func(key string) (int64, int64, bool) {
				t.Helper()
				id, at, filed, err := s.artifactNoticeReceipt(key)
				if err != nil {
					t.Fatal(err)
				}
				return id, at.UnixMilli(), filed
			}
			var ids []int64
			for _, key := range []string{"filed-1", "filed-2"} {
				if _, err := s.put(key, "alpha-design", "lane.event", "inbox", quietEvent(key, "notice"), time.UnixMilli(observed), 0, 0); err != nil {
					t.Fatal(err)
				}
				id, at, filed := receipt(key)
				if !filed || at != observed {
					t.Fatalf("receipt of %s: filed=%v at=%d, want at %d", key, filed, at, observed)
				}
				ids = append(ids, id)
			}
			if _, _, filed := receipt("never-filed"); filed || ids[1] <= ids[0] {
				t.Fatalf("an unfiled key: filed=%v; ids %v, want growing", filed, ids)
			}
			// Names that differ only in case are two keys.
			write(artifactChanges{rollouts: []artifactRolloutRow{upper, lower}, told: []artifactToldRow{told}})
			check([]artifactRolloutRow{upper, lower}, []artifactToldRow{told})
			// A second write updates in place, and a reopened store reads it.
			lower.settled, lower.lanes.Delivered["beta-design"] = true, true
			told.head, told.toldMS = t9735Head("b"), observed+9
			write(artifactChanges{rollouts: []artifactRolloutRow{lower}, told: []artifactToldRow{told}})
			s = open()
			check([]artifactRolloutRow{upper, lower}, []artifactToldRow{told})
			write(artifactChanges{gone: []hubArtifactRolloutKey{upper.key}, forgot: []hubArtifactLaneKey{told.key}})
			check([]artifactRolloutRow{lower}, nil)
		})
	}
}

func TestArtifactStoreCopyReadsMissingRolloutTablesAsEmpty(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	older := &storeCopyDB{db: db, dialect: dialectSQLite, sqlite: true}
	for _, name := range []string{"artifact_rollouts", "artifact_lane_heads"} {
		table, ok := storeCopyTableNamed(name)
		if !ok {
			t.Fatalf("%s is not a portable table", name)
		}
		cols, err := storeCopySourceColumns(t.Context(), tx, older, table)
		if err != nil || cols != nil {
			t.Fatalf("%s: columns %v, err %v", name, cols, err)
		}
		got, err := storeCopyScan(t.Context(), tx, older, older, nil, table, nil, false)
		if err != nil || got.count != 0 || got.sum != sha256.Sum256(nil) {
			t.Fatalf("%s: scan %+v, err %v", name, got, err)
		}
	}
}
