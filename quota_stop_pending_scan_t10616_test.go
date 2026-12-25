package panewire

import (
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
)

// pendingQuotaBaseListSQL is the ordered list query as it stood at the base
// commit (cbc2f7c4): it starts from the candidates. The list query must return
// the same rows in the same order (hk 10616).
const pendingQuotaBaseListSQL = `SELECT c.event_id FROM idle_wake_candidates c
JOIN idle_wake_panes p ON p.pane_id=c.pane_id AND p.episode_seq=c.state_change_seq AND p.agent_status IN ('idle','done')
WHERE c.settled_at IS NOT NULL
AND (c.decision='suppressed' OR (c.decision='assigned' AND c.materialized_at IS NOT NULL))
AND NOT EXISTS (SELECT 1 FROM quota_stop_decisions d WHERE d.event_id=c.event_id)
ORDER BY c.settled_at,c.pane_id,c.state_change_seq`

// newQuotaScanStore opens a temporary store with the quota tables, which the
// quota manager creates when it starts.
func newQuotaScanStore(t *testing.T) *Store {
	t.Helper()
	store := NewMemoryStore(t)
	t.Cleanup(func() { _ = store.Close() })
	if _, err := newQuotaStopManager(store, t.TempDir(), false, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	return store
}

// quotaPlanRows returns the EXPLAIN QUERY PLAN details in loop order: the
// first row is the outer table.
func quotaPlanRows(t *testing.T, store *Store, query string, args ...any) []string {
	t.Helper()
	rows, err := store.db.QueryContext(t.Context(), `EXPLAIN QUERY PLAN `+query, args...)
	if err != nil {
		t.Fatalf("explain query plan: %v", err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return plan
}

// quotaQueryIDs runs a query that selects event_id and returns the ids in the
// order the database gives them.
func quotaQueryIDs(t *testing.T, store *Store, query string) []string {
	t.Helper()
	rows, err := store.db.QueryContext(t.Context(), query)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

// The ordered scan starts from idle_wake_panes, the few panes that can be
// idle or done, and finds each pane's candidates by their primary key. Scanning
// idle_wake_candidates_due instead reads every candidate ever kept.
func TestPendingQuotaListStartsFromPanes(t *testing.T) {
	store := newQuotaScanStore(t)
	plan := quotaPlanRows(t, store, pendingQuotaWakeIDsSQL)
	if len(plan) < 2 || plan[0] != "SCAN p" {
		t.Fatalf("list plan does not scan the panes first:\n%s", strings.Join(plan, "\n"))
	}
	if !strings.Contains(plan[1], "sqlite_autoindex_idle_wake_candidates_") || !strings.Contains(plan[1], "(pane_id=? AND state_change_seq=?)") {
		t.Fatalf("list plan does not find candidates by (pane_id, state_change_seq):\n%s", strings.Join(plan, "\n"))
	}
	if joined := strings.Join(plan, "\n"); strings.Contains(joined, "idle_wake_candidates_due") {
		t.Fatalf("list plan uses idle_wake_candidates_due:\n%s", joined)
	}
}

// The lookup of one wake by event_id keeps its plan by the unique event_id.
func TestPendingQuotaOneWakeLookupUsesEventID(t *testing.T) {
	store := newQuotaScanStore(t)
	plan := quotaPlanRows(t, store, pendingQuotaWakeOneSQL, "e-1")
	if len(plan) == 0 || !strings.Contains(plan[0], "sqlite_autoindex_idle_wake_candidates_") || !strings.Contains(plan[0], "(event_id=?)") {
		t.Fatalf("one-wake plan does not search candidates by event_id:\n%s", strings.Join(plan, "\n"))
	}
}

// The list query returns the rows and order of the base query on one store
// that holds every state the scan must tell apart.
func TestPendingQuotaListMatchesBaseQuery(t *testing.T) {
	store := newQuotaScanStore(t)
	for _, stmt := range []string{
		`INSERT INTO idle_wake_panes(pane_id,agent_status,state_change_seq,episode_seq,upstream_state_local_seq,changed_at) VALUES
			('pane-idle','idle',7,7,7,0),
			('pane-done','done',5,5,5,0),
			('pane-working','working',3,3,3,0),
			('pane-moved','idle',10,10,10,0),
			('pane-unmatched','idle',4,4,4,0),
			('pane-other','idle',6,6,6,0),
			('pane-decided','idle',2,2,2,0),
			('pane-unsettled','done',1,1,1,0),
			('pane-unconfirmed','idle',12,12,11,0),
			('pane-tie-a','idle',2,2,2,0),
			('pane-tie-b','done',8,8,8,0)`,
		`INSERT INTO quota_stop_decisions(event_id,job,pane,label) VALUES ('e-decided','job-1','pane-decided','worker')`,
		`INSERT INTO idle_wake_candidates(event_id,pane_id,state_change_seq,agent_status,changed_at,due_at,settled_at,decision,materialized_at) VALUES
			('e-idle-suppressed','pane-idle',7,'idle',0,0,100,'suppressed',NULL),
			('e-done-assigned','pane-done',5,'done',0,0,101,'assigned',90),
			('e-unmaterialized','pane-unmatched',4,'idle',0,0,102,'assigned',NULL),
			('e-other-decision','pane-other',6,'idle',0,0,103,'pending',NULL),
			('e-decided','pane-decided',2,'idle',0,0,104,'suppressed',NULL),
			('e-unsettled','pane-unsettled',1,'done',0,0,NULL,'suppressed',NULL),
			('e-working','pane-working',3,'working',0,0,105,'suppressed',NULL),
			('e-moved-old','pane-moved',9,'idle',0,0,106,'suppressed',NULL),
			('e-moved-current','pane-moved',10,'idle',0,0,107,'suppressed',NULL),
			('e-unconfirmed','pane-unconfirmed',12,'idle',0,0,108,'suppressed',NULL),
			('e-tie-b','pane-tie-b',8,'done',0,0,110,'suppressed',NULL),
			('e-tie-a','pane-tie-a',2,'idle',0,0,110,'suppressed',NULL)`,
	} {
		if _, err := store.db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	want := []string{"e-idle-suppressed", "e-done-assigned", "e-moved-current", "e-unconfirmed", "e-tie-a", "e-tie-b"}
	base := quotaQueryIDs(t, store, pendingQuotaBaseListSQL)
	if !slices.Equal(base, want) {
		t.Fatalf("base query rows = %v, want %v: the fixture does not reach every state", base, want)
	}
	got, err := store.pendingQuotaWakeIDs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, base) {
		t.Fatalf("list rows = %v, base rows = %v", got, base)
	}
}

// A store with no candidates lists nothing, as the base query does.
func TestPendingQuotaListEmptyStore(t *testing.T) {
	store := newQuotaScanStore(t)
	got, err := store.pendingQuotaWakeIDs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("empty store lists %v", got)
	}
}
