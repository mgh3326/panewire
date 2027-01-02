package panewire

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// assignedIdleWakesBaseSQL is the delivery scan as it stood before hk 12566: it
// walks idle_wake_candidates_due. The scan must return the same rows in the same
// order.
const assignedIdleWakesBaseSQL = `SELECT pane_id,state_change_seq,workspace_id,label,agent_status,changed_at,due_at,settled_at,event_id,owner_lane,text,job_id FROM idle_wake_candidates WHERE decision=? AND materialized_at IS NULL ORDER BY settled_at,pane_id,state_change_seq`

// assignedScanFixtureSQL holds every state the scan must tell apart. The
// waiting wakes share settled_at 100 and are not inserted in the scan's order.
const assignedScanFixtureSQL = `INSERT INTO idle_wake_candidates(event_id,pane_id,state_change_seq,workspace_id,label,agent_status,changed_at,due_at,settled_at,decision,owner_lane,text,job_id,materialized_at) VALUES
	('e-late','pane-a',20,'w1','worker','idle',1,2,200,'assigned','lane-1','late','job-1',NULL),
	('e-tie-b','pane-b',1,'w1','worker','done',1,2,100,'assigned','lane-1','tie b','job-2',NULL),
	('e-tie-a10','pane-a',10,'w1','worker','idle',1,2,100,'assigned','lane-2','tie a10','job-3',NULL),
	('e-tie-a9','pane-a',9,'w1','worker','idle',1,2,100,'assigned','lane-2','tie a9','job-3',NULL),
	('e-early','pane-c',5,'w2','worker','idle',1,2,50,'assigned','lane-1','early','',NULL),
	('e-delivered','pane-a',8,'w1','worker','idle',1,2,100,'assigned','lane-1','sent','job-1',150),
	('e-suppressed','pane-d',1,'w1','worker','idle',1,2,100,'suppressed','','','',NULL),
	('e-cancelled','pane-e',1,'w1','worker','idle',1,2,NULL,'cancelled','','','',NULL),
	('e-cancelled-settled','pane-e',2,'w1','worker','idle',1,2,100,'cancelled','','','',NULL),
	('e-undecided','pane-f',1,'w1','worker','idle',1,2,100,'','','','',NULL),
	('e-unsettled','pane-f',2,'w1','worker','idle',1,2,NULL,'','','','',NULL)`

// readsOnlyUndeliveredWakes reports whether a plan is one walk of the partial
// index, in its order.
func readsOnlyUndeliveredWakes(plan []string) bool {
	return len(plan) == 1 && strings.HasSuffix(plan[0], "USING INDEX idle_wake_candidates_undelivered")
}

// assignedScanStoreDump returns the schema and every candidate row.
func assignedScanStoreDump(t *testing.T, store *Store) (schema, candidates []string) {
	t.Helper()
	schema = quotaQueryIDs(t, store, `SELECT type||' '||name||' '||COALESCE(sql,'') FROM sqlite_master ORDER BY type,name`)
	candidates = quotaQueryIDs(t, store, `SELECT json_array(pane_id,state_change_seq,workspace_id,label,agent_status,changed_at,due_at,settled_at,route_requested_at,decision,decision_reason,owner_lane,event_id,text,job_id,materialized_at) FROM idle_wake_candidates ORDER BY event_id`)
	return schema, candidates
}

func TestIdleWakeAssignedScanReadsOnlyUndeliveredWakes(t *testing.T) {
	store := NewMemoryStore(t)
	t.Cleanup(func() { _ = store.Close() })
	if plan := quotaPlanRows(t, store, assignedIdleWakesSQL); !readsOnlyUndeliveredWakes(plan) {
		t.Fatalf("scan does not walk the partial index in order:\n%s", strings.Join(plan, "\n"))
	}
	// The check must tell the old query apart.
	if plan := quotaPlanRows(t, store, assignedIdleWakesBaseSQL, idleWakeDecisionAssigned); readsOnlyUndeliveredWakes(plan) {
		t.Fatalf("the base query passes the plan check:\n%s", strings.Join(plan, "\n"))
	}
	// Without the index the scan fails instead of reading the history.
	if _, err := store.db.Exec(`DROP INDEX idle_wake_candidates_undelivered`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.assignedIdleWakeCandidates(t.Context()); err == nil || !strings.Contains(err.Error(), "no such index") {
		t.Fatalf("scan without the index: err = %v, want no such index", err)
	}
}

func TestIdleWakeAssignedScanMatchesBaseQuery(t *testing.T) {
	store := NewMemoryStore(t)
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.db.Exec(assignedScanFixtureSQL); err != nil {
		t.Fatal(err)
	}
	rows, err := store.db.QueryContext(t.Context(), assignedIdleWakesBaseSQL, idleWakeDecisionAssigned)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var base []idleWakeCandidate
	var ids []string
	for rows.Next() {
		candidate, err := scanIdleWakeCandidate(rows)
		if err != nil {
			t.Fatal(err)
		}
		base = append(base, candidate)
		ids = append(ids, candidate.EventID)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"e-early", "e-tie-a9", "e-tie-a10", "e-tie-b", "e-late"}; !slices.Equal(ids, want) {
		t.Fatalf("base query rows = %v, want %v: the fixture does not reach every state", ids, want)
	}
	got, err := store.assignedIdleWakeCandidates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if gotText, baseText := fmt.Sprintf("%+v", got), fmt.Sprintf("%+v", base); gotText != baseText {
		t.Fatalf("scan rows = %s\nbase rows = %s", gotText, baseText)
	}
}

func TestIdleWakeStoreWithoutUndeliveredIndexGetsIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "panewire.sqlite3")
	open := func() *Store {
		t.Helper()
		store, err := OpenStore(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	store := open()
	wantSchema, _ := assignedScanStoreDump(t, store)
	for _, stmt := range []string{`DROP INDEX idle_wake_candidates_undelivered`, assignedScanFixtureSQL} {
		if _, err := store.db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	oldSchema, wantRows := assignedScanStoreDump(t, store)
	if slices.Equal(oldSchema, wantSchema) || len(wantRows) != 11 {
		t.Fatalf("fixture is not an old store with 11 candidates: %d rows, schema %v", len(wantRows), oldSchema)
	}
	for _, pass := range []string{"first open", "second open"} {
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		store = open()
		schema, rows := assignedScanStoreDump(t, store)
		if !slices.Equal(schema, wantSchema) {
			t.Fatalf("%s: schema = %v, want %v", pass, schema, wantSchema)
		}
		if !slices.Equal(rows, wantRows) {
			t.Fatalf("%s: candidates = %v, want %v", pass, rows, wantRows)
		}
		if plan := quotaPlanRows(t, store, assignedIdleWakesSQL); !readsOnlyUndeliveredWakes(plan) {
			t.Fatalf("%s: scan does not use the index:\n%s", pass, strings.Join(plan, "\n"))
		}
	}
}
