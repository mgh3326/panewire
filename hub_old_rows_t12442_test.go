package panewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 12442: the daily old-rows list (hub_old_rows.go).

var (
	oldRowsTestNow = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldRowsW45     = time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	oldRowsW42     = time.Date(2026, 10, 12, 0, 0, 0, 0, time.UTC)
)

// oldRowsHK is a hub with the parts the list uses and a stand-in hk document.
type oldRowsHK struct {
	h      *HubServer
	s      *laneInboxStore
	now    time.Time
	body   string
	writes int
	logs   bytes.Buffer
	// The clearing's document, its writes, and the errors it should meet.
	clearBody         string
	clearWrites       int
	clearRead, clearW error
}

func newOldRowsHK(t *testing.T, s *laneInboxStore) *oldRowsHK {
	t.Helper()
	k := &oldRowsHK{s: s, now: oldRowsTestNow}
	k.h = &HubServer{inbox: &hubInbox{store: s}, now: func() time.Time { return k.now }, logger: slog.New(slog.NewTextHandler(&k.logs, nil))}
	k.h.oldRows.docRead = func(_ context.Context, key string) (string, bool, error) {
		if key == hubOldRowsClearDocKey {
			return k.clearBody, k.clearBody != "", k.clearRead
		}
		return k.body, k.body != "", nil
	}
	k.h.loopsDocPublish = func(_ context.Context, key, body string) error {
		if key != hubOldRowsDocKey && key != hubOldRowsClearDocKey {
			return fmt.Errorf("unexpected key %q", key)
		}
		if in := s.db.Stats().InUse; in != 0 {
			return fmt.Errorf("%d connections in use at publish", in)
		}
		if key == hubOldRowsClearDocKey {
			if k.clearW != nil {
				return k.clearW
			}
			k.clearBody, k.clearWrites = body, k.clearWrites+1
			return nil
		}
		k.body, k.writes = body, k.writes+1
		return nil
	}
	return k
}

// write runs one pass and returns the stored document.
func (k *oldRowsHK) write(t *testing.T) oldRowsDoc {
	t.Helper()
	if err := k.h.writeOldRows(t.Context()); err != nil {
		t.Fatal(err)
	}
	var doc oldRowsDoc
	if err := json.Unmarshal([]byte(k.body), &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func oldRowsExec(t *testing.T, s *laneInboxStore, query string, args ...any) {
	t.Helper()
	if _, err := s.db.Exec(s.q(query), args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// oldRowsOp inserts an operation of job "job-<id>"; a zero ended is a live row.
func oldRowsOp(t *testing.T, s *laneInboxStore, id, status string, ended time.Time, request fleet.Submission) {
	t.Helper()
	retentionOp(t, s, id, status, ended, 1)
	request.RequestID = id
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	oldRowsExec(t, s, `UPDATE spawn_operations SET payload=? WHERE request_id=?`, string(payload), id)
}

func oldRowsBrief(brief string, args ...string) fleet.Submission {
	return fleet.Submission{Brief: brief, Args: args}
}

func oldRowsSnapshot(t *testing.T, s *laneInboxStore, id string, attempt, recorded int, body string) {
	t.Helper()
	oldRowsExec(t, s, `INSERT INTO spawn_placement_snapshots(request_id,attempt,payload,recorded) VALUES(?,?,?,?)`, id, attempt, body, recorded)
}

func oldRowsHash(ids ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(ids, "\n") + "\n"))
	return hex.EncodeToString(sum[:])
}

// oldRowsSQLite is a store for the cases no dialect changes. It stays off
// laneInboxBackends: CI requires every test that reaches it to run on each
// database.
func oldRowsSQLite(t *testing.T) *laneInboxStore {
	t.Helper()
	s, err := openLaneInboxStoreTimed(t, freshLaneInboxFile(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.close() })
	if err := errors.Join(s.ensureSpawnTasks(), s.ensureConsults()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestOldRowsOperationsKeptPerReason_t12442(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			old := oldRowsW45
			// Listed: one with its reservation and an hk document, one whose
			// predecessor link is only a reviewer's parent.
			oldRowsOp(t, s, "cand-a", "succeeded", old, oldRowsBrief("héllo", "-p", "hk:doc/briefs/x"))
			oldRowsExec(t, s, `INSERT INTO spawn_reservations(job,request_id) VALUES(?,?)`, "job-cand-a", "cand-a")
			oldRowsOp(t, s, "cand-b", "failed", oldRowsW42, oldRowsBrief("hello world", "-p=/tmp/brief.md"))
			oldRowsOp(t, s, "live-reviewer", "bound", time.Time{}, oldRowsBrief("b", "--role=reviewer", "--parent-job", "job-cand-a"))

			brief := oldRowsBrief("text", "-p", "/tmp/brief.md")
			oldRowsOp(t, s, "keep-recent", "succeeded", oldRowsTestNow.Add(-29*retentionDay), brief)
			oldRowsOp(t, s, "keep-empty", "succeeded", old, oldRowsBrief(""))

			oldRowsOp(t, s, "keep-fail", "refused", old, brief)
			oldRowsExec(t, s, `UPDATE spawn_operations SET task_fail_notice_ms=0 WHERE request_id=?`, "keep-fail")

			for _, id := range []string{"keep-notice", "keep-snapshot", "keep-landing", "keep-consult", "keep-pool", "keep-role", "keep-ladder", "keep-replaced", "keep-step", "keep-parent"} {
				oldRowsOp(t, s, id, "succeeded", old, brief)
			}
			oldRowsExec(t, s, `INSERT INTO spawn_notifications(event_id,request_id,job,owner,result,created_ms,delivered,telemetry_recorded) VALUES(?,?,?,?,?,1,0,0)`, "ev-1", "keep-notice", "job-keep-notice", "parent", "{}")
			oldRowsSnapshot(t, s, "keep-snapshot", 1, 0, "{}")
			oldRowsExec(t, s, `INSERT INTO supersede_landings(request_id,parent,successor,owner,created_ms,generation,state) VALUES(?,?,?,?,1,1,'pending')`, "keep-landing", "p", "c", "parent")
			oldRowsExec(t, s, `INSERT INTO consult_requests(id,idem_key,task,requester,question_doc,state,request_id,created_ms,updated_ms,deadline_ms) VALUES(?,?,?,?,?,'queued',?,1,1,1)`, "c-1", "k-1", "t", "r", "q", "keep-consult")
			oldRowsExec(t, s, `INSERT INTO pool_actions(id,job,node,epoch,phase,data,final_ms) VALUES(?,?,?,1,'guarded',?,0)`, "pa-1", "job-keep-pool", "node-a", "{}")
			oldRowsExec(t, s, `INSERT INTO spawn_reservations(job,request_id,task_role) VALUES(?,?,?)`, "job-keep-role", "keep-role", "task-1/implementer")
			for job, state := range map[string]string{"job-keep-ladder": ladderDeferralNotice, "job-cand-b": ladderDeferralEnded} {
				oldRowsExec(t, s, `INSERT INTO ladder_deferred_steps(task_id,pr,job,round,request,state,first_ms,last_ms) VALUES(?,?,?,1,'{}',?,1,1)`, job, "1", job, state)
			}
			// Each of the three ways a live operation names what it replaces.
			oldRowsOp(t, s, "live-from", "accepted", time.Time{}, brief)
			oldRowsExec(t, s, `UPDATE spawn_operations SET replaced_from=? WHERE request_id=?`, "job-keep-replaced", "live-from")
			oldRowsOp(t, s, "live-step", "staged", time.Time{}, fleet.Submission{Brief: "b", LadderStep: &fleet.LadderStepIdentity{Parent: "job-keep-step"}})
			// Its terminal stamp is stale: the status decides.
			oldRowsOp(t, s, "live-parent", "dispatching", old, oldRowsBrief("b", "--parent-job=job-keep-parent"))

			doc := newOldRowsHK(t, s).write(t)
			got := doc.Operations
			if got.Rows != 2 || got.Bytes != int64(len("héllo")+len("hello world")) || got.BriefHKDoc != 1 || got.BriefNoHKDoc != 1 {
				t.Fatalf("rows=%d bytes=%d hk=%d no_hk=%d", got.Rows, got.Bytes, got.BriefHKDoc, got.BriefNoHKDoc)
			}
			if want := map[string]int{"2026-W45": 1, "2026-W42": 1}; !maps.Equal(got.Weeks, want) {
				t.Fatalf("weeks=%v want %v", got.Weeks, want)
			}
			if want := map[string]int{"succeeded": 1, "failed": 1}; !maps.Equal(got.Statuses, want) {
				t.Fatalf("statuses=%v want %v", got.Statuses, want)
			}
			want := map[string]int{
				"not_ended": 4, "ended_within_30_days": 1, "no_brief": 1,
				"task_fail_notice_owed": 1, "notification_owed": 1, "snapshot_unrecorded": 1,
				"supersede_landing_open": 1, "consult_live": 1, "pool_action_live": 1,
				"task_role_held": 1, "ladder_step_open": 1, "replacement_live": 3,
			}
			if !maps.Equal(got.Kept, want) {
				t.Fatalf("kept=%v\nwant %v", got.Kept, want)
			}
			if got.IDsSHA256 != oldRowsHash("cand-a", "cand-b") {
				t.Fatalf("ids_sha256=%s", got.IDsSHA256)
			}
			if !doc.At.Equal(oldRowsTestNow) || !doc.Cutoff.Equal(oldRowsTestNow.Add(-30*retentionDay)) || doc.V != 1 {
				t.Fatalf("v=%d at=%s cutoff=%s", doc.V, doc.At, doc.Cutoff)
			}
		})
	}
}

func TestOldRowsSnapshots_t12442(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			old := oldRowsW45
			brief := oldRowsBrief("text")
			for _, id := range []string{"cand", "unrecorded", "outbox"} {
				oldRowsOp(t, s, id, "succeeded", old, brief)
			}
			oldRowsOp(t, s, "recent", "succeeded", oldRowsTestNow.Add(-29*retentionDay), brief)
			oldRowsOp(t, s, "live", "accepted", time.Time{}, brief)
			oldRowsSnapshot(t, s, "cand", 1, 1, `{"a":1}`)
			oldRowsSnapshot(t, s, "cand", 2, 1, `{"ab":1}`)
			oldRowsSnapshot(t, s, "unrecorded", 1, 0, "{}")
			oldRowsSnapshot(t, s, "outbox", 1, 1, "{}")
			oldRowsExec(t, s, `INSERT INTO placement_record_outbox(request_id,attempt) VALUES(?,1)`, "outbox")
			oldRowsSnapshot(t, s, "recent", 1, 1, "{}")
			oldRowsSnapshot(t, s, "live", 1, 1, "{}")
			oldRowsSnapshot(t, s, "pruned", 1, 1, "{}")

			got := newOldRowsHK(t, s).write(t).Snapshots
			if got.Rows != 2 || got.Bytes != int64(len(`{"a":1}`)+len(`{"ab":1}`)) {
				t.Fatalf("rows=%d bytes=%d", got.Rows, got.Bytes)
			}
			if !maps.Equal(got.Weeks, map[string]int{"2026-W45": 2}) || !maps.Equal(got.Statuses, map[string]int{"succeeded": 2}) {
				t.Fatalf("weeks=%v statuses=%v", got.Weeks, got.Statuses)
			}
			want := map[string]int{"not_recorded": 1, "outbox_row": 1, "no_operation": 1, "operation_not_ended": 1, "operation_ended_within_30_days": 1, "cleared": 0}
			if !maps.Equal(got.Kept, want) {
				t.Fatalf("kept=%v\nwant %v", got.Kept, want)
			}
			if got.IDsSHA256 != oldRowsHash("cand/1", "cand/2") {
				t.Fatalf("ids_sha256=%s", got.IDsSHA256)
			}
		})
	}
}

// oldRowsDump is every column of every row of the two listed tables.
func oldRowsDump(t *testing.T, s *laneInboxStore) string {
	t.Helper()
	var out strings.Builder
	for _, query := range []string{
		`SELECT * FROM spawn_operations ORDER BY request_id`,
		`SELECT * FROM spawn_placement_snapshots ORDER BY request_id,attempt`,
	} {
		rows, err := s.db.Query(query)
		if err != nil {
			t.Fatal(err)
		}
		columns, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			values, into := make([]sql.NullString, len(columns)), make([]any, len(columns))
			for i := range values {
				into[i] = &values[i]
			}
			if err := rows.Scan(into...); err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(&out, "%v\n", values)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
	}
	return out.String()
}

// oldRowsSeedPages stores five listed operations with a snapshot each.
func oldRowsSeedPages(t *testing.T, s *laneInboxStore) {
	t.Helper()
	for i := range 5 {
		id := fmt.Sprintf("row-%d", i)
		oldRowsOp(t, s, id, "succeeded", oldRowsW45, oldRowsBrief("secret brief text"))
		oldRowsSnapshot(t, s, id, 1, 1, `{"secret":"snapshot body"}`)
	}
}

func TestOldRowsPassChangesNoRowAndHoldsNoTransaction_t12442(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			oldRowsSeedPages(t, s)
			before := oldRowsDump(t, s)
			k := newOldRowsHK(t, s)
			k.h.oldRows.pageSize = 2
			pages := 0
			k.h.oldRows.beforePage = func(ctx context.Context, _ string, _ int) {
				pages++
				if in := s.db.Stats().InUse; in != 0 {
					t.Errorf("%d connections in use between pages", in)
				}
				// A write gets through between pages; SQLite has one
				// connection, so a held transaction would time this out.
				if _, err := s.db.ExecContext(ctx, s.q(`INSERT INTO launch_fault_episode_locks(machine) VALUES(?)`), fmt.Sprintf("m-%d", pages)); err != nil {
					t.Errorf("write during the pass: %v", err)
				}
			}
			k.write(t)
			if pages != 6 || k.writes != 1 {
				t.Fatalf("pages=%d writes=%d, want 6 and 1", pages, k.writes)
			}
			if after := oldRowsDump(t, s); after != before {
				t.Fatalf("the pass changed a row:\n%s\nwas\n%s", after, before)
			}
		})
	}
}

func TestOldRowsPages_t12442(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			oldRowsSeedPages(t, s)
			// A replacement named on the last page holds a row of the first.
			oldRowsOp(t, s, "zz-live", "accepted", time.Time{}, oldRowsBrief("b", "--parent-job", "job-row-0"))
			k := newOldRowsHK(t, s)
			k.h.oldRows.pageSize = 2
			doc := k.write(t)
			if doc.Operations.Rows != 4 || doc.Snapshots.Rows != 5 {
				t.Fatalf("operations=%d snapshots=%d, want 4 and 5", doc.Operations.Rows, doc.Snapshots.Rows)
			}
			if doc.Operations.IDsSHA256 != oldRowsHash("row-1", "row-2", "row-3", "row-4") || doc.Snapshots.IDsSHA256 != oldRowsHash("row-0/1", "row-1/1", "row-2/1", "row-3/1", "row-4/1") {
				t.Fatal("a row was counted twice or not at all")
			}
		})
	}
}

func TestOldRowsFailedPageWritesNothingAndWarnsOnce_t12442(t *testing.T) {
	for _, set := range []string{"operations", "snapshots"} {
		t.Run(set, func(t *testing.T) {
			s := oldRowsSQLite(t)
			oldRowsSeedPages(t, s)
			k := newOldRowsHK(t, s)
			k.h.oldRows.pageSize, k.h.oldRows.pageTimeout = 2, 2*time.Second
			calls := 0
			k.h.oldRows.beforePage = func(ctx context.Context, got string, page int) {
				calls++
				if got == set && page == 2 {
					<-ctx.Done() // the page's own time limit
				}
			}
			k.h.stepOldRows(t.Context())
			first := calls
			k.h.stepOldRows(t.Context()) // the same date tries nothing again
			if k.writes != 0 || calls != first {
				t.Fatalf("writes=%d calls=%d then %d", k.writes, first, calls)
			}
			if n := strings.Count(k.logs.String(), "level=WARN"); n != 1 || !strings.Contains(k.logs.String(), set+" page 2") {
				t.Fatalf("want one WARN naming the page, got %d:\n%s", n, k.logs.String())
			}
			k.h.oldRows.beforePage = nil
			k.now = k.now.Add(retentionDay)
			k.h.stepOldRows(t.Context())
			if k.writes != 1 {
				t.Fatalf("the next date wrote %d documents", k.writes)
			}
		})
	}
}

func TestOldRowsDocumentNamesNothingAndRewrites_t12442(t *testing.T) {
	s := oldRowsSQLite(t)
	oldRowsSeedPages(t, s)
	k := newOldRowsHK(t, s)
	first := k.write(t)
	for _, secret := range []string{"row-", "job-", "secret", "snapshot body"} {
		if strings.Contains(k.body, secret) {
			t.Fatalf("the document holds %q: %s", secret, k.body)
		}
	}
	day := func(n int) oldRowsDoc {
		k.now = oldRowsTestNow.Add(time.Duration(n) * retentionDay)
		return k.write(t)
	}
	if day(6); k.writes != 1 {
		t.Fatalf("an unchanged list was rewritten within seven days: %d writes", k.writes)
	}
	if got := day(7); k.writes != 2 || got.Operations.IDsSHA256 != first.Operations.IDsSHA256 {
		t.Fatalf("writes=%d after seven days", k.writes)
	}
	oldRowsOp(t, s, "row-new", "succeeded", oldRowsW45, oldRowsBrief("secret brief text"))
	if day(7); k.writes != 2 {
		t.Fatalf("a second document on one day: %d writes", k.writes)
	}
	if got := day(8); k.writes != 3 || got.Operations.Rows != 6 || got.Operations.IDsSHA256 == first.Operations.IDsSHA256 {
		t.Fatalf("writes=%d rows=%d after a candidate was added", k.writes, got.Operations.Rows)
	}
}

func TestOldRowsHKReadFailureWritesNothing_t12442(t *testing.T) {
	s := oldRowsSQLite(t)
	k := newOldRowsHK(t, s)
	k.h.oldRows.docRead = func(context.Context, string) (string, bool, error) { return "", false, errors.New("hk is down") }
	k.h.stepOldRows(t.Context())
	if k.writes != 0 || strings.Count(k.logs.String(), "level=WARN") != 1 {
		t.Fatalf("writes=%d logs:\n%s", k.writes, k.logs.String())
	}
}

func TestOldRowsLoopIsOffWithoutAnInterval_t12442(t *testing.T) {
	now := oldRowsTestNow
	h := loopLedgerTestHub(t, &now, nil)
	if h.loopInterval(loopOldRows) != 0 {
		t.Fatal("a hub built without OldRowsInterval runs the list")
	}
	h.runOldRows(t.Context()) // returns at once
	h.oldRows.every = hubOldRowsCheckEvery
	if h.loopInterval(loopOldRows) != time.Hour || loopKindOf(loopOldRows) != loopKindOf(loopPaneSweep) {
		t.Fatalf("interval=%s kind=%v", h.loopInterval(loopOldRows), loopKindOf(loopOldRows))
	}
}
