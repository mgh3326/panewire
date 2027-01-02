package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// oldRowsClearSetting writes the clearing's setting file and points the hub at
// it.
func oldRowsClearSetting(t *testing.T, k *oldRowsHK, body string) {
	t.Helper()
	if k.h.oldRows.clearPath == "" {
		k.h.oldRows.clearPath = filepath.Join(t.TempDir(), "old-rows-clear.json")
	}
	if err := os.WriteFile(k.h.oldRows.clearPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

// clear runs the clearing once and returns the stored document.
func (k *oldRowsHK) clear(t *testing.T) oldRowsClearDoc {
	t.Helper()
	if err := k.h.clearOldRows(t.Context()); err != nil {
		t.Fatal(err)
	}
	var doc oldRowsClearDoc
	if err := json.Unmarshal([]byte(k.clearBody), &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func oldRowsText(t *testing.T, s *laneInboxStore, query string, args ...any) string {
	t.Helper()
	var text string
	if err := s.db.QueryRow(s.q(query), args...).Scan(&text); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return text
}

func oldRowsPayload(t *testing.T, s *laneInboxStore, id string) string {
	t.Helper()
	return oldRowsText(t, s, `SELECT payload FROM spawn_operations WHERE request_id=?`, id)
}

func oldRowsBody(t *testing.T, s *laneInboxStore, id string) string {
	t.Helper()
	return oldRowsText(t, s, `SELECT payload FROM spawn_placement_snapshots WHERE request_id=? AND attempt=1`, id)
}

func oldRowsHKBrief(brief string) fleet.Submission {
	return oldRowsBrief(brief, "-p", "hk:doc/briefs/x")
}

func oldRowsSetPayload(t *testing.T, s *laneInboxStore, id string, request fleet.Submission) {
	t.Helper()
	request.RequestID = id
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	oldRowsExec(t, s, `UPDATE spawn_operations SET payload=? WHERE request_id=?`, string(raw), id)
}

// oldRowsColumns is every column of every row of the two tables, each payload
// left out.
func oldRowsColumns(t *testing.T, s *laneInboxStore) string {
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
			for i, column := range columns {
				if column != "payload" {
					fmt.Fprintf(&out, "%s=%v ", column, values[i])
				}
			}
			out.WriteByte('\n')
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
	}
	return out.String()
}

func TestOldRowsClearIsOffUnlessTheSettingSaysSo_t12443(t *testing.T) {
	for name, test := range map[string]struct {
		body   string
		broken bool
	}{
		"no path":     {},
		"no file":     {},
		"zero":        {body: `{"max_rows_per_day":0}`},
		"empty":       {body: `{}`},
		"negative":    {body: `{"max_rows_per_day":-1}`, broken: true},
		"not json":    {body: `max_rows_per_day: 5`, broken: true},
		"unknown key": {body: `{"max_rows_per_day":5,"dry_run":false}`, broken: true},
		"not a count": {body: `{"max_rows_per_day":"5"}`, broken: true},
		"fraction":    {body: `{"max_rows_per_day":1.5}`, broken: true},
		"not a file":  {broken: true},
	} {
		t.Run(name, func(t *testing.T) {
			s := oldRowsSQLite(t)
			oldRowsOp(t, s, "row", "succeeded", oldRowsW45, oldRowsHKBrief("the brief"))
			oldRowsSnapshot(t, s, "row", 1, 1, `{"a":1}`)
			before := oldRowsDump(t, s)
			k := newOldRowsHK(t, s)
			switch {
			case name == "no file":
				k.h.oldRows.clearPath = filepath.Join(t.TempDir(), "absent.json")
			case name == "not a file":
				k.h.oldRows.clearPath = t.TempDir()
			case name != "no path":
				oldRowsClearSetting(t, k, test.body)
			}
			k.h.stepOldRows(t.Context())
			k.h.oldRows.date = ""
			k.h.stepOldRows(t.Context())
			if after := oldRowsDump(t, s); after != before {
				t.Fatalf("a row changed:\n%s\nwas\n%s", after, before)
			}
			if k.clearWrites != 0 {
				t.Fatalf("%d documents written while off", k.clearWrites)
			}
			warnings := 0
			if test.broken {
				warnings = 1
			}
			if n := strings.Count(k.logs.String(), "level=WARN"); n != warnings {
				t.Fatalf("%d warnings, want %d:\n%s", n, warnings, k.logs.String())
			}
		})
	}
}

// A cleared row differs from what it was in the text alone.
func TestOldRowsClearWritesOnlyTheText_t12443(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			// A key this build does not know, its own spacing and order, and
			// text that spells the key again.
			brief := `say \"brief\":\"x\" {é 한}`
			payload := `{"future_key": {"brief":"kept", "n":1.50}, "request_id":"clear-me",  "args":["-p","hk:doc/briefs/x"],"brief": "` + brief + `","owner_note":"\u003c"}`
			oldRowsOp(t, s, "clear-me", "succeeded", oldRowsW45, oldRowsHKBrief("placeholder"))
			oldRowsExec(t, s, `UPDATE spawn_operations SET payload=? WHERE request_id=?`, payload, "clear-me")
			oldRowsSnapshot(t, s, "clear-me", 1, 1, `{"secret":"snapshot body"}`)
			oldRowsOp(t, s, "no-doc", "succeeded", oldRowsW45, oldRowsBrief("the only copy", "-p", "/tmp/brief.md"))
			columns, noDoc := oldRowsColumns(t, s), oldRowsPayload(t, s, "no-doc")

			k := newOldRowsHK(t, s)
			oldRowsClearSetting(t, k, `{"max_rows_per_day":10}`)
			listed := k.write(t)
			doc := k.clear(t)

			if after := oldRowsColumns(t, s); after != columns {
				t.Fatalf("a column changed or a row went:\n%s\nwas\n%s", after, columns)
			}
			want := strings.Replace(payload, `"brief": "`+brief+`"`, `"brief": ""`, 1)
			if got := oldRowsPayload(t, s, "clear-me"); got != want {
				t.Fatalf("payload=%s\nwant    %s", got, want)
			}
			if got := oldRowsBody(t, s, "clear-me"); got != "{}" {
				t.Fatalf("snapshot=%s", got)
			}
			if got := oldRowsPayload(t, s, "no-doc"); got != noDoc {
				t.Fatalf("a brief without an hk document changed: %s", got)
			}
			var request fleet.Submission
			if err := json.Unmarshal([]byte(payload), &request); err != nil {
				t.Fatal(err)
			}
			size := int64(len(request.Brief))
			if doc.Day != "2026-12-15" || doc.MaxRowsPerDay != 10 || doc.V != hubOldRowsClearVersion {
				t.Fatalf("doc=%+v", doc)
			}
			if got := doc.Operations; got.Cleared != 1 || got.Bytes != size || got.Remaining != 0 || got.Stopped != "" || len(got.Skipped) != 0 || got.IDsSHA256 != oldRowsHash("clear-me") {
				t.Fatalf("operations=%+v", got)
			}
			if got := doc.Snapshots; got.Cleared != 1 || got.Bytes != int64(len(`{"secret":"snapshot body"}`)) || got.IDsSHA256 != oldRowsHash("clear-me/1") {
				t.Fatalf("snapshots=%+v", got)
			}
			// Counts and hashes only.
			for _, text := range []string{"clear-me", "job-", "snapshot body", "brief\\", "hk:doc", "only copy"} {
				if strings.Contains(k.clearBody, text) {
					t.Fatalf("the document holds %q: %s", text, k.clearBody)
				}
			}
			if !strings.Contains(k.logs.String(), "hub old rows cleared") || strings.Contains(k.logs.String(), "clear-me") {
				t.Fatalf("log:\n%s", k.logs.String())
			}

			// The next day's list counts neither as a row to clear, and says of
			// the untouched row what it said before.
			k.now = k.now.Add(retentionDay)
			again := k.write(t)
			if again.Operations.Rows != listed.Operations.Rows-1 || again.Operations.BriefHKDoc != 0 || again.Operations.BriefNoHKDoc != 1 || again.Operations.Kept[oldRowNoBrief] != 1 || again.Operations.Bytes != int64(len("the only copy")) || again.Operations.IDsSHA256 != oldRowsHash("no-doc") {
				t.Fatalf("operations=%+v, was %+v", again.Operations, listed.Operations)
			}
			if again.Snapshots.Rows != 0 || again.Snapshots.Bytes != 0 || again.Snapshots.Kept[oldSnapshotCleared] != 1 {
				t.Fatalf("snapshots=%+v", again.Snapshots)
			}
		})
	}
}

// oldRowsKeepCase is one way a row comes to be kept. apply changes the row, or
// the rows around it, that held would otherwise be cleared.
type oldRowsKeepCase struct {
	apply func(t *testing.T, s *laneInboxStore, id string)
	// skip is the reason counted when apply runs between the read and the
	// write.
	skip string
	// between marks a change that keeps a row only when it comes after the
	// read: before it, the row is simply read as it is.
	between bool
	// failed seeds the operation as failed.
	failed bool
}

func oldRowsBriefKeepCases() map[string]oldRowsKeepCase {
	live := func(request fleet.Submission, replacedFrom bool) func(*testing.T, *laneInboxStore, string) {
		return func(t *testing.T, s *laneInboxStore, id string) {
			next := request
			next.Args = slices.Clone(request.Args)
			for i := range next.Args {
				next.Args[i] = strings.ReplaceAll(next.Args[i], "JOB", "job-"+id)
			}
			if request.LadderStep != nil {
				next.LadderStep = &fleet.LadderStepIdentity{Parent: "job-" + id}
			}
			oldRowsOp(t, s, "live-"+id, "accepted", time.Time{}, next)
			if replacedFrom {
				oldRowsExec(t, s, `UPDATE spawn_operations SET replaced_from=? WHERE request_id=?`, "job-"+id, "live-"+id)
			}
		}
	}
	exec := func(query string, args ...any) func(*testing.T, *laneInboxStore, string) {
		return func(t *testing.T, s *laneInboxStore, id string) {
			bound := slices.Clone(args)
			for i, arg := range bound {
				if text, ok := arg.(string); ok {
					bound[i] = strings.ReplaceAll(text, "ID", id)
				}
			}
			oldRowsExec(t, s, query, bound...)
		}
	}
	payload := func(request fleet.Submission) func(*testing.T, *laneInboxStore, string) {
		return func(t *testing.T, s *laneInboxStore, id string) { oldRowsSetPayload(t, s, id, request) }
	}
	return map[string]oldRowsKeepCase{
		"task_fail_notice_owed": {failed: true, skip: "task_fail_notice_owed",
			apply: exec(`UPDATE spawn_operations SET task_fail_notice_ms=0 WHERE request_id=?`, "ID")},
		"notification_owed": {skip: "notification_owed",
			apply: exec(`INSERT INTO spawn_notifications(event_id,request_id,job,owner,result,created_ms,delivered,telemetry_recorded) VALUES(?,?,?,?,?,1,0,0)`, "ev-ID", "ID", "job-ID", "parent", "{}")},
		"snapshot_unrecorded": {skip: "snapshot_unrecorded",
			apply: exec(`INSERT INTO spawn_placement_snapshots(request_id,attempt,payload,recorded) VALUES(?,1,'{"a":1}',0)`, "ID")},
		"supersede_landing_open": {skip: "supersede_landing_open",
			apply: exec(`INSERT INTO supersede_landings(request_id,parent,successor,owner,created_ms,generation,state) VALUES(?,?,?,?,1,1,'pending')`, "ID", "p", "c", "parent")},
		"consult_live": {skip: "consult_live",
			apply: exec(`INSERT INTO consult_requests(id,idem_key,task,requester,question_doc,state,request_id,created_ms,updated_ms,deadline_ms) VALUES(?,?,?,?,?,'queued',?,1,1,1)`, "c-ID", "k-ID", "t", "r", "q", "ID")},
		"pool_action_live": {skip: "pool_action_live",
			apply: exec(`INSERT INTO pool_actions(id,job,node,epoch,phase,data,final_ms) VALUES(?,?,?,1,'guarded',?,0)`, "pa-ID", "job-ID", "node-a", "{}")},
		"task_role_held": {skip: "task_role_held",
			apply: exec(`INSERT INTO spawn_reservations(job,request_id,task_role) VALUES(?,?,?)`, "job-ID", "ID", "task-ID/implementer")},
		"ladder_step_open": {skip: "ladder_step_open",
			apply: exec(`INSERT INTO ladder_deferred_steps(task_id,pr,job,round,request,state,first_ms,last_ms) VALUES(?,?,?,1,'{}',?,1,1)`, "ID", "1", "job-ID", ladderDeferralNotice)},
		"replaced_from":      {skip: oldRowReplacementLive, apply: live(oldRowsBrief("b"), true)},
		"ladder_step_parent": {skip: oldRowReplacementLive, apply: live(fleet.Submission{Brief: "b", LadderStep: &fleet.LadderStepIdentity{}}, false)},
		"parent_job":         {skip: oldRowReplacementLive, apply: live(oldRowsBrief("b", "--parent-job", "JOB"), false)},
		"not_ended": {skip: oldRowNotEnded,
			apply: exec(`UPDATE spawn_operations SET status='accepted' WHERE request_id=?`, "ID")},
		"ended_within_30_days": {skip: oldRowEndedRecently,
			apply: exec(`UPDATE spawn_operations SET terminal_ms=? WHERE request_id=?`, oldRowsTestNow.Add(-29*retentionDay).UnixMilli(), "ID")},
		"no_brief":     {skip: oldRowNoBrief, apply: payload(oldRowsHKBrief(""))},
		"no_hk_doc":    {skip: oldRowsSkipNoHKDoc, apply: payload(oldRowsBrief("the brief", "-p", "/tmp/brief.md"))},
		"changed_text": {skip: oldRowsSkipChanged, between: true, apply: payload(oldRowsHKBrief("another brief"))},
		"changed_status": {skip: oldRowsSkipChanged, between: true,
			apply: exec(`UPDATE spawn_operations SET status='cancelled' WHERE request_id=?`, "ID")},
		"changed_attempt": {skip: oldRowsSkipChanged, between: true,
			apply: exec(`UPDATE spawn_operations SET attempt=attempt+1 WHERE request_id=?`, "ID")},
		"changed_end": {skip: oldRowsSkipChanged, between: true,
			apply: exec(`UPDATE spawn_operations SET terminal_ms=terminal_ms+1 WHERE request_id=?`, "ID")},
		"gone": {skip: oldRowsSkipGone, between: true,
			apply: exec(`DELETE FROM spawn_operations WHERE request_id=?`, "ID")},
	}
}

// Every reason that keeps a brief, standing before the read and arriving
// between the read and the write.
func TestOldRowsClearKeepsBrief_t12443(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		for _, when := range []string{"before the read", "between read and write"} {
			t.Run(backend.name+"/"+when, func(t *testing.T) {
				s := retentionStore(t, backend)
				between := when == "between read and write"
				cases := oldRowsBriefKeepCases()
				oldRowsOp(t, s, "plain", "succeeded", oldRowsW45, oldRowsHKBrief("the brief"))
				var ids []string
				for id, test := range cases {
					if test.between && !between {
						continue
					}
					status := "succeeded"
					if test.failed {
						status = "failed"
					}
					oldRowsOp(t, s, id, status, oldRowsW45, oldRowsHKBrief("the brief"))
					ids = append(ids, id)
				}
				apply := func() {
					for _, id := range ids {
						cases[id].apply(t, s, id)
					}
				}
				kept := map[string]string{}
				read := func() {
					for _, id := range ids {
						if id != "gone" {
							kept[id] = oldRowsPayload(t, s, id)
						}
					}
				}
				k := newOldRowsHK(t, s)
				oldRowsClearSetting(t, k, `{"max_rows_per_day":1000}`)
				if between {
					k.h.oldRows.beforeClearBatch = func(set string, batch int) {
						if set == "operations" && batch == 1 {
							apply()
							read()
						}
					}
				} else {
					apply()
					read()
				}
				got := k.clear(t).Operations
				for id, payload := range kept {
					if after := oldRowsPayload(t, s, id); after != payload {
						t.Errorf("%s: payload=%s, was %s", id, after, payload)
					}
				}
				want := map[string]int{}
				if between {
					for _, id := range ids {
						want[cases[id].skip]++
					}
				}
				if got.Cleared != 1 || got.IDsSHA256 != oldRowsHash("plain") || !maps.Equal(got.Skipped, want) || got.Remaining != 0 {
					t.Fatalf("operations=%+v\nwant skipped %v", got, want)
				}
			})
		}
	}
}

func TestOldRowsClearKeepsSnapshot_t12443(t *testing.T) {
	exec := func(query string, args ...any) func(*testing.T, *laneInboxStore, string) {
		return func(t *testing.T, s *laneInboxStore, id string) {
			oldRowsExec(t, s, query, append(slices.Clone(args), id)...)
		}
	}
	cases := map[string]oldRowsKeepCase{
		"not_recorded": {skip: oldSnapshotNotRecorded, apply: exec(`UPDATE spawn_placement_snapshots SET recorded=0 WHERE request_id=?`)},
		"frozen":       {skip: oldSnapshotNotRecorded, apply: exec(`UPDATE spawn_placement_snapshots SET recorded=2 WHERE request_id=?`)},
		"outbox_row": {skip: oldSnapshotOutbox, apply: func(t *testing.T, s *laneInboxStore, id string) {
			oldRowsExec(t, s, `INSERT INTO placement_record_outbox(request_id,attempt) VALUES(?,1)`, id)
		}},
		"no_operation": {skip: oldSnapshotNoOperation, apply: exec(`DELETE FROM spawn_operations WHERE request_id=?`)},
		"not_ended":    {skip: oldSnapshotNotEnded, apply: exec(`UPDATE spawn_operations SET status='accepted' WHERE request_id=?`)},
		"ended_within_30_days": {skip: oldSnapshotEndedRecently,
			apply: exec(`UPDATE spawn_operations SET terminal_ms=? WHERE request_id=?`, oldRowsTestNow.Add(-29*retentionDay).UnixMilli())},
		"changed_body":   {skip: oldRowsSkipChanged, between: true, apply: exec(`UPDATE spawn_placement_snapshots SET payload='{"b":2}' WHERE request_id=?`)},
		"changed_status": {skip: oldRowsSkipChanged, between: true, apply: exec(`UPDATE spawn_operations SET status='cancelled' WHERE request_id=?`)},
		"gone":           {skip: oldRowsSkipGone, between: true, apply: exec(`DELETE FROM spawn_placement_snapshots WHERE request_id=?`)},
	}
	for _, backend := range laneInboxBackends() {
		for _, when := range []string{"before the read", "between read and write"} {
			t.Run(backend.name+"/"+when, func(t *testing.T) {
				s := retentionStore(t, backend)
				between := when == "between read and write"
				var ids []string
				for id, test := range cases {
					if !test.between || between {
						ids = append(ids, id)
					}
				}
				for _, id := range append([]string{"plain"}, ids...) {
					// No brief: the operations have nothing to clear.
					oldRowsOp(t, s, id, "succeeded", oldRowsW45, oldRowsHKBrief(""))
					oldRowsSnapshot(t, s, id, 1, 1, `{"a":1}`)
				}
				apply := func() {
					for _, id := range ids {
						cases[id].apply(t, s, id)
					}
				}
				kept := map[string]string{}
				read := func() {
					for _, id := range ids {
						if id != "gone" {
							kept[id] = oldRowsBody(t, s, id)
						}
					}
				}
				k := newOldRowsHK(t, s)
				oldRowsClearSetting(t, k, `{"max_rows_per_day":1000}`)
				if between {
					k.h.oldRows.beforeClearBatch = func(set string, batch int) {
						if set == "snapshots" && batch == 1 {
							apply()
							read()
						}
					}
				} else {
					apply()
					read()
				}
				got := k.clear(t).Snapshots
				for id, body := range kept {
					if after := oldRowsBody(t, s, id); after != body {
						t.Errorf("%s: body=%s, was %s", id, after, body)
					}
				}
				want := map[string]int{}
				if between {
					for _, id := range ids {
						want[cases[id].skip]++
					}
				}
				if got.Cleared != 1 || got.IDsSHA256 != oldRowsHash("plain/1") || !maps.Equal(got.Skipped, want) {
					t.Fatalf("snapshots=%+v\nwant skipped %v", got, want)
				}
				if oldRowsBody(t, s, "plain") != "{}" {
					t.Fatal("the plain row was not cleared")
				}
			})
		}
	}
}

// The write itself compares what the batch read, whatever the tests before it
// said.
func TestOldRowsClearWriteComparesWhatWasRead_t12443(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			oldRowsOp(t, s, "row", "succeeded", oldRowsW45, oldRowsHKBrief("the brief"))
			oldRowsSnapshot(t, s, "row", 1, 1, `{"a":1}`)
			k := newOldRowsHK(t, s)
			oldRowsClearSetting(t, k, `{"max_rows_per_day":10}`)
			k.h.oldRows.beforeClearWrite = func(ctx context.Context, tx *sql.Tx, set, _ string) {
				query := `UPDATE spawn_operations SET payload='{"brief":"written meanwhile"}' WHERE request_id=?`
				if set == "snapshots" {
					query = `UPDATE spawn_placement_snapshots SET payload='{"b":2}' WHERE request_id=?`
				}
				if _, err := tx.ExecContext(ctx, s.q(query), "row"); err != nil {
					t.Error(err)
				}
			}
			doc := k.clear(t)
			want := map[string]int{oldRowsSkipChanged: 1}
			if doc.Operations.Cleared != 0 || doc.Snapshots.Cleared != 0 || !maps.Equal(doc.Operations.Skipped, want) || !maps.Equal(doc.Snapshots.Skipped, want) {
				t.Fatalf("doc=%+v", doc)
			}
			if got := oldRowsPayload(t, s, "row"); got != `{"brief":"written meanwhile"}` {
				t.Fatalf("payload=%s", got)
			}
			if got := oldRowsBody(t, s, "row"); got != `{"b":2}` {
				t.Fatalf("body=%s", got)
			}
		})
	}
}

// oldRowsSeedClear stores n rows of each set, row i ending i minutes after row
// 0, under ids that sort the other way round.
func oldRowsSeedClear(t *testing.T, s *laneInboxStore, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range n {
		ids[i] = fmt.Sprintf("row-%04d", n-i)
		oldRowsOp(t, s, ids[i], "succeeded", oldRowsW42.Add(time.Duration(i)*time.Minute), oldRowsHKBrief("the brief"))
		oldRowsSnapshot(t, s, ids[i], 1, 1, `{"a":1}`)
	}
	return ids
}

func oldRowsListIDs(ids []string, suffix string) string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id + suffix
	}
	slices.Sort(out)
	return oldRowsHash(out...)
}

func TestOldRowsClearBoundAndOncePerDay_t12443(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			ids := oldRowsSeedClear(t, s, 230)
			k := newOldRowsHK(t, s)
			oldRowsClearSetting(t, k, `{"max_rows_per_day":150}`)
			var batches []string
			k.h.oldRows.beforeClearBatch = func(set string, batch int) { batches = append(batches, fmt.Sprintf("%s/%d", set, batch)) }

			k.h.stepOldRows(t.Context())
			var doc oldRowsClearDoc
			if err := json.Unmarshal([]byte(k.clearBody), &doc); err != nil {
				t.Fatal(err)
			}
			// Oldest end first, each set bounded on its own, 100 at a time.
			if got := doc.Operations; got.Cleared != 150 || got.Remaining != 80 || got.Stopped != "" || got.IDsSHA256 != oldRowsListIDs(ids[:150], "") {
				t.Fatalf("operations=%+v", got)
			}
			if got := doc.Snapshots; got.Cleared != 150 || got.Remaining != 80 || got.IDsSHA256 != oldRowsListIDs(ids[:150], "/1") {
				t.Fatalf("snapshots=%+v", got)
			}
			if want := []string{"snapshots/1", "snapshots/2", "operations/1", "operations/2"}; !slices.Equal(batches, want) {
				t.Fatalf("batches=%v want %v", batches, want)
			}
			if k.clearWrites != 2 {
				t.Fatalf("%d writes, want the start and the counts", k.clearWrites)
			}

			after := oldRowsDump(t, s)
			unchanged := func(step string) {
				t.Helper()
				if oldRowsDump(t, s) != after || k.clearWrites != 2 {
					t.Fatalf("%s cleared more (%d writes)", step, k.clearWrites)
				}
			}
			k.h.stepOldRows(t.Context())
			unchanged("a second turn")
			// A restarted hub knows the day from the document alone.
			restarted := newOldRowsHK(t, s)
			restarted.clearBody, restarted.h.oldRows.clearPath = k.clearBody, k.h.oldRows.clearPath
			restarted.now = oldRowsTestNow.Add(11 * time.Hour)
			restarted.h.stepOldRows(t.Context())
			unchanged("a restart")
			if restarted.clearWrites != 0 {
				t.Fatalf("the restarted hub wrote %d documents", restarted.clearWrites)
			}

			k.now = oldRowsTestNow.Add(retentionDay)
			if got := k.clear(t); got.Operations.Cleared != 80 || got.Snapshots.Cleared != 80 || got.Operations.Remaining != 0 {
				t.Fatalf("the next day: %+v", got)
			}
		})
	}
}

func TestOldRowsClearStopsWhenTheSettingIsGone_t12443(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		for name, body := range map[string]string{"zero": `{"max_rows_per_day":0}`, "broken": `{`} {
			t.Run(backend.name+"/"+name, func(t *testing.T) {
				s := retentionStore(t, backend)
				oldRowsSeedClear(t, s, 120)
				k := newOldRowsHK(t, s)
				oldRowsClearSetting(t, k, `{"max_rows_per_day":1000}`)
				k.h.oldRows.beforeClearBatch = func(set string, batch int) {
					if batch == 2 {
						oldRowsClearSetting(t, k, body)
					}
				}
				doc := k.clear(t)
				if got := doc.Snapshots; got.Cleared != 100 || got.Remaining != 20 || got.Stopped != oldRowsStopSettingOff {
					t.Fatalf("snapshots=%+v", got)
				}
				if got := doc.Operations; got.Cleared != 0 || got.Remaining != 120 || got.Stopped != oldRowsStopSettingOff {
					t.Fatalf("operations=%+v", got)
				}
				var briefs int
				if err := s.db.QueryRow(`SELECT COUNT(*) FROM spawn_operations WHERE payload LIKE '%the brief%'`).Scan(&briefs); err != nil {
					t.Fatal(err)
				}
				if briefs != 120 {
					t.Fatalf("%d briefs left, want 120", briefs)
				}
			})
		}
		t.Run(backend.name+"/lower bound", func(t *testing.T) {
			s := retentionStore(t, backend)
			oldRowsSeedClear(t, s, 120)
			k := newOldRowsHK(t, s)
			oldRowsClearSetting(t, k, `{"max_rows_per_day":1000}`)
			k.h.oldRows.beforeClearBatch = func(set string, batch int) {
				if set == "snapshots" && batch == 2 {
					oldRowsClearSetting(t, k, `{"max_rows_per_day":110}`)
				}
			}
			doc := k.clear(t)
			if doc.Snapshots.Cleared != 110 || doc.Operations.Cleared != 110 {
				t.Fatalf("doc=%+v", doc)
			}
		})
	}
}

func TestOldRowsClearNothingWithoutItsDocument_t12443(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			oldRowsSeedClear(t, s, 3)
			before := oldRowsDump(t, s)
			k := newOldRowsHK(t, s)
			oldRowsClearSetting(t, k, `{"max_rows_per_day":10}`)
			check := func(step string) {
				t.Helper()
				if oldRowsDump(t, s) != before {
					t.Fatalf("%s: a row changed", step)
				}
			}

			k.clearRead = errors.New("hk is down")
			k.h.stepOldRows(t.Context())
			check("unreadable")
			k.clearRead = nil
			k.h.stepOldRows(t.Context())
			check("the same day, readable again")

			k.now = k.now.Add(retentionDay)
			k.clearW = errors.New("hk refuses writes")
			k.h.stepOldRows(t.Context())
			check("not writable")
			k.clearW = nil

			// A body that names no day is replaced, and nothing is cleared.
			k.now = k.now.Add(retentionDay)
			for _, body := range []string{`not json`, `{"v":1}`, `{"day":"yesterday"}`} {
				k.clearBody = body
				if err := k.h.clearOldRows(t.Context()); err == nil {
					t.Fatalf("%s: no error", body)
				}
				check(body)
				var doc oldRowsClearDoc
				if err := json.Unmarshal([]byte(k.clearBody), &doc); err != nil || doc.Operations.Stopped != oldRowsStopStored || doc.Snapshots.Stopped != oldRowsStopStored {
					t.Fatalf("%s: replaced by %s", body, k.clearBody)
				}
			}
			if err := k.h.clearOldRows(t.Context()); err != nil {
				t.Fatal(err)
			}
			check("the day of the replacement")

			k.now = k.now.Add(retentionDay)
			if got := k.clear(t); got.Operations.Cleared != 3 || got.Snapshots.Cleared != 3 {
				t.Fatalf("a later day: %+v", got)
			}
		})
	}
}

func TestOldRowsEmptiedBrief_t12443(t *testing.T) {
	for _, test := range []struct {
		in, want string
	}{
		{in: `{"brief":"a"}`, want: `{"brief":""}`},
		{in: `{"a":{"brief":"kept"},"brief" : "x\"}" ,"z":[1]}`, want: `{"a":{"brief":"kept"},"brief" : "" ,"z":[1]}`},
		{in: `{"args":["brief"],"brief":""}`, want: `{"args":["brief"],"brief":""}`},
		{in: `{}`},
		{in: `{"brief":1}`},
		{in: `{"brief":null}`},
		{in: `{"Brief":"a"}`},
		{in: `{"brief":"a","BRIEF":"b"}`},
		{in: `{"brief":"a","brief":"b"}`},
		{in: `["brief","a"]`},
		{in: `{"brief":"a"} {}`},
		{in: `{"brief":"a"`},
	} {
		got, ok := emptiedBrief(test.in)
		if got != test.want || ok != (test.want != "") {
			t.Errorf("emptiedBrief(%s)=%q %v, want %q", test.in, got, ok, test.want)
		}
	}
}

// No claim runs while a batch of briefs is between its read of the live
// operations and its commit.
func TestOldRowsClearHoldsClaimsOff_t12443(t *testing.T) {
	for _, backend := range laneInboxBackends() {
		t.Run(backend.name, func(t *testing.T) {
			s := retentionStore(t, backend)
			oldRowsOp(t, s, "row", "succeeded", oldRowsW45, oldRowsHKBrief("the brief"))
			k := newOldRowsHK(t, s)
			oldRowsClearSetting(t, k, `{"max_rows_per_day":10}`)
			called := false
			k.h.oldRows.beforeClearWrite = func(context.Context, *sql.Tx, string, string) {
				called = true
				if s.claimGate.TryRLock() {
					s.claimGate.RUnlock()
					t.Error("a claim could start inside the batch")
				}
			}
			k.clear(t)
			if !called || !s.claimGate.TryLock() {
				t.Fatalf("called=%v, or the batch kept the claim gate", called)
			}
			s.claimGate.Unlock()
		})
	}
}
