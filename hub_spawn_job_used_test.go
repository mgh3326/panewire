package panewire

// hk 12606: a job id an earlier job holds is refused before placement, by the
// dry run and the submit alike, with the facts of that job and a free name.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// usedJobsFixture is the hk job-record fixture for the used-job tests: records
// by job id, a read that fails on demand, and a count of every write.
type usedJobsFixture struct {
	records map[string]map[string]any
	fail    bool
	writes  atomic.Int32
}

func (j *usedJobsFixture) Claim(context.Context, string, string, string) error {
	j.writes.Add(1)
	return nil
}

func (j *usedJobsFixture) Put(context.Context, string, map[string]any) error {
	j.writes.Add(1)
	return nil
}

func (j *usedJobsFixture) Get(_ context.Context, id string) (map[string]any, error) {
	if j.fail {
		return nil, errors.New("hk unreadable")
	}
	if record, ok := j.records[id]; ok {
		return record, nil
	}
	return nil, fleet.ErrJobNotFound
}

// usedRecord is an hk record of test-job for task, in state, claimed at 10:00
// in +09:00 (01:00 UTC) and created the day before.
func usedRecord(state string, task float64) map[string]any {
	return map[string]any{"state": state, "task_id": task, "host": "machine-a", "claimed_at": "2027-01-01T10:00:00+09:00", "created_at": "2026-12-31T00:00:00Z"}
}

// newUsedJobHub is a hub whose hk job records are records, with planHK serving
// task 42. The planHK counter counts every hk write.
func newUsedJobHub(t *testing.T, records map[string]map[string]any) (*HubServer, *usedJobsFixture, *atomic.Int32) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	hub, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"}, InboxStorePath: filepath.Join(t.TempDir(), "inbox.sqlite3")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hub.Close() })
	hkWrites := planHK(t)
	jobs := &usedJobsFixture{records: records}
	hub.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		app := retryDispatchApp(t, out, errout)
		app.JobStore = jobs
		return app, nil
	}
	return hub, jobs, hkWrites
}

// usedJobRequest is the durable request for test-job under a given task and
// request id.
func usedJobRequest(task, requestID string) fleet.Submission {
	request := durableSpawnRequest()
	request.RequestID = requestID
	request.Args = append([]string(nil), request.Args...)
	for i := 0; i+1 < len(request.Args); i++ {
		if request.Args[i] == "--task" {
			request.Args[i+1] = task
		}
	}
	return request
}

func postUsedJob(t *testing.T, hub *HubServer, path string, request fleet.Submission) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	r.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	w := httptest.NewRecorder()
	hub.Handler().ServeHTTP(w, r)
	return w
}

// usedJobBody reads a refusal body and keeps the keys that describe the used job,
// so the two routes can be compared without their different fix text.
func usedJobBody(t *testing.T, w *httptest.ResponseRecorder, wantStatus int) map[string]string {
	t.Helper()
	if w.Code != wantStatus {
		t.Fatalf("status=%d body=%s, want %d", w.Code, w.Body, wantStatus)
	}
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %s: %v", w.Body, err)
	}
	return body
}

func usedFacts(body map[string]string) map[string]string {
	facts := map[string]string{}
	for _, key := range []string{"error", "job", "used_by_task", "used_state", "used_at", "free_job"} {
		if value, ok := body[key]; ok {
			facts[key] = value
		}
	}
	return facts
}

func TestSpawnPlanRefusesJobUsedByAnEarlierTaskWithFreeName(t *testing.T) {
	hub, jobs, hkWrites := newUsedJobHub(t, map[string]map[string]any{"test-job": usedRecord("completed", 7)})
	body := usedJobBody(t, postUsedJob(t, hub, "/v1/spawns/plan", durableSpawnRequest()), http.StatusConflict)
	want := map[string]string{
		"error": "job_already_claimed", "job": "test-job", "used_by_task": "7", "used_state": "completed",
		"used_at": "2027-01-01T01:00:00Z", "free_job": "test-job-42", "fix": jobUsedFix,
	}
	if !reflect.DeepEqual(body, want) {
		t.Fatalf("plan refusal=%v, want %v", body, want)
	}
	if hkWrites.Load() != 0 || jobs.writes.Load() != 0 {
		t.Fatalf("a refused plan wrote: hk=%d job-records=%d", hkWrites.Load(), jobs.writes.Load())
	}
}

func TestSpawnSubmitRefusesJobUsedByAnEarlierTaskBeforePlacement(t *testing.T) {
	hub, jobs, hkWrites := newUsedJobHub(t, map[string]map[string]any{"test-job": usedRecord("completed", 7)})
	request := durableSpawnRequest()
	body := usedJobBody(t, postUsedJob(t, hub, "/v1/spawns", request), http.StatusConflict)
	want := map[string]string{
		"error": "job_already_claimed", "job": "test-job", "used_by_task": "7", "used_state": "completed",
		"used_at": "2027-01-01T01:00:00Z", "free_job": "test-job-42", "fix": jobUsedFix,
	}
	if !reflect.DeepEqual(body, want) {
		t.Fatalf("submit refusal=%v, want %v", body, want)
	}
	if _, err := hub.inbox.store.spawnTask(t.Context(), request.RequestID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("a refused submit left an operation: %v", err)
	}
	if hkWrites.Load() != 0 || jobs.writes.Load() != 0 {
		t.Fatalf("a refused submit wrote: hk=%d job-records=%d", hkWrites.Load(), jobs.writes.Load())
	}
}

// A record of the request's own task names no free job: the live job may be the
// earlier one, and a new name would start the work twice.
func TestSpawnPlanRefusesJobUsedBySameTaskWithoutFreeName(t *testing.T) {
	hub, _, _ := newUsedJobHub(t, map[string]map[string]any{"test-job": usedRecord("completed", 42)})
	body := usedJobBody(t, postUsedJob(t, hub, "/v1/spawns/plan", durableSpawnRequest()), http.StatusConflict)
	want := map[string]string{"error": "job_already_claimed", "job": "test-job", "used_by_task": "42", "used_state": "completed", "used_at": "2027-01-01T01:00:00Z", "fix": jobUsedFix}
	if !reflect.DeepEqual(body, want) {
		t.Fatalf("same-task refusal=%v, want %v", body, want)
	}
}

// A job id only a reservation holds is refused by the dry run as by the submit,
// with the facts of the operation that holds it.
func TestSpawnPlanAndSubmitRefuseAReservedJobAlike(t *testing.T) {
	hub, _, _ := newUsedJobHub(t, nil)
	holder := durableSpawnRequest()
	if _, _, err := hub.inbox.store.claimSpawn(t.Context(), holder, "test-job", "parent", time.Now()); err != nil {
		t.Fatal(err)
	}
	op, err := hub.inbox.store.spawnTask(t.Context(), holder.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	next := usedJobRequest("43", "d676220b-e763-4af1-aefd-000000000043")
	plan := usedFacts(usedJobBody(t, postUsedJob(t, hub, "/v1/spawns/plan", next), http.StatusConflict))
	submit := usedFacts(usedJobBody(t, postUsedJob(t, hub, "/v1/spawns", next), http.StatusConflict))
	want := map[string]string{
		"error": "job_already_claimed", "job": "test-job", "used_by_task": "42",
		"used_state": spawnPublicStatus(op.Status), "used_at": op.Created.UTC().Format(time.RFC3339), "free_job": "test-job-43",
	}
	if !reflect.DeepEqual(plan, want) || !reflect.DeepEqual(submit, want) {
		t.Fatalf("plan=%v submit=%v, want both %v", plan, submit, want)
	}
	if _, err := hub.inbox.store.spawnTask(t.Context(), next.RequestID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("a refused request left an operation: %v", err)
	}
}

// The same job and role held by a live reservation: the submit refuses through
// the role collision, and names no free job for the same task.
func TestSpawnSubmitReservedJobOfTheSameTaskHasNoFreeName(t *testing.T) {
	hub, _, _ := newUsedJobHub(t, nil)
	if _, _, err := hub.inbox.store.claimSpawn(t.Context(), durableSpawnRequest(), "test-job", "parent", time.Now()); err != nil {
		t.Fatal(err)
	}
	// roleSecondRequest is the same role under job test-job-r2; the job id is
	// restored so the request collides on the job as well as the role.
	second := roleSecondRequest()
	for i, arg := range second.Args {
		if arg == "test-job-r2" {
			second.Args[i] = "test-job"
		}
	}
	body := usedJobBody(t, postUsedJob(t, hub, "/v1/spawns", second), http.StatusConflict)
	if body["error"] != "job_already_claimed" || body["job"] != "test-job" || body["used_by_task"] != "42" || body["used_state"] == "" || body["used_at"] == "" {
		t.Fatalf("reserved job refusal=%v", body)
	}
	if _, ok := body["free_job"]; ok {
		t.Fatalf("same-task refusal offered a free job: %v", body)
	}
}

// A retryable claim still passes the dry run, and a stored request still gets
// its stored answer when it is replayed.
func TestSpawnPlanRetryableClaimStillPasses(t *testing.T) {
	hub, _, _ := newUsedJobHub(t, map[string]map[string]any{"test-job": {"state": "claimed", "task_id": float64(42), "host": "machine-a"}})
	holder := durableSpawnRequest()
	if _, _, err := hub.inbox.store.claimSpawn(t.Context(), holder, "test-job", "parent", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.inbox.store.db.Exec(`UPDATE spawn_operations SET status='retryable' WHERE request_id=?`, holder.RequestID); err != nil {
		t.Fatal(err)
	}
	w := postUsedJob(t, hub, "/v1/spawns/plan", holder)
	if strings.Contains(w.Body.String(), "job_already_claimed") {
		t.Fatalf("a retryable claim was refused by the plan: %d %s", w.Code, w.Body)
	}
}

func TestSpawnSubmitReplayOfStoredRequestStillAnswers(t *testing.T) {
	hub, _, _ := newUsedJobHub(t, nil)
	holder := durableSpawnRequest()
	if _, _, err := hub.inbox.store.claimSpawn(t.Context(), holder, "test-job", "parent", time.Now()); err != nil {
		t.Fatal(err)
	}
	w := postUsedJob(t, hub, "/v1/spawns", holder)
	if w.Code != http.StatusAccepted || !strings.Contains(w.Body.String(), `"job_id":"test-job"`) {
		t.Fatalf("replay status=%d body=%s, want 202 with the stored job", w.Code, w.Body)
	}
}

// freeJobName is tried as <job>-<task>, then -2 and -3, each cut so the whole name
// fits 32 characters; every name offered is a valid agent name.
func TestFreeJobNameTable(t *testing.T) {
	cases := []struct {
		name     string
		job      string
		task     string
		records  map[string]map[string]any
		reserved []string
		fail     bool
		want     string
		ok       bool
	}{
		{name: "short name", job: "test-job", task: "42", want: "test-job-42", ok: true},
		// 32 characters with the task: the base is cut to fit and keeps no dash at its end.
		{name: "name cut to 32", job: "aaaaaaaaaaaaaaaaaaaaa-bcdefghijk", task: "42", want: "aaaaaaaaaaaaaaaaaaaaa-bcdefgh-42", ok: true},
		{name: "cut base ends at a dash", job: "aaaaaaaaaaaaaaaaaaaaa-bcdefghijk", task: "123456789", want: "aaaaaaaaaaaaaaaaaaaaa-123456789", ok: true},
		{name: "first choice taken in hk", job: "test-job", task: "42", records: map[string]map[string]any{"test-job-42": {}}, want: "test-job-42-2", ok: true},
		{name: "first choice taken only in the reservations", job: "test-job", task: "42", reserved: []string{"test-job-42"}, want: "test-job-42-2", ok: true},
		{name: "all three taken", job: "test-job", task: "42", records: map[string]map[string]any{"test-job-42": {}, "test-job-42-3": {}}, reserved: []string{"test-job-42-2"}},
		{name: "a failed read offers nothing", job: "test-job", task: "42", fail: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hub, jobs, _ := newUsedJobHub(t, tc.records)
			jobs.fail = tc.fail
			for _, name := range tc.reserved {
				if _, err := hub.inbox.store.db.Exec(`INSERT INTO spawn_reservations(job,request_id,task_role) VALUES(?,?,NULL)`, name, "reserved-"+name); err != nil {
					t.Fatal(err)
				}
			}
			app := &fleet.App{JobStore: jobs}
			got, ok := hub.freeJobName(t.Context(), app, tc.job, tc.task)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("freeJobName=%q,%v want %q,%v", got, ok, tc.want, tc.ok)
			}
			if ok && !fleet.ValidAgentName(got) {
				t.Fatalf("offered name %q is not a valid agent name", got)
			}
		})
	}
}
