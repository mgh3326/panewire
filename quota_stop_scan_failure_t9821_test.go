package panewire

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// t9821BreakJobs turns the jobs directory into a regular file, so a job scan
// fails even when the test runs as root. The returned function restores it.
func t9821BreakJobs(t *testing.T, root string) func() {
	t.Helper()
	jobs := filepath.Join(root, "jobs")
	backup := filepath.Join(root, "jobs.t9821")
	if err := os.Rename(jobs, backup); err != nil {
		t.Fatalf("move jobs directory: %v", err)
	}
	if err := os.WriteFile(jobs, []byte("not a directory"), 0600); err != nil {
		t.Fatalf("write jobs file: %v", err)
	}
	restored := false
	restore := func() {
		if restored {
			t.Fatal("jobs directory restored twice")
		}
		restored = true
		if err := os.Remove(jobs); err != nil {
			t.Fatalf("remove jobs file: %v", err)
		}
		if err := os.Rename(backup, jobs); err != nil {
			t.Fatalf("restore jobs directory: %v", err)
		}
	}
	t.Cleanup(func() {
		if restored {
			return
		}
		_ = os.Remove(jobs)
		_ = os.Rename(backup, jobs)
	})
	return restore
}

func t9821ReadMap(m map[string]int) func(context.Context, string) (string, error) {
	return func(_ context.Context, pane string) (string, error) {
		m[pane]++
		return "", errQuotaPassScreen
	}
}

func t9821DecisionRole(t *testing.T, rig *idleWakeTestRig, id string) (string, bool) {
	t.Helper()
	var role string
	err := rig.store.db.QueryRowContext(t.Context(), `SELECT role FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&role)
	if errorsIsNoRows(err) {
		return "", false
	}
	if err != nil {
		t.Fatalf("decision %s: %v", id, err)
	}
	return role, true
}

func errorsIsNoRows(err error) bool { return err == sql.ErrNoRows }

func t9821DecisionCount(t *testing.T, rig *idleWakeTestRig, id string) int {
	t.Helper()
	var n int
	if err := rig.store.db.QueryRowContext(t.Context(), `SELECT count(*) FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func t9821BlockedState(t *testing.T, rig *idleWakeTestRig, id string) (processed int, due int64) {
	t.Helper()
	if err := rig.store.db.QueryRowContext(t.Context(), `SELECT processed,due_at FROM quota_blocked_wakes WHERE event_id=?`, id).Scan(&processed, &due); err != nil {
		t.Fatal(err)
	}
	return processed, due
}

func t9821BlockedWake(t *testing.T, rig *idleWakeTestRig, pane string, at time.Time) string {
	t.Helper()
	quotaPassObserve(t, rig, pane, "working", 1, at.Add(-time.Second))
	quotaPassObserve(t, rig, pane, "blocked", 2, at)
	var id string
	if err := rig.store.db.QueryRowContext(t.Context(), `SELECT event_id FROM quota_blocked_wakes WHERE pane_id=?`, pane).Scan(&id); err != nil {
		t.Fatalf("blocked wake for %s: %v", pane, err)
	}
	return id
}

func TestT9821T1JobForPaneScanOutcomes(t *testing.T) {
	root := t.TempDir()
	q := &quotaStopManager{root: root}
	if err := os.MkdirAll(filepath.Join(root, "jobs"), 0700); err != nil {
		t.Fatal(err)
	}
	if job, ok, err := q.jobForPane(t.Context(), "workspace:pane-1"); err != nil || ok || job.JobID != "" {
		t.Fatalf("empty jobs: job=%+v ok=%t err=%v", job, ok, err)
	}
	quotaPassJob(t, q, "workspace:pane-1", "job-a")
	quotaPassJob(t, q, "workspace:pane-1", "job-b")
	if job, ok, err := q.jobForPane(t.Context(), "workspace:pane-1"); err != nil || ok {
		t.Fatalf("two jobs: job=%+v ok=%t err=%v, want false nil", job, ok, err)
	}
	excluded := &quotaStopManager{root: t.TempDir()}
	if err := os.MkdirAll(filepath.Join(excluded.root, "jobs"), 0700); err != nil {
		t.Fatal(err)
	}
	quotaPassJob(t, excluded, "workspace:pane-1", "job-excluded")
	claim := filepath.Join(excluded.root, "jobs", "job-excluded", "events", "00001-job.claimed.json")
	body := `{"kind":"job.claimed","type":"job.claimed","created_at":` + t9821JSONString(time.Now().UTC().Format(time.RFC3339)) + `,"agent_label":"operator-desk","owner_lane":"owner","epoch":1}`
	if err := os.WriteFile(claim, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if job, ok, err := excluded.jobForPane(t.Context(), "workspace:pane-1"); err != nil || ok {
		t.Fatalf("excluded job: job=%+v ok=%t err=%v, want false nil", job, ok, err)
	}
	brokenRoot := t.TempDir()
	broken := &quotaStopManager{root: brokenRoot}
	if err := os.WriteFile(filepath.Join(brokenRoot, "jobs"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := broken.jobForPane(t.Context(), "workspace:pane-1"); err == nil {
		t.Fatal("unreadable jobs directory returned no error")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := q.jobForPane(ctx, "workspace:pane-1"); err == nil {
		t.Fatal("canceled context returned no error")
	}
}

func t9821JSONString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func TestT9821T2JobFactsReadErrors(t *testing.T) {
	writeEvents := func(t *testing.T, root string) string {
		t.Helper()
		dir := filepath.Join(root, "jobs", "job-facts", "events")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		base := time.Now().UTC().Format(time.RFC3339)
		files := map[string]string{
			"00001-job.claimed.json": `{"kind":"job.claimed","type":"job.claimed","created_at":` + t9821JSONString(base) + `,"agent_label":"worker-synthetic","owner_lane":"owner","epoch":1,"task_id":"task-7","task_inherited_from":"job-parent"}`,
			"00002-job.spawned.json": `{"kind":"job.spawned","type":"job.spawned","created_at":` + t9821JSONString(base) + `,"pane_id":"workspace:pane-1","role":"reviewer","profile":"profile-x"}`,
		}
		for name, body := range files {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}

	t.Run("unreadable events directory", func(t *testing.T) {
		root := t.TempDir()
		jobDir := filepath.Join(root, "jobs", "job-facts")
		if err := os.MkdirAll(jobDir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(jobDir, "events"), []byte("not a directory"), 0600); err != nil {
			t.Fatal(err)
		}
		q := &quotaStopManager{root: root}
		if _, _, _, _, err := q.jobFacts("job-facts", "implementer"); err == nil {
			t.Fatal("unreadable events directory returned no error")
		}
	})

	t.Run("unreadable event file", func(t *testing.T) {
		root := t.TempDir()
		dir := writeEvents(t, root)
		if err := os.Symlink("/nonexistent/t9821-target.json", filepath.Join(dir, "00003-job.claim.json")); err != nil {
			t.Fatal(err)
		}
		q := &quotaStopManager{root: root}
		if _, _, _, _, err := q.jobFacts("job-facts", "implementer"); err == nil {
			t.Fatal("unreadable event file returned no error")
		}
	})

	t.Run("oversize and malformed skipped", func(t *testing.T) {
		root := t.TempDir()
		dir := writeEvents(t, root)
		if err := os.WriteFile(filepath.Join(dir, "00003-oversize.json"), []byte(`{"kind":"job.spawned","role":"consult","pad":"`+strings.Repeat("x", 17<<10)+`"}`), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "00004-malformed.json"), []byte(`{not json`), 0600); err != nil {
			t.Fatal(err)
		}
		q := &quotaStopManager{root: root}
		role, inherited, taskID, profile, err := q.jobFacts("job-facts", "implementer")
		if err != nil {
			t.Fatalf("jobFacts error: %v", err)
		}
		if role != "reviewer" || inherited != "job-parent" || taskID != "task-7" || profile != "profile-x" {
			t.Fatalf("facts role=%q inherited=%q task=%q profile=%q", role, inherited, taskID, profile)
		}
	})

	t.Run("dot-prefixed temp file skipped", func(t *testing.T) {
		root := t.TempDir()
		dir := writeEvents(t, root)
		if err := os.Symlink("/nonexistent/t9821-temp.json", filepath.Join(dir, ".tmp-00003.json")); err != nil {
			t.Fatal(err)
		}
		q := &quotaStopManager{root: root}
		role, _, taskID, profile, err := q.jobFacts("job-facts", "implementer")
		if err != nil {
			t.Fatalf("dot-prefixed temp file failed the facts read: %v", err)
		}
		if role != "reviewer" || taskID != "task-7" || profile != "profile-x" {
			t.Fatalf("facts role=%q task=%q profile=%q", role, taskID, profile)
		}
	})
}

func TestT9821T3IdleWakeScanRetry(t *testing.T) {
	t.Run("failed scan retries after 30 seconds", func(t *testing.T) {
		rig, q := newQuotaPassRig(t)
		quotaPassJob(t, q, quotaPassPane1, "job-idle")
		reads := map[string]int{}
		q.read = t9821ReadMap(reads)
		route := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, true)
		quotaPassAssign(t, rig, route)
		at := rig.now.Add(2 * time.Second)
		restore := t9821BreakJobs(t, q.root)
		rig.manager.Tick(t.Context(), at)
		if reads[quotaPassPane1] != 0 || t9821DecisionCount(t, rig, route.EventID) != 0 {
			t.Fatalf("after failed scan: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, route.EventID))
		}
		if got := q.quotaNoJob[route.EventID]; !got.Equal(at.Add(quotaRetryDelay)) {
			t.Fatalf("next look=%v, want %v", got, at.Add(quotaRetryDelay))
		}
		restore()
		rig.manager.Tick(t.Context(), at.Add(29*time.Second))
		if reads[quotaPassPane1] != 0 || t9821DecisionCount(t, rig, route.EventID) != 0 {
			t.Fatalf("at +29s: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, route.EventID))
		}
		rig.manager.Tick(t.Context(), at.Add(30*time.Second))
		if reads[quotaPassPane1] != 1 || t9821DecisionCount(t, rig, route.EventID) != 1 {
			t.Fatalf("at +30s: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, route.EventID))
		}
	})

	t.Run("successful empty scan waits five minutes", func(t *testing.T) {
		rig, q := newQuotaPassRig(t)
		if err := os.MkdirAll(filepath.Join(q.root, "jobs"), 0700); err != nil {
			t.Fatal(err)
		}
		reads := map[string]int{}
		q.read = t9821ReadMap(reads)
		route := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, true)
		quotaPassAssign(t, rig, route)
		at := rig.now.Add(2 * time.Second)
		rig.manager.Tick(t.Context(), at)
		if reads[quotaPassPane1] != 0 || t9821DecisionCount(t, rig, route.EventID) != 0 {
			t.Fatalf("no job: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, route.EventID))
		}
		quotaPassJob(t, q, quotaPassPane1, "job-appeared")
		rig.manager.Tick(t.Context(), at.Add(quotaNoJobRetry-time.Millisecond))
		if reads[quotaPassPane1] != 0 {
			t.Fatalf("read before five minutes: %d", reads[quotaPassPane1])
		}
		rig.manager.Tick(t.Context(), at.Add(quotaNoJobRetry))
		if reads[quotaPassPane1] != 1 || t9821DecisionCount(t, rig, route.EventID) != 1 {
			t.Fatalf("after five minutes: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, route.EventID))
		}
	})
}

func TestT9821T4IdleWakesOneScanPerPass(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	panes := []string{quotaPassPane1, quotaPassPane2, quotaPassPane3}
	routes := make([]hubIdleWakeRouteEvent, 0, len(panes))
	for i, pane := range panes {
		quotaPassJob(t, q, pane, "job-"+string(rune('a'+i)))
		route := quotaPassCandidate(t, rig, pane, 2, rig.now, true)
		quotaPassAssign(t, rig, route)
		routes = append(routes, route)
	}
	reads := map[string]int{}
	q.read = t9821ReadMap(reads)
	var logs bytes.Buffer
	q.logger = slog.New(slog.NewTextHandler(&logs, nil))
	at := rig.now.Add(2 * time.Second)
	restore := t9821BreakJobs(t, q.root)
	rig.manager.Tick(t.Context(), at)
	scans := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "quota-stop job scan failed") {
			scans++
		}
	}
	if scans != 1 {
		t.Fatalf("failed scans logged=%d, want 1:\n%s", scans, logs.String())
	}
	if len(reads) != 0 {
		t.Fatalf("reads during failed scan: %v", reads)
	}
	for _, route := range routes {
		if t9821DecisionCount(t, rig, route.EventID) != 0 {
			t.Fatalf("decision reserved during failed scan for %s", route.EventID)
		}
	}
	restore()
	rig.manager.Tick(t.Context(), at.Add(quotaRetryDelay))
	for _, pane := range panes {
		if reads[pane] != 1 {
			t.Fatalf("reads after recovery for %s = %d, want 1", pane, reads[pane])
		}
	}
	for _, route := range routes {
		if t9821DecisionCount(t, rig, route.EventID) != 1 {
			t.Fatalf("decision after recovery for %s missing", route.EventID)
		}
	}
}

func TestT9821T5BlockedWakeRetry(t *testing.T) {
	t.Run("scan failure", func(t *testing.T) {
		rig, q := newQuotaPassRig(t)
		quotaPassJob(t, q, quotaPassPane1, "job-one")
		quotaPassJob(t, q, quotaPassPane2, "job-two")
		reads := map[string]int{}
		q.read = t9821ReadMap(reads)
		first := t9821BlockedWake(t, rig, quotaPassPane1, rig.now)
		second := t9821BlockedWake(t, rig, quotaPassPane2, rig.now.Add(time.Second))
		at := rig.now.Add(4 * time.Second)
		restore := t9821BreakJobs(t, q.root)
		t9821BlockedRetryFlow(t, rig, q, reads, first, second, at, restore)
	})

	t.Run("facts failure", func(t *testing.T) {
		rig, q := newQuotaPassRig(t)
		quotaPassJob(t, q, quotaPassPane1, "job-one")
		quotaPassJob(t, q, quotaPassPane2, "job-two")
		reads := map[string]int{}
		q.read = t9821ReadMap(reads)
		first := t9821BlockedWake(t, rig, quotaPassPane1, rig.now)
		second := t9821BlockedWake(t, rig, quotaPassPane2, rig.now.Add(time.Second))
		at := rig.now.Add(4 * time.Second)
		bad := filepath.Join(q.root, "jobs", "job-one", "events", "00003-bad.claim.json")
		if err := os.Symlink("/nonexistent/t9821-claim.json", bad); err != nil {
			t.Fatal(err)
		}
		t9821BlockedRetryFlow(t, rig, q, reads, first, second, at, func() {
			if err := os.Remove(bad); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("reservation failure", func(t *testing.T) {
		rig, q := newQuotaPassRig(t)
		quotaPassJob(t, q, quotaPassPane1, "job-one")
		quotaPassJob(t, q, quotaPassPane2, "job-two")
		reads := map[string]int{}
		q.read = t9821ReadMap(reads)
		first := t9821BlockedWake(t, rig, quotaPassPane1, rig.now)
		second := t9821BlockedWake(t, rig, quotaPassPane2, rig.now.Add(time.Second))
		at := rig.now.Add(4 * time.Second)
		bad := filepath.Join(q.root, "jobs", "job-one", "events", "00003-broken.json")
		if err := os.WriteFile(bad, []byte("{not json"), 0600); err != nil {
			t.Fatal(err)
		}
		t9821BlockedRetryFlow(t, rig, q, reads, first, second, at, func() {
			if err := os.Remove(bad); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("no job processed", func(t *testing.T) {
		rig, q := newQuotaPassRig(t)
		if err := os.MkdirAll(filepath.Join(q.root, "jobs"), 0700); err != nil {
			t.Fatal(err)
		}
		reads := map[string]int{}
		q.read = t9821ReadMap(reads)
		id := t9821BlockedWake(t, rig, quotaPassPane1, rig.now)
		rig.manager.Tick(t.Context(), rig.now.Add(2*time.Second))
		if processed, _ := t9821BlockedState(t, rig, id); processed != 1 {
			t.Fatalf("processed=%d, want 1", processed)
		}
		if reads[quotaPassPane1] != 0 || t9821DecisionCount(t, rig, id) != 0 {
			t.Fatalf("no-job blocked wake: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, id))
		}
	})
}

func t9821BlockedRetryFlow(t *testing.T, rig *idleWakeTestRig, q *quotaStopManager, reads map[string]int, first, second string, at time.Time, restore func()) {
	t.Helper()
	rig.manager.Tick(t.Context(), at)
	if processed, due := t9821BlockedState(t, rig, first); processed != 0 || due != at.Add(quotaRetryDelay).UnixMilli() {
		t.Fatalf("after failed look: first processed=%d due=%d, want 0 and %d", processed, due, at.Add(quotaRetryDelay).UnixMilli())
	}
	if reads[quotaPassPane1] != 0 || t9821DecisionCount(t, rig, first) != 0 {
		t.Fatalf("failed blocked wake: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, first))
	}
	restore()
	rig.manager.Tick(t.Context(), at.Add(time.Second))
	if processed, _ := t9821BlockedState(t, rig, second); processed != 1 {
		t.Fatalf("second blocked wake processed=%d, want 1", processed)
	}
	if reads[quotaPassPane2] != 1 || reads[quotaPassPane1] != 0 {
		t.Fatalf("next pass reads: first=%d second=%d, want 0 and 1", reads[quotaPassPane1], reads[quotaPassPane2])
	}
	if processed, _ := t9821BlockedState(t, rig, first); processed != 0 {
		t.Fatalf("first blocked wake processed before its retry: %d", processed)
	}
	rig.manager.Tick(t.Context(), at.Add(quotaRetryDelay-time.Second))
	if reads[quotaPassPane1] != 0 {
		t.Fatalf("first read before 30 s: %d", reads[quotaPassPane1])
	}
	rig.manager.Tick(t.Context(), at.Add(quotaRetryDelay))
	if processed, _ := t9821BlockedState(t, rig, first); processed != 1 {
		t.Fatalf("first blocked wake processed=%d after retry, want 1", processed)
	}
	if reads[quotaPassPane1] != 1 || t9821DecisionCount(t, rig, first) != 1 {
		t.Fatalf("after 30 s: reads=%d decisions=%d", reads[quotaPassPane1], t9821DecisionCount(t, rig, first))
	}
}

func TestT9821T6BlockedWakeAlreadyReserved(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	quotaPassJob(t, q, quotaPassPane1, "job-reserved")
	reads := map[string]int{}
	q.read = t9821ReadMap(reads)
	id := t9821BlockedWake(t, rig, quotaPassPane1, rig.now)
	if _, err := rig.store.db.ExecContext(t.Context(), `INSERT INTO quota_stop_decisions(event_id,job,pane,label) VALUES(?,?,?,?)`, id, "job-reserved", quotaPassPane1, "worker-synthetic"); err != nil {
		t.Fatal(err)
	}
	rig.manager.Tick(t.Context(), rig.now.Add(2*time.Second))
	if processed, _ := t9821BlockedState(t, rig, id); processed != 1 {
		t.Fatalf("processed=%d, want 1", processed)
	}
	if reads[quotaPassPane1] != 0 {
		t.Fatalf("reserved wake was read: %d", reads[quotaPassPane1])
	}
}

func TestT9821T7UnreadableClaimIsNotDecidedAsOtherRole(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	events := filepath.Join(q.root, "jobs", "job-review", "events")
	if err := os.MkdirAll(events, 0700); err != nil {
		t.Fatal(err)
	}
	stamp := time.Now().UTC().Format(time.RFC3339)
	for name, body := range map[string]string{
		"00001-job.claimed.json": `{"kind":"job.claimed","type":"job.claimed","created_at":` + t9821JSONString(stamp) + `,"agent_label":"worker-synthetic","owner_lane":"owner","epoch":1,"role":"implementer"}`,
		"00002-job.spawned.json": `{"kind":"job.spawned","type":"job.spawned","created_at":` + t9821JSONString(stamp) + `,"pane_id":"workspace:pane-1","role":"reviewer","task_id":"42"}`,
	} {
		if err := os.WriteFile(filepath.Join(events, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	claim := filepath.Join(events, "00003-job.claim.json")
	if err := os.Symlink("/nonexistent/t9821-claim.json", claim); err != nil {
		t.Fatal(err)
	}
	reads := map[string]int{}
	q.read = t9821ReadMap(reads)
	route := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, true)
	quotaPassAssign(t, rig, route)
	at := rig.now.Add(2 * time.Second)
	rig.manager.Tick(t.Context(), at)
	if t9821DecisionCount(t, rig, route.EventID) != 0 || reads[quotaPassPane1] != 0 {
		t.Fatalf("unreadable claim: decisions=%d reads=%d", t9821DecisionCount(t, rig, route.EventID), reads[quotaPassPane1])
	}
	if err := os.Remove(claim); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(claim, []byte(`{"kind":"job.claim","type":"job.claim","created_at":`+t9821JSONString(stamp)+`,"role":"implementer"}`), 0600); err != nil {
		t.Fatal(err)
	}
	rig.manager.Tick(t.Context(), at.Add(quotaRetryDelay))
	role, ok := t9821DecisionRole(t, rig, route.EventID)
	if !ok || role != "reviewer" {
		t.Fatalf("decision role=%q ok=%t, want reviewer", role, ok)
	}
	if reads[quotaPassPane1] != 1 {
		t.Fatalf("reads=%d, want 1", reads[quotaPassPane1])
	}
}

func t9821ResumeWait(t *testing.T) (*roleStopRig, time.Time, string) {
	t.Helper()
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rig.q.recordRung = nil
	route := quotaPassCandidate(t, rig.idleWakeTestRig, quotaPassPane1, 102, rig.now, true)
	quotaPassAssign(t, rig.idleWakeTestRig, route)
	at := rig.now.Add(3 * time.Second)
	rig.manager.Tick(t.Context(), at)
	var decision string
	var due int64
	if err := rig.store.db.QueryRowContext(t.Context(), `SELECT decision,due FROM quota_stop_decisions WHERE event_id=?`, route.EventID).Scan(&decision, &due); err != nil {
		t.Fatalf("wait row: %v", err)
	}
	if decision != "wait" {
		t.Fatalf("decision=%q, want wait", decision)
	}
	return rig, time.UnixMilli(due), route.EventID
}

func TestT9821T8ResumeScanFailure(t *testing.T) {
	t.Run("failed scan keeps wait and resumes after recovery", func(t *testing.T) {
		rig, due, id := t9821ResumeWait(t)
		restore := t9821BreakJobs(t, rig.q.root)
		clears := 0
		rig.q.show = func(_ context.Context, _ string, value string, _ time.Duration) error {
			if value == "" {
				clears++
			}
			return nil
		}
		at := due.Add(10 * time.Second)
		rig.manager.Tick(t.Context(), at)
		var decision string
		var attempted int
		if err := rig.store.db.QueryRowContext(t.Context(), `SELECT decision,attempted FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&decision, &attempted); err != nil {
			t.Fatal(err)
		}
		if decision != "wait" || attempted != 0 || rig.sends != 0 || len(rig.announce) != 0 || clears != 0 {
			t.Fatalf("failed scan: decision=%s attempted=%d sends=%d announced=%d clears=%d", decision, attempted, rig.sends, len(rig.announce), clears)
		}
		restore()
		rig.manager.Tick(t.Context(), at.Add(2*time.Minute))
		var attemptedAfter int
		if err := rig.store.db.QueryRowContext(t.Context(), `SELECT attempted FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&attemptedAfter); err != nil {
			t.Fatal(err)
		}
		if rig.sends != 1 || attemptedAfter != 1 {
			t.Fatalf("after recovery: sends=%d attempted=%d, want 1 and 1", rig.sends, attemptedAfter)
		}
		rig.manager.Tick(t.Context(), at.Add(5*time.Minute))
		if rig.sends != 1 {
			t.Fatalf("resumed more than once: sends=%d", rig.sends)
		}
	})

	t.Run("more than five minutes past due hands over", func(t *testing.T) {
		rig, due, id := t9821ResumeWait(t)
		_ = t9821BreakJobs(t, rig.q.root)
		rig.manager.Tick(t.Context(), due.Add(quotaResumeScanGrace+time.Second))
		var decision, reason string
		var attempted int
		if err := rig.store.db.QueryRowContext(t.Context(), `SELECT decision,reason,attempted FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&decision, &reason, &attempted); err != nil {
			t.Fatal(err)
		}
		if decision != "handover" || reason != "job_scan_failed" || attempted != 0 || rig.sends != 0 {
			t.Fatalf("decision=%s reason=%s attempted=%d sends=%d", decision, reason, attempted, rig.sends)
		}
	})

	t.Run("successful scan finding another job is target_changed", func(t *testing.T) {
		rig, due, id := t9821ResumeWait(t)
		root := filepath.Join(rig.q.root, "jobs")
		if err := os.Rename(filepath.Join(root, "job-active"), filepath.Join(root, "job-other")); err != nil {
			t.Fatal(err)
		}
		rig.manager.Tick(t.Context(), due.Add(10*time.Second))
		var decision, reason string
		if err := rig.store.db.QueryRowContext(t.Context(), `SELECT decision,reason FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&decision, &reason); err != nil {
			t.Fatal(err)
		}
		if decision != "handover" || reason != "target_changed" {
			t.Fatalf("decision=%s reason=%s, want handover target_changed", decision, reason)
		}
	})
}

func TestT9821T9StallNetLookupErrors(t *testing.T) {
	t.Run("scan leaves state unchanged and calls no hk", func(t *testing.T) {
		rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
		ctx := context.Background()
		m := newStallReplayManager(t, rig)
		agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
		job, ok, err := rig.q.jobForPane(ctx, agent.PaneID)
		if err != nil || !ok {
			t.Fatalf("fixture job: ok=%t err=%v", ok, err)
		}
		since := int64(12345)
		if _, err := rig.store.db.ExecContext(ctx, `INSERT INTO stall_safety_episodes(job,pane,attempt,since_ms,state_seq,examined) VALUES(?,?,?,?,?,?)`, job.JobID, agent.PaneID, "attempt-1", since, 7, 1); err != nil {
			t.Fatal(err)
		}
		lookupErr := os.ErrNotExist
		m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, lookupErr }
		hkVars, completed, old := 0, 0, 0
		m.hkJob = func(context.Context, string) (map[string]any, error) { hkVars++; return nil, lookupErr }
		m.hkTask = func(context.Context, string) ([]byte, error) { hkVars++; return nil, lookupErr }
		m.completedJob = func(context.Context, string) (HubActiveJob, bool, error) {
			completed++
			return HubActiveJob{}, false, nil
		}
		m.oldJobs = func(context.Context, time.Time) map[string]HubActiveJob { old++; return nil }
		if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
			t.Fatal(err)
		}
		var gotJob, gotAttempt string
		var gotSince, gotSeq, gotExamined int64
		if err := rig.store.db.QueryRowContext(ctx, `SELECT job,attempt,since_ms,state_seq,examined FROM stall_safety_episodes WHERE pane=?`, agent.PaneID).Scan(&gotJob, &gotAttempt, &gotSince, &gotSeq, &gotExamined); err != nil {
			t.Fatal(err)
		}
		if gotJob != job.JobID || gotAttempt != "attempt-1" || gotSince != since || gotSeq != 7 || gotExamined != 1 {
			t.Fatalf("episode changed: job=%s attempt=%s since=%d seq=%d examined=%d", gotJob, gotAttempt, gotSince, gotSeq, gotExamined)
		}
		var exams int
		if err := rig.store.db.QueryRowContext(ctx, `SELECT count(*) FROM stall_safety_examinations`).Scan(&exams); err != nil {
			t.Fatal(err)
		}
		if hkVars != 0 || completed != 0 || old != 0 || exams != 0 {
			t.Fatalf("lookup error called hk=%d completedJob=%d oldJobs=%d examinations=%d", hkVars, completed, old, exams)
		}
	})

	t.Run("act error keeps examination pending and next pass completes it", func(t *testing.T) {
		rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
		ctx := context.Background()
		m := newStallReplayManager(t, rig)
		pane := "workspace:pane-1"
		job, ok, err := rig.q.jobForPane(ctx, pane)
		if err != nil || !ok {
			t.Fatalf("fixture job: ok=%t err=%v", ok, err)
		}
		const attempt = "attempt-1"
		since := rig.now.UnixMilli()
		if _, err := rig.store.db.ExecContext(ctx, `INSERT INTO stall_safety_episodes(job,pane,attempt,since_ms,state_seq,examined) VALUES(?,?,?,?,?,?)`, job.JobID, pane, attempt, since, 7, 0); err != nil {
			t.Fatal(err)
		}
		details, err := json.Marshal(stallSafetyDetails{Job: job, Agent: HerdrAgentState{PaneID: pane, WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle"}, Attempt: attempt, Observed: rig.now})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.state.recordExamination(ctx, job.JobID, pane, attempt, since, rig.now, "screen", "explain", string(details)); err != nil {
			t.Fatal(err)
		}
		m.lookup = func(context.Context, string) (HubActiveJob, bool, error) {
			return HubActiveJob{}, false, os.ErrNotExist
		}
		m.signalled = func(context.Context, HubActiveJob) (string, bool, error) { return attempt, false, nil }
		m.escalated = func(context.Context, HubActiveJob) (bool, error) { return false, nil }
		m.sequence = func(context.Context, string) (int64, string, error) { return 7, "idle", nil }
		m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) { return time.Time{}, false, nil }
		m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
		m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) { return time.Time{}, nil }
		m.lastAsk = func(context.Context, string, string) (time.Time, bool, error) { return time.Time{}, false, nil }
		m.record = func(context.Context, string, string, string) error { return nil }
		if err := m.drain(ctx, rig.now); err != nil {
			t.Fatal(err)
		}
		var actionDone int
		if err := rig.store.db.QueryRowContext(ctx, `SELECT action_done FROM stall_safety_examinations WHERE job=? AND pane=?`, job.JobID, pane).Scan(&actionDone); err != nil {
			t.Fatal(err)
		}
		if actionDone != 0 {
			t.Fatalf("action_done=%d after lookup error, want 0", actionDone)
		}
		m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return job, true, nil }
		if err := m.drain(ctx, rig.now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if err := rig.store.db.QueryRowContext(ctx, `SELECT action_done FROM stall_safety_examinations WHERE job=? AND pane=?`, job.JobID, pane).Scan(&actionDone); err != nil {
			t.Fatal(err)
		}
		if actionDone != 1 {
			t.Fatalf("action_done=%d after next pass, want 1", actionDone)
		}
	})
}

func TestT9821T10StallActPoolUsesRecoveredProfile(t *testing.T) {
	rig := newRoleStopRigScreen(t, "implementer", time.Hour, roleStopTask, "testdata/quota-stop/devin.txt", "devin-swe2-medium")
	ctx := context.Background()
	m := newStallReplayManager(t, rig)
	const (
		pane    = "workspace:pane-1"
		attempt = "attempt-1"
	)
	job, ok, err := rig.q.jobForPane(ctx, pane)
	if err != nil || !ok {
		t.Fatalf("fixture job: ok=%t err=%v", ok, err)
	}
	if _, err := rig.store.db.ExecContext(ctx, `INSERT OR REPLACE INTO idle_wake_panes(pane_id,workspace_id,label,agent_status,state_change_seq,upstream_revision,upstream_state_change_seq,upstream_state_local_seq,upstream_state_status,upstream_state_revision,episode_seq,upstream_generation,changed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`, pane, "workspace", "worker-synthetic", "idle", 7, 7, 7, 7, "idle", 7, 7, 7, rig.now.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	since := rig.now.UnixMilli()
	if _, err := rig.store.db.ExecContext(ctx, `INSERT INTO stall_safety_episodes(job,pane,attempt,since_ms,state_seq,examined) VALUES(?,?,?,?,?,?)`, job.JobID, pane, attempt, since, 7, 1); err != nil {
		t.Fatal(err)
	}
	m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return job, true, nil }
	m.signalled = func(context.Context, HubActiveJob) (string, bool, error) { return attempt, false, nil }
	m.escalated = func(context.Context, HubActiveJob) (bool, error) { return false, nil }
	m.sequence = func(context.Context, string) (int64, string, error) { return 7, "idle", nil }
	m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) { return time.Time{}, false, nil }
	m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
	m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) { return time.Time{}, nil }
	m.lastAsk = func(context.Context, string, string) (time.Time, bool, error) { return time.Time{}, false, nil }
	m.record = func(context.Context, string, string, string) error { return nil }
	exam := stallSafetyExamination{job: job.JobID, pane: pane, attempt: attempt, since: since}
	detail := stallSafetyDetails{
		Job:      job,
		Agent:    HerdrAgentState{PaneID: pane, WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle"},
		Stop:     quotastop.Stop{Pool: "devin", PoolFromProfile: true, Reset: rig.now.Add(30 * time.Second)},
		Quota:    true,
		Attempt:  attempt,
		Observed: rig.now,
	}
	if result, err := m.act(ctx, exam, detail, "pool-regression", rig.now); err != nil || result != "quota stop submitted to policy" {
		t.Fatalf("act result=%q err=%v", result, err)
	}
	var pool string
	if err := rig.store.db.QueryRowContext(ctx, `SELECT pool FROM quota_stop_decisions WHERE event_id=?`, "stall:pool-regression").Scan(&pool); err != nil {
		t.Fatal(err)
	}
	if pool != "devin-free" {
		t.Fatalf("decision pool=%q, want devin-free from the recovered profile", pool)
	}
}
