package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// hk 10916: `panewire job-dirs dispose` deletes, once and with a record, a job
// folder the TTL gate cannot confirm. Every folder these tests build lives
// under t.TempDir(), hk is a fake server and herdr a fake runner.

const disposeNote = "cleanup of an ended job"

var planLine = regexp.MustCompile(`(?m)^plan=([0-9a-f]{16})$`)

// dispose runs the command as a lane does and returns its output and exit code.
func (r *ttlRig) dispose(args ...string) (string, int) {
	r.t.Helper()
	if r.now.Equal(r.base) {
		r.now = r.base.Add(73 * time.Hour)
	}
	var out, errs bytes.Buffer
	r.a.Out, r.a.Err = &out, &errs
	err := r.a.Run(context.Background(), append([]string{"job-dirs", "dispose"}, args...))
	return out.String() + disposeErrText(err), exitCodeOf(err)
}

func disposeErrText(err error) string {
	if err == nil {
		return ""
	}
	return "\nerror: " + err.Error()
}

func exitCodeOf(err error) int {
	var exit *ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exit):
		return exit.Code
	}
	return 1
}

// planArgs is the plan of names for lane "owner", the lane seedJob claims for.
func planArgs(names string, extra ...string) []string {
	return append([]string{"--lane", "owner", "--job", names, "--note", disposeNote}, extra...)
}

// planOf runs a plan that must succeed and returns its output and id.
func (r *ttlRig) planOf(names string, extra ...string) (string, string) {
	r.t.Helper()
	out, code := r.dispose(planArgs(names, extra...)...)
	m := planLine.FindStringSubmatch(out)
	if code != 0 || m == nil {
		r.t.Fatalf("plan of %s exit=%d, want a plan id:\n%s", names, code, out)
	}
	return out, m[1]
}

func (r *ttlRig) apply(id, names string, extra ...string) (string, int) {
	r.t.Helper()
	return r.dispose(append(planArgs(names, extra...), "--apply", "--plan", id)...)
}

// puts counts the documents written to hk.
func (r *ttlRig) puts() int {
	n := 0
	for _, req := range r.hk.Requests() {
		if req.Method == http.MethodPut {
			n++
		}
	}
	return n
}

func (r *ttlRig) record(id string) jobDirRecordWire {
	r.t.Helper()
	r.hk.mu.Lock()
	stored, ok := r.hk.docs[jobDirDisposalKey("test-host", id)]
	r.hk.mu.Unlock()
	if !ok {
		r.t.Fatalf("hk holds no record of plan %s", id)
	}
	var doc struct{ Kind, Body string }
	var record jobDirRecordWire
	if err := json.Unmarshal([]byte(stored), &doc); err != nil {
		r.t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(doc.Body), &record); err != nil {
		r.t.Fatalf("record body %q: %v", doc.Body, err)
	}
	if doc.Kind != "note" {
		r.t.Fatalf("record kind = %q, want note", doc.Kind)
	}
	return record
}

// tree is every entry under dir with its mode, size and mtime.
func tree(t *testing.T, dir string) string {
	t.Helper()
	var out strings.Builder
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		fmt.Fprintf(&out, "%s %s %d %d\n", path, info.Mode(), info.Size(), info.ModTime().UnixNano())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// wantRefused runs a plan of names and requires a refusal for reason: no plan
// id, nothing written to hk, nothing on disk changed.
func wantRefused(t *testing.T, r *ttlRig, names, reason string, extra ...string) string {
	t.Helper()
	before := tree(t, r.a.Jobs)
	out, code := r.dispose(planArgs(names, extra...)...)
	if code != exitStateConflict || planLine.MatchString(out) || !strings.Contains(out, "reason="+reason) {
		t.Fatalf("plan of %s exit=%d, want refused as %s with no plan id:\n%s", names, code, reason, out)
	}
	if r.puts() != 0 {
		t.Fatalf("a refused plan wrote to hk:\n%s", out)
	}
	if len(r.events) != 0 {
		t.Fatalf("a refused plan recorded events %+v", r.events)
	}
	if after := tree(t, r.a.Jobs); after != before {
		t.Fatalf("a refused plan changed the jobs root:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	return out
}

// seedEvidence is seedJob with evidence hk does not confirm, the usual reason
// a folder stays.
func (r *ttlRig) seedEvidence(id string, files map[string]string) {
	r.t.Helper()
	r.seedJob(id)
	r.noArtifactRecord()
	for name, body := range files {
		r.write(id, "evidence/"+name, []byte(body))
	}
	r.age(id)
}

// noArtifactRecord answers that task 42 has no artifact record.
func (r *ttlRig) noArtifactRecord() {
	r.hk.SetTask("42", hkTaskJSON(42, "merged", "t", "", "proj", "{}"))
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		return http.StatusOK, `{"documents":[]}`, req.Method == http.MethodGet && req.Path == "/v1/documents"
	})
}

// seedLeftover is a dir with a report hk holds, no events and no submission,
// its job record completed and naming no pane.
func (r *ttlRig) seedLeftover(id string) {
	r.t.Helper()
	report := []byte("leftover report\n")
	r.write(id, "report.md", report)
	r.pin(id, "report.md", report)
	r.store.records[id] = map[string]any{"job_id": id, "state": "completed"}
	r.age(id)
}

// seedSpawned is seedJob with the given spawn receipt in place of its own.
func (r *ttlRig) seedSpawned(id string, receipt map[string]any) {
	r.t.Helper()
	putEvent(r.t, r.a, id, "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "role": "implementer"})
	putEvent(r.t, r.a, id, "job.spawned", receipt)
	putEvent(r.t, r.a, id, "job.completed", map[string]any{})
	r.write(id, "brief.md", []byte("the brief\n"))
	r.store.records[id] = map[string]any{"job_id": id, "task_id": "42", "state": "completed"}
	r.age(id)
}

// Acceptance 1: every waivable reason is shown by the plan and disposed of by
// its apply, and the TTL pass keeps the same folder for that reason.
func TestJobDirDisposeEveryWaivableReason(t *testing.T) {
	cases := []struct {
		reason string
		name   string // the folder
		waived []string
		extra  []string
		seed   func(r *ttlRig)
	}{
		{reason: "evidence-unconfirmed", name: "j1", waived: []string{"evidence-unconfirmed"}, seed: func(r *ttlRig) {
			r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
		}},
		{reason: "evidence-unclassified", name: "j1", waived: []string{"evidence-unclassified"}, seed: func(r *ttlRig) {
			r.a.Jobs = filepath.Join(r.a.Home, "srv", "jobs")
			if err := os.MkdirAll(r.a.Jobs, 0700); err != nil {
				r.t.Fatal(err)
			}
			r.seedJob("j1")
			r.ttlUploadedEvidence("evidence/run.log", []byte("log\n"))
		}},
		{reason: "report-unconfirmed", name: "j1", waived: []string{"report-unconfirmed"}, seed: func(r *ttlRig) {
			r.seedJob("j1")
			r.write("j1", "report.md", []byte("edited after done\n"))
			r.age("j1")
		}},
		{reason: "report-sha-mismatch", name: "j1", waived: []string{"report-sha-mismatch"}, seed: func(r *ttlRig) {
			r.seedJob("j1")
			r.undoc(reportDocumentKey("j1", sha([]byte("work done\nREADY: done\n"))))
			r.doc("reports/j1/report.md", []byte("work done\nREADY: done\n"), sha([]byte("other bytes")))
		}},
		{reason: "result-unconfirmed", name: "j1", waived: []string{"result-unconfirmed"}, seed: func(r *ttlRig) {
			r.seedJob("j1")
			r.write("j1", "findings.json", []byte(`{"findings":[]}`))
			r.age("j1")
		}},
		{reason: "report-path-unreadable", name: "j1", waived: []string{"report-path-unreadable"}, seed: func(r *ttlRig) {
			r.seedJob("j1")
			putEvent(r.t, r.a, "j1", "job.completed", map[string]any{"report": 7})
			r.age("j1")
		}},
		{reason: "not-a-job", name: "scratch", waived: []string{"not-a-job", "pane-unknown"}, extra: []string{"--no-owner"}, seed: func(r *ttlRig) {
			r.write("scratch", "notes.md", []byte("lead scratch\n"))
			r.age("scratch")
		}},
		{reason: "hk-missing", name: "j1", waived: []string{"hk-missing"}, seed: func(r *ttlRig) {
			r.seedJob("j1")
			delete(r.store.records, "j1")
		}},
		{reason: "pane-unknown", name: "gone", waived: []string{"pane-unknown"}, extra: []string{"--no-owner"}, seed: func(r *ttlRig) {
			r.seedLeftover("gone")
		}},
		{reason: "pane-session-unknown", name: "j1", waived: []string{"pane-session-unknown"}, seed: func(r *ttlRig) {
			r.seedSpawned("j1", map[string]any{"pane_id": "w:j1", "label": "j1"})
		}},
		{reason: "events-unreadable", name: "j1", waived: []string{"events-unreadable", "pane-unknown"}, seed: func(r *ttlRig) {
			r.seedJob("j1")
			r.write("j1", "events/9999-job.note.json", []byte("{not json"))
			r.age("j1")
		}},
		{reason: "submission-unreadable", name: "s1", waived: []string{"submission-unreadable", "pane-unknown"}, extra: []string{"--no-owner"}, seed: func(r *ttlRig) {
			r.write("s1", "submission.json", []byte("{not json"))
			r.store.records["s1"] = map[string]any{"job_id": "s1", "state": "completed"}
			r.age("s1")
		}},
		{reason: "submission-mismatch", name: "s1", waived: []string{"submission-mismatch", "pane-unknown"}, seed: func(r *ttlRig) {
			r.a.Hub = &ttlHub{status: "failed"}
			r.seedSubmission("s1")
			raw, _ := json.Marshal(Submission{Args: []string{"--job", "another", "--owner", "owner", "-c", "/work/tree", "-m", "cmd-dsflash41", "-p", "brief.md", "-l", "another"}})
			r.write("s1", "submission.json", raw)
			r.store.records["s1"] = map[string]any{"job_id": "s1", "state": "lost"}
			r.age("s1")
		}},
		{reason: "invalid-id", name: "lead notes", waived: []string{"invalid-id"}, extra: []string{"--no-owner"}, seed: func(r *ttlRig) {
			r.write("lead notes", "notes.md", []byte("scratch\n"))
			r.age("lead notes")
		}},
	}
	var covered []string
	for _, c := range cases {
		covered = append(covered, c.reason)
		t.Run(c.reason, func(t *testing.T) {
			r := newTTLRig(t)
			c.seed(r)
			wantKeep(t, r, r.pass(true), c.name, c.reason)
			if len(r.events) != 0 {
				t.Fatalf("the TTL pass recorded %+v", r.events)
			}

			out, id := r.planOf(c.name, c.extra...)
			if want := "action=dispose waived=" + strings.Join(c.waived, ",") + " "; !strings.Contains(out, want) {
				t.Fatalf("plan lacks %q:\n%s", want, out)
			}
			if !r.exists(c.name) || r.puts() != 0 {
				t.Fatalf("a plan deleted or wrote:\n%s", out)
			}
			out, code := r.apply(id, c.name, c.extra...)
			if code != 0 || r.exists(c.name) {
				t.Fatalf("apply exit=%d, %s present=%t:\n%s", code, c.name, r.exists(c.name), out)
			}
			record := r.record(id)
			if record.State != "done" || len(record.Rows) != 1 || record.Rows[0].Outcome != "deleted" || !slices.Equal(record.Rows[0].Waived, c.waived) {
				t.Fatalf("record = %+v", record)
			}
			if len(r.events) != 1 || r.events[0].Kind != "job_dir_expired" || r.events[0].Outcome != "deleted" || r.events[0].Reason != "disposed" || !strings.HasSuffix(r.events[0].Detail, " lane=owner plan="+id) {
				t.Fatalf("events = %+v", r.events)
			}
		})
	}
	slices.Sort(covered)
	if want := slices.Sorted(slices.Values(jobDirWaivable)); !slices.Equal(covered, want) {
		t.Fatalf("cases cover %v, the waivable set is %v", covered, want)
	}
}

// The waivable set is the closed list of the contract (hk 10916).
func TestJobDirDisposeWaivableSetIsClosed(t *testing.T) {
	want := []string{"evidence-unconfirmed", "evidence-unclassified", "report-unconfirmed", "report-sha-mismatch", "result-unconfirmed", "report-path-unreadable", "not-a-job", "hk-missing", "pane-unknown", "pane-session-unknown", "events-unreadable", "submission-unreadable", "submission-mismatch", "invalid-id"}
	if !slices.Equal(jobDirWaivable, want) {
		t.Fatalf("jobDirWaivable = %v, want %v", jobDirWaivable, want)
	}
	// A reason outside the set is not passed over, whoever asks.
	for _, reason := range []string{"a-reason-added-later", "pane-live", "too-young", "hk-unreadable", "hk-not-terminal", "holds-git", ""} {
		d := &jobDirDisposal{waive: []string{reason}}
		if d.passesOver(reason) {
			t.Errorf("a disposal passes over %q", reason)
		}
	}
	var none *jobDirDisposal
	if none.passesOver("pane-unknown") {
		t.Error("a pass with no disposal passes over pane-unknown")
	}
}

// Acceptance 2: a reason that is never waived refuses the plan.
func TestJobDirDisposeNeverWaivedReasonsRefuse(t *testing.T) {
	evidence := func(r *ttlRig) { r.seedEvidence("j1", map[string]string{"run.log": "log\n"}) }
	cases := []struct {
		reason string
		break_ func(r *ttlRig)
	}{
		{"too-young", func(r *ttlRig) { r.now = r.base.Add(71 * time.Hour) }},
		{"protected", func(r *ttlRig) {
			putEvent(r.t, r.a, "j1", "job.note", map[string]any{"keep": true})
			r.age("j1")
		}},
		{"protected", func(r *ttlRig) { // --keep=1 in a submission that names another job
			if err := os.RemoveAll(filepath.Join(r.dir("j1"), "events")); err != nil {
				r.t.Fatal(err)
			}
			raw, _ := json.Marshal(Submission{Args: []string{"--job", "another", "--owner", "owner", "--keep=1", "-c", "/work/tree", "-m", "cmd-dsflash41", "-p", "brief.md", "-l", "another"}})
			r.write("j1", "submission.json", raw)
			r.age("j1")
		}},
		{"protected", func(r *ttlRig) { // --keep on record beside an unreadable event
			putEvent(r.t, r.a, "j1", "job.note", map[string]any{"keep": true})
			r.write("j1", "events/9999-job.note.json", []byte("{not json"))
			r.age("j1")
		}},
		{"watcher-active", func(r *ttlRig) {
			r.write("j1", "completion-sentinel.pid", []byte("123\n"))
			r.age("j1")
		}},
		{"pane-live", func(r *ttlRig) {
			r.panes = `{"result":{"panes":[{"pane_id":"w:j1","tab_id":"w:t1"}]}}`
		}},
		{"pane-unreadable", func(r *ttlRig) { r.paneRC = 1 }},
		{"hk-not-terminal", func(r *ttlRig) { r.store.records["j1"]["state"] = "escalated" }},
		{"hk-unreadable", func(r *ttlRig) { r.store.getErr = errHKUnreadable }},
		{"hk-unreadable", func(r *ttlRig) { // behind a waived reason, hk cannot read a report
			r.write("j1", "report-r2.md", []byte("second round\n"))
			r.age("j1")
			r.hk.Handle(hkFails("GET /v1/documents/reports", http.StatusInternalServerError, `{"error":"boom"}`))
		}},
		{"hub-close-open", func(r *ttlRig) {
			job, err := r.a.job("j1")
			if err != nil {
				r.t.Fatal(err)
			}
			attempt := ""
			for _, ev := range job.Events {
				if ev.Kind == "job.spawned" {
					attempt = ev.name
				}
			}
			if err := r.a.recordHubCloseIntent(context.Background(), "j1", HubCloseIntent{RequestID: "close-request", Attempt: attempt, Pane: "w:j1", Label: "j1", EndReason: hubCloseReason}); err != nil {
				r.t.Fatal(err)
			}
			r.age("j1")
		}},
		{"failure-refresh-pending", func(r *ttlRig) {
			if err := savePendingFailureRefreshHold(r.a.Jobs, "j1"); err != nil {
				r.t.Fatal(err)
			}
		}},
		{"failure-refresh-pending", func(r *ttlRig) { // the hold is seen beside an unreadable ledger
			if err := savePendingFailureRefreshHold(r.a.Jobs, "j1"); err != nil {
				r.t.Fatal(err)
			}
			r.write("j1", "events/9999-job.note.json", []byte("{not json"))
			r.age("j1")
		}},
		{"credit-publication-pending", func(r *ttlRig) {
			putEvent(r.t, r.a, "j1", "job.credit_rejection", map[string]any{"at": "2026-01-01T00:00:00Z", "pool": "codex"})
			r.age("j1")
		}},
		{"unreadable", func(r *ttlRig) {
			if os.Geteuid() == 0 {
				r.t.Skip("root reads a mode 000 directory")
			}
			locked := filepath.Join(r.dir("j1"), "evidence", "closed")
			if err := os.Mkdir(locked, 0); err != nil {
				r.t.Fatal(err)
			}
			r.t.Cleanup(func() { _ = os.Chmod(locked, 0700) })
		}},
		{"locked", func(r *ttlRig) {
			unlock, err := TryLockJobOperation(r.dir("j1"))
			if err != nil {
				r.t.Fatal(err)
			}
			r.t.Cleanup(unlock)
			r.age("j1")
		}},
		{"lock-unavailable", func(r *ttlRig) {
			if err := os.Symlink("brief.md", filepath.Join(r.dir("j1"), jobDirLock)); err != nil {
				r.t.Fatal(err)
			}
			r.now = time.Now().Add(73 * time.Hour) // the link's mtime is the wall clock's
		}},
	}
	for _, c := range cases {
		t.Run(c.reason, func(t *testing.T) {
			r := newTTLRig(t)
			evidence(r)
			c.break_(r)
			// The walk of tree cannot enter a mode 000 directory.
			if c.reason == "unreadable" {
				out, code := r.dispose(planArgs("j1")...)
				if code != exitStateConflict || planLine.MatchString(out) || !strings.Contains(out, "reason=unreadable") || r.puts() != 0 || !r.exists("j1") {
					t.Fatalf("plan exit=%d:\n%s", code, out)
				}
				return
			}
			wantRefused(t, r, "j1", c.reason)
			// Neither does an apply with a made-up id delete.
			if out, code := r.apply("0123456789abcdef", "j1"); code != exitStateConflict || !r.exists("j1") || r.puts() != 0 {
				t.Fatalf("apply of a refused folder exit=%d:\n%s", code, out)
			}
		})
	}
}

func TestJobDirDisposeNeverWaivedSubmitterAndNameReasons(t *testing.T) {
	t.Run("spawn-status-unreadable", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedSubmission("s1")
		wantRefused(t, r, "s1", "spawn-status-unreadable")
	})
	t.Run("not-found", func(t *testing.T) {
		r := newTTLRig(t)
		wantRefused(t, r, "absent", "not-found")
		r.write("x", "f", []byte("x"))
		if err := os.WriteFile(filepath.Join(r.a.Jobs, "a-file"), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		wantRefused(t, r, "a-file", "not-found")
	})
	t.Run("tombstone", func(t *testing.T) {
		r := newTTLRig(t)
		r.write(".expiring-j1-5", "report.md", []byte("x"))
		r.age(".expiring-j1-5")
		wantRefused(t, r, ".expiring-j1-5", "tombstone", "--no-owner")
	})
}

// Acceptance 2: relay reasons and a reason this command has never heard of.
func TestJobDirDisposeRelayAndUnknownReasonsRefuse(t *testing.T) {
	cases := []struct {
		reason string
		set    func(d *jobDirDisposer)
	}{
		{"relay-owed", func(d *jobDirDisposer) {
			d.gate.RelayOwed = func(context.Context, string) (bool, error) { return true, nil }
		}},
		{"relay-unreadable", func(d *jobDirDisposer) {
			d.gate.RelayOwed = func(context.Context, string) (bool, error) { return false, errors.New("outbox") }
		}},
		{"a-reason-added-later", func(d *jobDirDisposer) {
			d.judged = func(_ string, v jobDirVerdict) jobDirVerdict {
				v.remove, v.reason = false, "a-reason-added-later"
				return v
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.reason, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
			r.now = r.base.Add(73 * time.Hour)
			req, err := parseJobDirDispose(planArgs("j1"))
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			r.a.Out = &out
			d := &jobDirDisposer{a: r.a, req: req}
			c.set(d)
			err = d.run(context.Background())
			if exitCodeOf(err) != exitStateConflict || planLine.MatchString(out.String()) || !strings.Contains(out.String(), "reason="+c.reason) {
				t.Fatalf("plan error %v:\n%s", err, out.String())
			}
			if r.puts() != 0 || !r.exists("j1") {
				t.Fatal("a refused plan wrote or deleted")
			}
		})
	}
}

// Acceptance 3: a waiver removes one reason and the gate goes on.
func TestJobDirDisposeGoesOnToLaterConditions(t *testing.T) {
	noPane := map[string]any{"herdr_session": "default"}
	t.Run("two waivable reasons are both listed", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedSpawned("j1", noPane)
		r.noArtifactRecord()
		r.write("j1", "evidence/run.log", []byte("log\n"))
		r.write("j1", "findings.json", []byte(`{}`))
		r.age("j1")
		out, _ := r.planOf("j1")
		if !strings.Contains(out, "waived=pane-unknown,result-unconfirmed,evidence-unconfirmed ") {
			t.Fatalf("plan:\n%s", out)
		}
	})
	t.Run("evidence and a live pane", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
		r.agents = `{"result":{"agents":[{"pane_id":"w:j1","tab_id":"w:t1","name":"j1","agent_status":"idle"}]}}`
		wantRefused(t, r, "j1", "pane-live")
	})
	t.Run("no pane on record and a job that is not terminal", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedSpawned("j1", noPane)
		r.store.records["j1"]["state"] = "spawned"
		wantRefused(t, r, "j1", "hk-not-terminal")
	})
	t.Run("no session and the named pane is live in this host's", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedSpawned("j1", map[string]any{"pane_id": "w:j1", "label": "j1"})
		r.panes = `{"result":{"panes":[{"pane_id":"w:other","tab_id":"w:t1","label":"j1"}]}}`
		wantRefused(t, r, "j1", "pane-live")
	})
	t.Run("unreadable ledger and a record that is not terminal", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedJob("j1")
		r.write("j1", "events/9999-job.note.json", []byte("{not json"))
		r.age("j1")
		r.store.records["j1"]["state"] = "claimed"
		wantRefused(t, r, "j1", "hk-not-terminal")
	})
	t.Run("unreadable ledger and a live pane on the record", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedJob("j1")
		r.write("j1", "events/9999-job.note.json", []byte("{not json"))
		r.age("j1")
		r.store.records["j1"]["pane_id"] = "w:j1"
		r.panes = `{"result":{"panes":[{"pane_id":"w:j1","tab_id":"w:t1"}]}}`
		wantRefused(t, r, "j1", "pane-live")
	})
	t.Run("an invalid name still waits out the age and the watcher", func(t *testing.T) {
		r := newTTLRig(t)
		r.write("lead notes", "notes.md", []byte("scratch\n"))
		r.age("lead notes")
		r.now = r.base.Add(time.Hour)
		wantRefused(t, r, "lead notes", "too-young", "--no-owner")
		r.now = r.base.Add(73 * time.Hour)
		r.write("lead notes", "completion-sentinel.pid", []byte("1\n"))
		r.age("lead notes")
		wantRefused(t, r, "lead notes", "watcher-active", "--no-owner")
	})
}

// A never-waived condition the ledger holds still keeps the folder when one of
// its event files cannot be read.
func TestJobDirDisposeUnreadLedgerKeepsWhatItShows(t *testing.T) {
	broken := func(r *ttlRig) {
		r.write("j1", "events/9999-job.note.json", []byte("{not json"))
		r.age("j1")
	}
	cases := []struct {
		name, reason string
		add          func(r *ttlRig)
	}{
		{"the spawned pane is live", "pane-live", func(r *ttlRig) {
			r.panes = `{"result":{"panes":[{"pane_id":"w:j1","tab_id":"w:t1"}]}}`
		}},
		{"the panes cannot be listed", "pane-unreadable", func(r *ttlRig) { r.paneRC = 1 }},
		{"a credit rejection not yet published", "credit-publication-pending", func(r *ttlRig) {
			putEvent(r.t, r.a, "j1", "job.credit_rejection", map[string]any{"at": "2026-01-01T00:00:00Z", "pool": "codex"})
		}},
		{"an open hub close", "hub-close-open", func(r *ttlRig) {
			job, err := r.a.job("j1")
			if err != nil {
				r.t.Fatal(err)
			}
			attempt := ""
			for _, ev := range job.Events {
				if ev.Kind == "job.spawned" {
					attempt = ev.name
				}
			}
			if err := r.a.recordHubCloseIntent(context.Background(), "j1", HubCloseIntent{RequestID: "close-request", Attempt: attempt, Pane: "w:j1", Label: "j1", EndReason: hubCloseReason}); err != nil {
				r.t.Fatal(err)
			}
		}},
		{"a saved failure report", "failure-refresh-pending", func(r *ttlRig) {
			if err := os.WriteFile(filepath.Join(r.a.Jobs, pendingFailurePrefix+"j1"), []byte(`{}`), 0600); err != nil {
				r.t.Fatal(err)
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			c.add(r)
			broken(r)
			wantRefused(t, r, "j1", c.reason)
		})
	}
}

// A folder the gate would delete anyway is listed as confirmed and may be in
// the plan beside others.
func TestJobDirDisposeListsConfirmedFolders(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	r.seedJob("j2")
	out, id := r.planOf("j2,j1")
	lines := strings.Split(out, "\n")
	if !strings.HasPrefix(lines[0], "job=j1 action=dispose waived=evidence-unconfirmed files=") || !strings.HasPrefix(lines[1], "job=j2 action=confirmed waived=- files=") {
		t.Fatalf("plan:\n%s", out)
	}
	for _, field := range []string{" bytes=", " newest=2026-01-01T00:00:00Z ", " owner=owner"} {
		if !strings.Contains(lines[1], field) {
			t.Fatalf("line %q lacks %q", lines[1], field)
		}
	}
	if !strings.Contains(out, "total folders=2 files=") {
		t.Fatalf("plan lacks a total:\n%s", out)
	}
	if out, code := r.apply(id, "j1,j2"); code != 0 || r.exists("j1") || r.exists("j2") {
		t.Fatalf("apply exit=%d:\n%s", code, out)
	}
}

// Acceptance 4: what is deleted is what the plan showed.
func TestJobDirDisposeChangeAfterThePlan(t *testing.T) {
	changes := disposeChanges()
	for _, c := range changes {
		t.Run(c.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedEvidence("j1", map[string]string{"a.log": "aaa", "b.log": "bbbbb"})
			_, id := r.planOf("j1")
			c.change(r)
			out, code := r.apply(id, "j1")
			if code != exitStateConflict || !r.exists("j1") || r.puts() != 0 || len(r.events) != 0 {
				t.Fatalf("apply after %s exit=%d:\n%s", c.name, code, out)
			}
			if _, now := r.planOf("j1"); now == id {
				t.Fatalf("the plan id did not change after %s", c.name)
			}
		})
	}
}

func TestJobDirDisposeChangeDuringApply(t *testing.T) {
	hooks := map[string]func(*jobDirDisposer, func()){
		"before the re-check": func(d *jobDirDisposer, change func()) { d.gate.beforeRecheck = func(string) { change() } },
		"before the rename":   func(d *jobDirDisposer, change func()) { d.gate.beforeRename = func(string) { change() } },
	}
	for when, hook := range hooks {
		for _, c := range disposeChanges() {
			t.Run(when+"/"+c.name, func(t *testing.T) {
				r := newTTLRig(t)
				r.seedEvidence("j1", map[string]string{"a.log": "aaa", "b.log": "bbbbb"})
				_, id := r.planOf("j1")
				req, err := parseJobDirDispose(planArgs("j1", "--apply", "--plan", id))
				if err != nil {
					t.Fatal(err)
				}
				var out bytes.Buffer
				r.a.Out = &out
				d := &jobDirDisposer{a: r.a, req: req}
				hook(d, func() { c.change(r) })
				err = d.run(context.Background())
				if exitCodeOf(err) != exitStateConflict || !strings.Contains(out.String(), "job=j1 outcome=changed-during-pass\n") || !r.exists("j1") {
					t.Fatalf("error %v:\n%s", err, out.String())
				}
				if got := r.record(id).Rows[0].Outcome; got != "changed-during-pass" || len(r.events) != 0 {
					t.Fatalf("outcome %q, events %+v", got, r.events)
				}
			})
		}
	}
}

// disposeChanges are changes of a planned folder that leave the gate's waived
// reasons as they were: each mtime stays older than the TTL.
func disposeChanges() []struct {
	name   string
	change func(r *ttlRig)
} {
	stamp := func(r *ttlRig, at time.Time, names ...string) {
		for _, name := range names {
			if err := os.Chtimes(filepath.Join(r.dir("j1"), name), at, at); err != nil {
				r.t.Fatal(err)
			}
		}
	}
	return []struct {
		name   string
		change func(r *ttlRig)
	}{
		{"a file added", func(r *ttlRig) {
			r.write("j1", "evidence/new.log", []byte("new"))
			stamp(r, r.base, "evidence/new.log", "evidence")
		}},
		{"a file removed", func(r *ttlRig) {
			if err := os.Remove(filepath.Join(r.dir("j1"), "evidence/b.log")); err != nil {
				r.t.Fatal(err)
			}
			stamp(r, r.base, "evidence")
		}},
		{"a file resized", func(r *ttlRig) {
			r.write("j1", "evidence/a.log", []byte("aaaaaaaa"))
			stamp(r, r.base, "evidence/a.log")
		}},
		{"two files trading sizes", func(r *ttlRig) {
			r.write("j1", "evidence/a.log", []byte("aaaaa"))
			r.write("j1", "evidence/b.log", []byte("bbb"))
			stamp(r, r.base, "evidence/a.log", "evidence/b.log")
		}},
		{"a file touched", func(r *ttlRig) { stamp(r, r.base.Add(30*time.Minute), "evidence/a.log") }},
	}
}

// Acceptance 5: nothing is deleted before hk holds the record.
func TestJobDirDisposeRecordFailureDeletesNothing(t *testing.T) {
	disposal := func(req hkRequest) bool {
		return strings.HasPrefix(req.Path, "/v1/documents/ops%2Fjob-dir-disposals") || strings.HasPrefix(req.Path, "/v1/documents/ops/job-dir-disposals")
	}
	answer := func(method string, status int, body string) func(hkRequest) (int, string, bool) {
		return func(req hkRequest) (int, string, bool) {
			return status, body, req.Method == method && disposal(req)
		}
	}
	cases := map[string]func(r *ttlRig){
		"refused": func(r *ttlRig) {
			r.hk.Handle(answer(http.MethodPut, http.StatusBadRequest, `{"error":"invalid_context","reason":"secret_like_content"}`))
		},
		"timed out": func(r *ttlRig) {
			previous := hkCallTimeout
			hkCallTimeout = 200 * time.Millisecond
			r.t.Cleanup(func() { hkCallTimeout = previous })
			r.hk.Handle(func(req hkRequest) (int, string, bool) {
				if req.Method != http.MethodPut || !disposal(req) {
					return 0, "", false
				}
				time.Sleep(time.Second) // simulated latency past the call bound
				return http.StatusOK, `{}`, true
			})
		},
		"answered success without holding it": func(r *ttlRig) {
			r.hk.Handle(answer(http.MethodPut, http.StatusOK, `{"document":{"key":"k"},"changed":true}`))
		},
		"holds other bytes": func(r *ttlRig) {
			r.hk.Handle(func(req hkRequest) (int, string, bool) {
				key, _ := strings.CutPrefix(req.Path, "/v1/documents/")
				key = strings.ReplaceAll(key, "%2F", "/")
				body, _ := json.Marshal(map[string]any{"key": key, "kind": "note", "body": `{"v":1}`})
				return http.StatusOK, string(body), req.Method == http.MethodGet && disposal(req)
			})
		},
		"unreadable": func(r *ttlRig) {
			r.hk.Handle(answer(http.MethodGet, http.StatusInternalServerError, `{"error":"boom"}`))
		},
	}
	for name, fail := range cases {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
			_, id := r.planOf("j1")
			fail(r)
			before := tree(t, r.dir("j1"))
			out, code := r.apply(id, "j1")
			if code != exitFailure || !strings.Contains(out, "nothing deleted") {
				t.Fatalf("apply exit=%d:\n%s", code, out)
			}
			if !r.exists("j1") || tree(t, r.dir("j1")) != before || len(r.events) != 0 || strings.Contains(out, "outcome=") {
				t.Fatalf("something was deleted:\n%s", out)
			}
		})
	}
}

// hk holds no record of a spawn that has not started yet. A disposal keeps such
// a folder whatever else it would waive, however the folder is judged; the TTL
// pass keeps it as before.
func TestJobDirDisposeSpawnUnderWay(t *testing.T) {
	// The four ways a folder with a submission receipt is judged.
	shapes := map[string]func(r *ttlRig){
		"submitter side": func(r *ttlRig) { r.seedSubmission("s1") },
		"unreadable submission": func(r *ttlRig) { // a flag this binary does not know
			r.seedSubmission("s1", "--a-newer-flag", "x")
		},
		"submission naming another job": func(r *ttlRig) { r.seedSubmission("s1", "--job", "another") },
		"events beside the submission": func(r *ttlRig) {
			r.seedSubmission("s1")
			putEvent(r.t, r.a, "s1", "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "role": "implementer"})
			r.age("s1")
		},
	}
	judgedAs := map[string]string{
		"submitter side":                "hk-missing",
		"unreadable submission":         "submission-unreadable,hk-missing,pane-unknown",
		"submission naming another job": "submission-mismatch,hk-missing,pane-unknown",
		"events beside the submission":  "pane-unknown,hk-missing",
	}
	// Every state but an ended or a landed one is under way.
	underWay := []string{"accepted", "waiting", "pending", "parked", "bound", "launching", "dispatching", "reconciling", "retryable", "deadline_exceeded", "a-state-added-later"}
	for shape, seed := range shapes {
		t.Run(shape, func(t *testing.T) {
			r := newTTLRig(t)
			hub := &ttlHub{}
			r.a.Hub = hub
			seed(r)
			for _, state := range underWay {
				hub.status = state
				out := wantRefused(t, r, "s1", "spawn-pending")
				if out, code := r.apply("0123456789abcdef", "s1"); code != exitStateConflict || !r.exists("s1") || r.puts() != 0 {
					t.Fatalf("apply with the spawn %s exit=%d:\n%s", state, code, out)
				}
				if !slices.Contains(hub.asked, "0f8fad5b-d9cb-469f-a165-70867728950e") {
					t.Fatalf("the receipt's request was not asked for:\n%s", out)
				}
			}
			hub.err = errors.New("hub down")
			wantRefused(t, r, "s1", "spawn-status-unreadable")
			hub.err = nil
			// A landed spawn: the missing record is waivable again, beside
			// the reason that shows how this folder is judged.
			hub.status = "succeeded"
			if out, _ := r.planOf("s1"); !strings.Contains(out, "waived="+judgedAs[shape]+" ") {
				t.Fatalf("plan lacks waived=%s:\n%s", judgedAs[shape], out)
			}
			for _, state := range []string{"landed", "failed", "refused", "given_up", "cancelled", "lost", "replaced"} {
				hub.status = state
				r.planOf("s1")
			}
		})
	}
	// A spawn back under way between the plan and the delete keeps the folder.
	t.Run("under way again at the re-check", func(t *testing.T) {
		r := newTTLRig(t)
		hub := &ttlHub{status: "succeeded"}
		r.a.Hub = hub
		r.seedSubmission("s1")
		out, id := r.planOf("s1")
		if !strings.Contains(out, "waived=hk-missing ") {
			t.Fatalf("plan:\n%s", out)
		}
		req, err := parseJobDirDispose(planArgs("s1", "--apply", "--plan", id))
		if err != nil {
			t.Fatal(err)
		}
		var applied bytes.Buffer
		r.a.Out = &applied
		d := &jobDirDisposer{a: r.a, req: req}
		d.gate.beforeRecheck = func(string) { hub.status = "dispatching" }
		err = d.run(context.Background())
		if exitCodeOf(err) != exitStateConflict || !r.exists("s1") || !strings.Contains(applied.String(), "job=s1 outcome=spawn-pending\n") {
			t.Fatalf("error %v:\n%s", err, applied.String())
		}
	})
	t.Run("a receipt over the submission reader's bound", func(t *testing.T) {
		r := newTTLRig(t)
		r.a.Hub = &ttlHub{status: "waiting"}
		raw, _ := json.Marshal(Submission{RequestID: "0f8fad5b-d9cb-469f-a165-70867728950e", Args: []string{"--job", "s1", "--owner", "owner"}, Brief: strings.Repeat("b", 1<<20)})
		r.write("s1", "submission.json", raw)
		r.age("s1")
		wantRefused(t, r, "s1", "spawn-pending")
	})
}

// A receipt that is there and cannot be read may name a spawn under way: with
// no hk record it keeps the folder. With a record, the folder is disposed of as
// the leftover the contract makes it.
func TestJobDirDisposeUnreadableReceipt(t *testing.T) {
	receipts := map[string]func(r *ttlRig){
		"not JSON":           func(r *ttlRig) { r.write("s1", "submission.json", []byte("{not json")) },
		"a wrong field type": func(r *ttlRig) { r.write("s1", "submission.json", []byte(`{"request_id":7}`)) },
		"a directory":        func(r *ttlRig) { r.write("s1", "submission.json/part", []byte("x\n")) },
		"over the bound": func(r *ttlRig) {
			raw, _ := json.Marshal(Submission{RequestID: "0f8fad5b-d9cb-469f-a165-70867728950e", Brief: strings.Repeat("b", jobDirRecordFileBytes)})
			r.write("s1", "submission.json", raw)
		},
		"not JSON beside events": func(r *ttlRig) {
			putEvent(r.t, r.a, "s1", "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "role": "implementer"})
			r.write("s1", "submission.json", []byte("{not json"))
		},
	}
	for name, seed := range receipts {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			seed(r)
			r.age("s1")
			wantRefused(t, r, "s1", "spawn-status-unreadable", "--no-owner")
			if out, code := r.apply("0123456789abcdef", "s1", "--no-owner"); code != exitStateConflict || !r.exists("s1") || r.puts() != 0 {
				t.Fatalf("apply exit=%d:\n%s", code, out)
			}
			r.store.records["s1"] = map[string]any{"job_id": "s1", "state": "completed"}
			r.planOf("s1", "--no-owner")
		})
	}
}

// What can be read of a ledger or submission a disposal passes over still
// counts: the reports it names are judged, and its event times age the folder.
func TestJobDirDisposeCountsWhatItCanRead(t *testing.T) {
	const name = "summary.txt" // no report*.md, so only a record names it
	completion := func(r *ttlRig, payload map[string]any) {
		putEvent(r.t, r.a, "j1", "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "role": "implementer"})
		putEvent(r.t, r.a, "j1", "job.spawned", map[string]any{"pane_id": "w:j1", "herdr_session": "default", "label": "j1", "cwd": r.dir("j1")})
		putEvent(r.t, r.a, "j1", "job.completed", payload)
		r.write("j1", "events/9999-job.note.json", []byte("{not json"))
	}
	reports := []struct {
		shape, id string
		seed      func(r *ttlRig)
	}{
		{"events-unreadable", "j1", func(r *ttlRig) { completion(r, map[string]any{"report": filepath.Join(r.dir("j1"), name)}) }},
		{"events-unreadable, relative to the spawn's directory", "j1", func(r *ttlRig) { completion(r, map[string]any{"report": name}) }},
		{"submission-unreadable", "s1", func(r *ttlRig) {
			r.seedSubmission("s1", "--a-newer-flag", "x", "--report", filepath.Join(r.dir("s1"), name))
		}},
		{"submission-unreadable, relative to the jobs root", "s1", func(r *ttlRig) {
			r.seedSubmission("s1", "--a-newer-flag", "x", "--report-relative=s1/"+name)
		}},
		{"submission-mismatch", "s1", func(r *ttlRig) {
			r.seedSubmission("s1", "--job", "another", "--report-relative", "s1/"+name)
		}},
	}
	for _, c := range reports {
		t.Run("report named: "+c.shape, func(t *testing.T) {
			r := newTTLRig(t)
			c.seed(r)
			r.write(c.id, name, []byte("the outcome\n"))
			r.age(c.id)
			r.store.records[c.id] = map[string]any{"job_id": c.id, "state": "completed"}
			if out, _ := r.planOf(c.id); !strings.Contains(out, "report-unconfirmed") {
				t.Fatalf("the plan does not name the unconfirmed report:\n%s", out)
			}
			r.hk.Handle(hkFails("GET /v1/documents/reports", http.StatusInternalServerError, `{"error":"boom"}`))
			wantRefused(t, r, c.id, "hk-unreadable")
		})
	}
	// The rig's plan runs 73 h after its base, so these events are an hour old
	// while every file is older than the floor.
	for _, stamp := range []string{"created_at", "ts"} {
		t.Run("recent event: "+stamp, func(t *testing.T) {
			r := newTTLRig(t)
			at := r.base.Add(72 * time.Hour).Format(time.RFC3339Nano)
			r.write("j1", "events/0001-job.note.json", []byte(`{"kind":"job.note","`+stamp+`":"`+at+`","payload":{"owner_lane":"owner"}}`))
			r.write("j1", "events/9999-job.note.json", []byte("{not json"))
			r.age("j1")
			r.store.records["j1"] = map[string]any{"job_id": "j1", "state": "completed"}
			wantRefused(t, r, "j1", "too-young", "--no-owner")
			r.now = r.base.Add(145 * time.Hour)
			r.planOf("j1", "--no-owner")
		})
	}
}

// The spawn event may be the unreadable one, so an intent that nothing cancels
// or supersedes holds the folder even when no readable event names its attempt.
func TestJobDirDisposeHubCloseWithoutItsSpawn(t *testing.T) {
	intent := map[string]any{"request_id": "close-request", "attempt": "0001-job.spawned.json", "pane_id": "w:j1", "label": "j1", "end_reason": hubCloseReason}
	seed := func(r *ttlRig) {
		putEvent(r.t, r.a, "j1", "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "role": "implementer"})
		r.write("j1", "events/0001-job.spawned.json", []byte("{not json"))
		putEvent(r.t, r.a, "j1", hubCloseIntentKind, intent)
		r.store.records["j1"] = map[string]any{"job_id": "j1", "state": "completed"}
	}
	t.Run("open", func(t *testing.T) {
		r := newTTLRig(t)
		seed(r)
		r.age("j1")
		wantRefused(t, r, "j1", "hub-close-open")
	})
	for name, after := range map[string]struct {
		kind    string
		payload map[string]any
	}{
		"cancelled":  {hubCloseCancelKind, map[string]any{"request_id": "close-request"}},
		"settled":    {"job.lost", map[string]any{"reason": hubCloseLostReason, "final": true}},
		"superseded": {"job.claim", map[string]any{"owner_lane": "owner", "task_id": "42"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			seed(r)
			putEvent(t, r.a, "j1", after.kind, after.payload)
			r.age("j1")
			r.planOf("j1")
		})
	}
}

// The task of an unread ledger or submission is still where evidence is looked
// up, so hk that cannot be read refuses the folder as it would a read one.
func TestJobDirDisposeUnreadTaskAsksHK(t *testing.T) {
	shapes := map[string]struct {
		id   string
		seed func(r *ttlRig)
	}{
		"events-unreadable": {"j1", func(r *ttlRig) {
			putEvent(r.t, r.a, "j1", "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "role": "implementer"})
			r.write("j1", "events/9999-job.note.json", []byte("{not json"))
		}},
		"submission-unreadable": {"s1", func(r *ttlRig) { r.seedSubmission("s1", "--a-newer-flag", "x") }},
	}
	for name, c := range shapes {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			c.seed(r)
			r.write(c.id, "evidence/run.log", []byte("log\n"))
			r.age(c.id)
			r.noArtifactRecord()
			r.store.records[c.id] = map[string]any{"job_id": c.id, "state": "completed"}
			if out, _ := r.planOf(c.id); !strings.Contains(out, "evidence-unconfirmed") {
				t.Fatalf("plan:\n%s", out)
			}
			r.hk.mu.Lock()
			r.hk.handle = nil
			r.hk.mu.Unlock()
			r.hk.Handle(hkFails("GET /v1/tasks", http.StatusInternalServerError, `{"error":"boom"}`))
			wantRefused(t, r, c.id, "hk-unreadable")
		})
	}
}

// Acceptance 6: a folder with a repository in it is refused.
func TestJobDirDisposeRefusesGit(t *testing.T) {
	bare := func(r *ttlRig, at string) {
		r.write("j1", at+"HEAD", []byte("ref: refs/heads/main\n"))
		r.write("j1", at+"objects/pack/p", []byte("x"))
		r.write("j1", at+"refs/heads/main", []byte("x\n"))
	}
	cases := map[string]func(r *ttlRig){
		"a nested .git directory": func(r *ttlRig) { r.write("j1", "work/tree/.git/HEAD", []byte("ref\n")) },
		"a .git file":             func(r *ttlRig) { r.write("j1", "work/.git", []byte("gitdir: /elsewhere\n")) },
		"an empty .git directory": func(r *ttlRig) {
			if err := os.MkdirAll(filepath.Join(r.dir("j1"), "x", ".git"), 0700); err != nil {
				r.t.Fatal(err)
			}
		},
		"a .GIT directory":         func(r *ttlRig) { r.write("j1", "x/.GIT/config", []byte("x\n")) },
		"a bare repository":        func(r *ttlRig) { bare(r, "mirror/repo.git/") },
		"the folder is a bare one": func(r *ttlRig) { bare(r, "") },
		"a .git symlink to elsewhere": func(r *ttlRig) {
			if err := os.Symlink(r.a.Home, filepath.Join(r.dir("j1"), ".git")); err != nil {
				r.t.Fatal(err)
			}
			r.now = time.Now().Add(73 * time.Hour)
		},
	}
	for name, add := range cases {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
			add(r)
			if !strings.Contains(name, "symlink") {
				r.age("j1")
			}
			wantRefused(t, r, "j1", "holds-git")
		})
	}
	t.Run("HEAD and objects without refs are no repository", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
		r.write("j1", "x/HEAD", []byte("x"))
		r.write("j1", "x/objects/o", []byte("x"))
		r.write("j1", "y/refs/r", []byte("x"))
		r.age("j1")
		r.planOf("j1")
	})
}

// Acceptance 7: the lane disposes of its own folders only, and of an
// ownerless one only when it says so.
func TestJobDirDisposeOwnerRules(t *testing.T) {
	evidence := func(r *ttlRig) { r.seedEvidence("j1", map[string]string{"run.log": "log\n"}) }
	other := []string{"--lane", "other", "--job", "j1", "--note", disposeNote}
	refused := func(t *testing.T, r *ttlRig, args []string, reason string) {
		t.Helper()
		out, code := r.dispose(args...)
		if code != exitStateConflict || planLine.MatchString(out) || !strings.Contains(out, "reason="+reason) || !r.exists("j1") {
			t.Fatalf("plan exit=%d, want %s:\n%s", code, reason, out)
		}
	}
	t.Run("another lane's folder", func(t *testing.T) {
		r := newTTLRig(t)
		evidence(r)
		refused(t, r, other, "owner-mismatch")
		refused(t, r, append(other, "--no-owner"), "owner-mismatch")
	})
	t.Run("another lane's folder with an unreadable ledger", func(t *testing.T) {
		r := newTTLRig(t)
		evidence(r)
		r.write("j1", "events/9999-job.note.json", []byte("{not json"))
		r.age("j1")
		refused(t, r, append(other, "--no-owner"), "owner-mismatch")
	})
	t.Run("a spawn receipt naming another lane", func(t *testing.T) {
		r := newTTLRig(t)
		evidence(r)
		putEvent(t, r.a, "j1", "job.spawned", map[string]any{"pane_id": "w:j1", "herdr_session": "default", "label": "j1", "owner_lane": "other"})
		r.age("j1")
		refused(t, r, planArgs("j1"), "owner-mismatch")
	})
	t.Run("another lane's submission", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedSubmission("j1")
		r.store.records["j1"] = map[string]any{"job_id": "j1", "state": "completed"}
		refused(t, r, other, "owner-mismatch")
	})
	t.Run("an invalid name holding a copy of another lane's submission", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedSubmission("j1 copy")
		out, code := r.dispose("--lane", "other", "--job", "j1 copy", "--note", disposeNote, "--no-owner")
		if code != exitStateConflict || !strings.Contains(out, "reason=owner-mismatch") {
			t.Fatalf("plan exit=%d:\n%s", code, out)
		}
	})
	t.Run("an ownerless folder", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedLeftover("j1")
		refused(t, r, other, "owner-unknown")
		refused(t, r, planArgs("j1"), "owner-unknown")
		if out, code := r.dispose(append(other, "--no-owner")...); code != 0 || !strings.Contains(out, " owner=-") {
			t.Fatalf("plan with --no-owner exit=%d:\n%s", code, out)
		}
	})
}

// Acceptance 8: only a plain directory directly under the jobs root is ever
// read, and nothing outside the root is touched.
func TestJobDirDisposeRefusesOtherNames(t *testing.T) {
	r := newTTLRig(t)
	outside := filepath.Join(r.a.Home, "outside")
	if err := os.MkdirAll(filepath.Join(outside, "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "sub", "keep.txt"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, dot := range []string{".job-ids", ".close-missing", ".hidden"} {
		r.write(dot, "record", []byte("x"))
		r.age(dot)
	}
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	links := map[string]string{"out": outside, "alias": r.dir("j1"), "dangling": filepath.Join(r.a.Home, "nowhere")}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(r.a.Jobs, name)); err != nil {
			t.Fatal(err)
		}
	}
	names := map[string]string{
		".job-ids": "invalid-id", ".close-missing": "invalid-id", ".hidden": "invalid-id",
		"out": "outside-root", "alias": "symlink", "dangling": "symlink",
		"j1/evidence": "invalid-id", "../outside": "invalid-id", outside: "invalid-id", ".": "invalid-id", "..": "invalid-id",
	}
	outsideBefore := tree(t, outside)
	for name, reason := range names {
		t.Run(name, func(t *testing.T) {
			wantRefused(t, r, name, reason, "--no-owner")
			if out, code := r.apply("0123456789abcdef", name, "--no-owner"); code != exitStateConflict {
				t.Fatalf("apply exit=%d:\n%s", code, out)
			}
		})
	}
	// One refused name refuses the whole plan.
	wantRefused(t, r, "j1,..", "invalid-id")
	if tree(t, outside) != outsideBefore {
		t.Fatal("something outside the jobs root changed")
	}
}

// A case-insensitive volume opens a folder under another spelling; only the
// jobs root's own spelling names it.
func TestJobDirDisposeNameIsSpelledAsInTheRoot(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	wantRefused(t, r, "J1", "not-found")

	// Here the folder opens as j1 while the root lists it as J1.
	req, err := parseJobDirDispose(planArgs("j1"))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	r.a.Out = &out
	d := &jobDirDisposer{a: r.a, req: req, names: func(string) ([]string, error) { return []string{"J1"}, nil }}
	err = d.run(context.Background())
	if exitCodeOf(err) != exitStateConflict || !strings.Contains(out.String(), "reason=not-found") || planLine.MatchString(out.String()) {
		t.Fatalf("error %v:\n%s", err, out.String())
	}
}

// Acceptance 9: a symlink inside a disposed folder is unlinked, not followed.
func TestJobDirDisposeUnlinksInnerSymlinks(t *testing.T) {
	r := newTTLRig(t)
	outside := filepath.Join(r.a.Home, "outside")
	if err := os.MkdirAll(outside, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "keep.txt"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	for name, target := range map[string]string{"evidence/dir": outside, "evidence/file": filepath.Join(outside, "keep.txt")} {
		if err := os.Symlink(target, filepath.Join(r.dir("j1"), name)); err != nil {
			t.Fatal(err)
		}
	}
	r.now = time.Now().Add(73 * time.Hour) // a link's mtime is the wall clock's
	before := tree(t, outside)
	_, id := r.planOf("j1")
	if out, code := r.apply(id, "j1"); code != 0 || r.exists("j1") {
		t.Fatalf("apply exit=%d:\n%s", code, out)
	}
	if after := tree(t, outside); after != before {
		t.Fatalf("the link target changed:\n%s\n%s", before, after)
	}
}

// Acceptance 10: the record.
func TestJobDirDisposeRecord(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"big.log": strings.Repeat("x", 1000), "small.log": "x"})
	_, id := r.planOf("j1")
	var started jobDirRecordWire
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		if req.Method == http.MethodPut && strings.Contains(string(req.Body), "started") {
			var doc struct{ Body string }
			_ = json.Unmarshal(req.Body, &doc)
			_ = json.Unmarshal([]byte(doc.Body), &started)
		}
		return 0, "", false
	})
	if out, code := r.apply(id, "j1"); code != 0 || !strings.Contains(out, "record=ops/job-dir-disposals/test-host/"+id+"\n") {
		t.Fatalf("apply exit=%d:\n%s", code, out)
	}
	if started.State != "started" || len(started.Rows) != 1 || started.Rows[0].Outcome != "" {
		t.Fatalf("started record = %+v", started)
	}
	record := r.record(id)
	if record.V != 1 || record.State != "done" || record.Machine != "test-host" || record.Lane != "owner" || record.Note != disposeNote || record.Plan != id || record.At == "" {
		t.Fatalf("record = %+v", record)
	}
	row := record.Rows[0]
	if row.Name != "j1" || row.Owner != "owner" || row.Outcome != "deleted" || row.PathsCut != 0 || row.Files != len(row.Paths) || row.Bytes < 1001 || row.Newest != "2026-01-01T00:00:00Z" || !slices.Equal(row.Waived, []string{"evidence-unconfirmed"}) {
		t.Fatalf("row = %+v", row)
	}
	if row.Paths[0][0] != "evidence/big.log" || row.Paths[0][1] != float64(1000) || row.Paths[len(row.Paths)-1][0] != "evidence/small.log" {
		t.Fatalf("paths = %v, want the largest first", row.Paths)
	}
}

// At most 4,000 paths, shared out from the largest file down across folders,
// and a body under the inline document bound.
func TestJobDirDisposeRecordBounds(t *testing.T) {
	rows := func(folders map[string][]int64, name func(i int) string) []jobDirDisposeRow {
		var out []jobDirDisposeRow
		for _, folder := range []string{"a", "b"} {
			shape := jobDirShape{paths: []string{"dir"}, sizes: []int64{-1}}
			for i, size := range folders[folder] {
				shape.paths = append(shape.paths, name(i))
				shape.sizes = append(shape.sizes, size)
				shape.files++
				shape.bytes += size
			}
			out = append(out, jobDirDisposeRow{name: folder, verdict: jobDirVerdict{shape: shape}})
		}
		return out
	}
	sizes := func(n int, size int64) []int64 {
		out := make([]int64, n)
		for i := range out {
			out[i] = size
		}
		return out
	}
	build := func(t *testing.T, rows []jobDirDisposeRow) (jobDirRecordWire, int) {
		t.Helper()
		record, err := newJobDirRecord("m", "owner", "note", "0123456789abcdef", time.Unix(0, 0), rows)
		if err != nil {
			t.Fatal(err)
		}
		body, err := record.body("done", []string{"credit-publication-pending", "deleted"})
		if err != nil {
			t.Fatal(err)
		}
		var wire jobDirRecordWire
		if err := json.Unmarshal(body, &wire); err != nil {
			t.Fatal(err)
		}
		return wire, len(body)
	}
	t.Run("path count", func(t *testing.T) {
		wire, _ := build(t, rows(map[string][]int64{"a": sizes(3000, 1), "b": sizes(3000, 2)}, func(i int) string { return fmt.Sprintf("f%d", i) }))
		if len(wire.Rows[0].Paths) != 1000 || wire.Rows[0].PathsCut != 2000 || len(wire.Rows[1].Paths) != 3000 || wire.Rows[1].PathsCut != 0 {
			t.Fatalf("a lists %d cut %d, b lists %d cut %d", len(wire.Rows[0].Paths), wire.Rows[0].PathsCut, len(wire.Rows[1].Paths), wire.Rows[1].PathsCut)
		}
	})
	t.Run("body size", func(t *testing.T) {
		long := strings.Repeat("n", 250)
		wire, size := build(t, rows(map[string][]int64{"a": sizes(1000, 1), "b": sizes(3000, 2)}, func(i int) string { return fmt.Sprintf("%s-%d", long, i) }))
		if size >= 512<<10 || size < 500<<10 {
			t.Fatalf("body is %d bytes, want just under 512 KiB", size)
		}
		listed := len(wire.Rows[0].Paths) + len(wire.Rows[1].Paths)
		if wire.Rows[0].PathsCut+wire.Rows[1].PathsCut != 4000-listed || len(wire.Rows[1].Paths) != listed {
			t.Fatalf("listed %d, a %d, b %d: want the larger files first", listed, len(wire.Rows[0].Paths), len(wire.Rows[1].Paths))
		}
	})
}

func TestJobDirDisposeLastWriteFails(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	_, id := r.planOf("j1")
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		return http.StatusServiceUnavailable, `{"error":"down"}`, req.Method == http.MethodPut && strings.Contains(string(req.Body), `\"state\":\"done\"`)
	})
	out, code := r.apply(id, "j1")
	if code != exitFailure || !strings.Contains(out, "job=j1 outcome=deleted\n") || !strings.Contains(out, "was not completed") || r.exists("j1") {
		t.Fatalf("apply exit=%d:\n%s", code, out)
	}
	if record := r.record(id); record.State != "started" {
		t.Fatalf("record state %q", record.State)
	}
	// A run of the same id finds the folder gone and leaves the record.
	puts := r.puts()
	out, code = r.apply(id, "j1")
	if code != exitStateConflict || !strings.Contains(out, "reason=not-found") || r.puts() != puts {
		t.Fatalf("second apply exit=%d, puts %d then %d:\n%s", code, puts, r.puts(), out)
	}
}

// Acceptance 11: one folder kept at the locked re-check does not stop the
// others.
func TestJobDirDisposeOneKeptOneDeleted(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	r.seedJob("j2")
	r.write("j2", "evidence/run.log", []byte("log\n"))
	r.age("j2")
	_, id := r.planOf("j1,j2")
	req, err := parseJobDirDispose(planArgs("j1,j2", "--apply", "--plan", id))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	r.a.Out = &out
	d := &jobDirDisposer{a: r.a, req: req}
	var unlock func()
	d.gate.beforeRecheck = func(job string) {
		if job == "j1" {
			if unlock, err = TryLockJobOperation(r.dir("j1")); err != nil {
				t.Fatal(err)
			}
		}
	}
	err = d.run(context.Background())
	if unlock != nil {
		defer unlock()
	}
	if exitCodeOf(err) != exitStateConflict || !r.exists("j1") || r.exists("j2") {
		t.Fatalf("error %v:\n%s", err, out.String())
	}
	record := r.record(id)
	if record.State != "done" || record.Rows[0].Outcome != "locked" || record.Rows[1].Outcome != "deleted" {
		t.Fatalf("record = %+v", record)
	}
	if !strings.Contains(out.String(), "disposed=1 kept=1 ") || len(r.events) != 1 || r.events[0].Job != "j2" {
		t.Fatalf("events %+v:\n%s", r.events, out.String())
	}
}

// A tombstone that changed and cannot take its name back is left and reported.
func TestJobDirDisposeTombstoneLeft(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	_, id := r.planOf("j1")
	req, err := parseJobDirDispose(planArgs("j1", "--apply", "--plan", id))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	r.a.Out = &out
	d := &jobDirDisposer{a: r.a, req: req}
	var tomb string
	d.gate.afterRename = func(_, at string) {
		tomb = at
		if err := os.WriteFile(filepath.Join(at, "late.txt"), []byte("late"), 0600); err != nil {
			t.Fatal(err)
		}
		r.write("j1", "new.txt", []byte("new"))
	}
	err = d.run(context.Background())
	if exitCodeOf(err) != exitStateConflict || !strings.Contains(out.String(), "job=j1 outcome=tombstone-left\n") {
		t.Fatalf("error %v:\n%s", err, out.String())
	}
	if _, err := os.Stat(filepath.Join(tomb, "late.txt")); err != nil {
		t.Fatalf("the tombstone was deleted: %v", err)
	}
	if got := r.record(id).Rows[0].Outcome; got != "tombstone-left" {
		t.Fatalf("recorded outcome %q", got)
	}
}

// The age floor is [reap] job_dir_ttl, else the 72 h of
// reap --expire-job-dirs.
func TestJobDirDisposeAgeFloor(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	r.now = r.base.Add(25 * time.Hour)
	wantRefused(t, r, "j1", "too-young")
	r.a.Config.Reap = map[string]any{"job_dir_ttl": "24h"}
	r.planOf("j1")
}

// A new reason at the re-check is not waived: only what the plan showed is.
func TestJobDirDisposeRecheckWaivesOnlyPlannedReasons(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	_, id := r.planOf("j1")
	req, err := parseJobDirDispose(planArgs("j1", "--apply", "--plan", id))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	r.a.Out = &out
	d := &jobDirDisposer{a: r.a, req: req}
	d.gate.beforeRecheck = func(string) { delete(r.store.records, "j1") }
	err = d.run(context.Background())
	if exitCodeOf(err) != exitStateConflict || !r.exists("j1") || !strings.Contains(out.String(), "job=j1 outcome=hk-missing\n") {
		t.Fatalf("error %v:\n%s", err, out.String())
	}
}

// Two applies on one host do not run at once.
func TestJobDirDisposeApplyIsAlone(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	_, id := r.planOf("j1")
	held, err := os.Open(r.a.Jobs)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := syscall.Flock(int(held.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	out, code := r.apply(id, "j1")
	if code != exitStateConflict || !strings.Contains(out, "another disposal") || !r.exists("j1") || r.puts() != 0 {
		t.Fatalf("apply exit=%d:\n%s", code, out)
	}
}

// A plan writes nothing, not even the saved failure a pass would drop; the
// apply's re-check drops it as the pass does.
func TestJobDirDisposePlanWritesNothing(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	stale, _ := json.Marshal(deferredFailure{Job: Job{ID: "j1", OwnerEpoch: 9}, Task: "42", Ended: "job.lost"})
	saved := filepath.Join(r.a.Jobs, pendingFailurePrefix+"j1")
	if err := os.WriteFile(saved, stale, 0600); err != nil {
		t.Fatal(err)
	}
	before := tree(t, r.a.Jobs)
	_, id := r.planOf("j1")
	if after := tree(t, r.a.Jobs); after != before || r.puts() != 0 || len(r.events) != 0 {
		t.Fatalf("a plan wrote:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if out, code := r.apply(id, "j1"); code != 0 || r.exists("j1") {
		t.Fatalf("apply exit=%d:\n%s", code, out)
	}
	if _, err := os.Lstat(saved); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the stale saved failure is still there: %v", err)
	}
}

// A folder name too long for a tombstone name still goes, and a name that
// would break a line is quoted.
func TestJobDirDisposeLongAndSpacedNames(t *testing.T) {
	r := newTTLRig(t)
	long := strings.Repeat("회의", 40) // 240 bytes
	r.write(long, "notes.md", []byte("x"))
	r.age(long)
	r.write("two words", "notes.md", []byte("x"))
	r.age("two words")
	out, id := r.planOf(long+",two words", "--no-owner")
	if !strings.Contains(out, `job="two words" action=dispose `) {
		t.Fatalf("plan:\n%s", out)
	}
	if out, code := r.apply(id, long+",two words", "--no-owner"); code != 0 || r.exists(long) || r.exists("two words") {
		t.Fatalf("apply exit=%d:\n%s", code, out)
	}
}

func TestJobDirDisposeJSON(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	decode := func(out string) jobDirPlanWire {
		t.Helper()
		var view jobDirPlanWire
		line, _, _ := strings.Cut(out, "\n")
		if err := json.Unmarshal([]byte(line), &view); err != nil {
			t.Fatalf("output %q: %v", out, err)
		}
		return view
	}
	out, code := r.dispose(planArgs("j1", "--json")...)
	view := decode(out)
	if code != 0 || view.Plan == "" || view.Folders != 1 || view.Rows[0].Action != "dispose" || view.Record != "" || view.RecordCompleted != nil {
		t.Fatalf("plan exit=%d view=%+v", code, view)
	}
	out, code = r.apply(view.Plan, "j1", "--json")
	applied := decode(out)
	if code != 0 || applied.Record != "ops/job-dir-disposals/test-host/"+view.Plan || applied.RecordCompleted == nil || !*applied.RecordCompleted || applied.Rows[0].Outcome != "deleted" {
		t.Fatalf("apply exit=%d view=%+v", code, applied)
	}
	out, code = r.dispose(planArgs("j1", "--json")...)
	refused := decode(out)
	if code != exitStateConflict || refused.Plan != "" || refused.Rows[0].Action != "refused" || refused.Rows[0].Reason != "not-found" || refused.Rows[0].Files != nil {
		t.Fatalf("refused exit=%d view=%+v", code, refused)
	}
}

func TestJobDirDisposeUsage(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
	many := make([]string, 101)
	for i := range many {
		many[i] = fmt.Sprintf("j%d", i)
	}
	cases := map[string][]string{
		"no lane":              {"--job", "j1", "--note", "n"},
		"a lane with a space":  {"--lane", "a b", "--job", "j1", "--note", "n"},
		"no job":               {"--lane", "owner", "--note", "n"},
		"an empty name":        {"--lane", "owner", "--job", "j1,", "--note", "n"},
		"no note":              {"--lane", "owner", "--job", "j1"},
		"a blank note":         {"--lane", "owner", "--job", "j1", "--note", "  "},
		"a note over 500":      {"--lane", "owner", "--job", "j1", "--note", strings.Repeat("n", 501)},
		"a name twice":         planArgs("j1,j1"),
		"101 names":            planArgs(strings.Join(many, ",")),
		"--job twice":          planArgs("j1", "--job", "j2"),
		"--apply without plan": planArgs("j1", "--apply"),
		"--plan without apply": planArgs("j1", "--plan", "0123456789abcdef"),
		"an unknown selector":  planArgs("j1", "--all"),
		"an argument":          planArgs("j1", "extra"),
	}
	before := tree(t, r.a.Jobs)
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			if out, code := r.dispose(args...); code != exitUsage || planLine.MatchString(out) {
				t.Fatalf("exit=%d:\n%s", code, out)
			}
		})
	}
	if tree(t, r.a.Jobs) != before || r.puts() != 0 {
		t.Fatal("a usage error wrote or deleted")
	}
	for _, args := range [][]string{{"job-dirs"}, {"job-dirs", "list"}} {
		if err := r.a.Run(context.Background(), args); exitCodeOf(err) != exitUsage {
			t.Errorf("%v: %v", args, err)
		}
	}
	for _, args := range [][]string{{"job-dirs", "--help"}, {"job-dirs", "dispose", "--help"}} {
		var out bytes.Buffer
		r.a.Out = &out
		if err := r.a.Run(context.Background(), args); err != nil || !strings.Contains(out.String(), "job-dirs dispose --lane") {
			t.Errorf("%v: %v %q", args, err, out.String())
		}
	}
	// 500 bytes and 100 names are within bounds.
	if out, code := r.dispose("--lane", "owner", "--job", "j1", "--note", strings.Repeat("n", 500)); code != 0 {
		t.Fatalf("exit=%d:\n%s", code, out)
	}
}

func TestJobDirDisposeEscapedRecord(t *testing.T) {
	r := newTTLRig(t)
	files := make(map[string]string)
	for i := range 2000 {
		files[fmt.Sprintf("%04d%s", i, strings.Repeat(`a"`, 100))] = "x"
	}
	r.seedEvidence("j1", files)
	_, id := r.planOf("j1")
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		if req.Method == http.MethodPut && strings.Contains(string(req.Body), "started") && !r.exists("j1") {
			t.Error("folder gone before hk accepted started")
		}
		if req.Method == http.MethodPut && len(req.Body) > 528384 {
			return http.StatusRequestEntityTooLarge, "too large", true
		}
		return 0, "", false
	})
	if out, code := r.apply(id, "j1"); code != 0 || r.exists("j1") || r.puts() != 2 {
		t.Fatalf("apply exit=%d: %s", code, out)
	}
	record := r.record(id)
	row := record.Rows[0]
	if record.State != "done" || row.Outcome != "deleted" || row.PathsCut == 0 || len(row.Paths) == 0 {
		t.Fatalf("state=%s outcome=%s listed=%d cut=%d", record.State, row.Outcome, len(row.Paths), row.PathsCut)
	}
}

func TestJobDirDisposeDefaultOwner(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", nil)
	putEvent(t, r.a, "j1", "job.claim", map[string]any{"owner_lane": "default"})
	putEvent(t, r.a, "j1", "job.spawned", map[string]any{"owner_lane": "default"})
	r.age("j1")
	wantRefused(t, r, "j1", "owner-unknown", "--lane", "default")
	wantRefused(t, r, "j1", "owner-unknown")
	_, id := r.planOf("j1", "--no-owner")
	if out, code := r.apply(id, "j1", "--no-owner"); code != 0 || r.record(id).Rows[0].Owner != "" {
		t.Fatalf("apply exit=%d: %s", code, out)
	}
}

func TestJobDirDisposeMissingOperation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		age    time.Duration
		status int
		allow  bool
	}{
		{"retired", 32 * 24 * time.Hour, 404, true},
		{"at margin", 31 * 24 * time.Hour, 404, false},
		{"recent", 5 * 24 * time.Hour, 404, false},
		{"undated", 0, 404, false},
		{"server error", 32 * 24 * time.Hour, 500, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedSubmission("s1")
			r.now = r.base.Add(tc.age)
			if tc.age == 0 {
				r.now = r.base.Add(32 * 24 * time.Hour)
				if err := os.Chtimes(filepath.Join(r.dir("s1"), "submission.json"), r.base, time.Unix(0, 0)); err != nil {
					t.Fatal(err)
				}
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				http.Error(w, `{"error":"not_found"}`, tc.status)
			}))
			defer srv.Close()
			r.a.Hub = &hubHTTP{base: srv.URL, token: "fixture", client: srv.Client()}
			if !tc.allow {
				wantRefused(t, r, "s1", "spawn-status-unreadable")
				return
			}
			if out := r.pass(true); !strings.Contains(out, "spawn-status-unreadable") || !r.exists("s1") {
				t.Fatalf("TTL pass: %s", out)
			}
			_, id := r.planOf("s1")
			if out, code := r.apply(id, "s1"); code != 0 || r.exists("s1") {
				t.Fatalf("apply exit=%d: %s", code, out)
			}
		})
	}
	t.Run("timeout", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedSubmission("s1")
		r.now = r.base.Add(32 * 24 * time.Hour)
		r.a.Hub = &ttlHub{err: context.DeadlineExceeded}
		wantRefused(t, r, "s1", "spawn-status-unreadable")
	})
}

func TestJobDirDisposeRetryableExpiry(t *testing.T) {
	for _, tc := range []struct {
		name, expires string
		allow         bool
	}{
		{"expired", "2026-01-04T23:59:59Z", true},
		{"at expiry", "2026-01-05T00:00:00Z", false},
		{"future", "2026-01-05T00:00:01Z", false},
		{"missing", "", false},
		{"invalid", "yesterday", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedSubmission("s1")
			r.now = time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
			hub := &spawnStatusHub{answer: map[string]any{"status": "retryable", "expires_at": tc.expires}}
			app, _ := spawnStatusFixture(t, hub)
			r.a.Hub = app.Hub
			if !tc.allow {
				wantRefused(t, r, "s1", "spawn-pending")
				return
			}
			if out := r.pass(true); !strings.Contains(out, "hk-missing") || !r.exists("s1") {
				t.Fatalf("TTL pass: %s", out)
			}
			_, id := r.planOf("s1")
			if out, code := r.apply(id, "s1"); code != 0 || r.exists("s1") {
				t.Fatalf("apply exit=%d: %s", code, out)
			}
		})
	}
}

func TestJobDirDisposePlanInspectsWatchLock(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", nil)
	name := ".panewire-watch.lock"
	r.write("j1", name, []byte("watch"))
	path := filepath.Join(r.dir("j1"), name)
	if err := os.Chmod(path, 0660); err != nil {
		t.Fatal(err)
	}
	r.age("j1")
	before := tree(t, r.a.Jobs)
	_, id := r.planOf("j1")
	if after := tree(t, r.a.Jobs); after != before {
		t.Fatalf("plan changed files: before %s after %s", before, after)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if !tryLock(f) {
		t.Fatal("cannot hold watch lock")
	}
	wantRefused(t, r, "j1", "watcher-active")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if out, code := r.apply(id, "j1"); code != 0 || r.exists("j1") {
		t.Fatalf("apply exit=%d: %s", code, out)
	}
}

func TestJobDirDisposeLatestReadableOwners(t *testing.T) {
	for _, receipt := range []string{"other", "owner"} {
		t.Run("receipt-"+receipt, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedEvidence("j1", nil)
			putEvent(t, r.a, "j1", "job.spawned", map[string]any{"owner_lane": "owner"})
			putEvent(t, r.a, "j1", "job.reclaim", map[string]any{"owner_lane": "other"})
			putEvent(t, r.a, "j1", "job.spawned", map[string]any{"owner_lane": receipt})
			r.write("j1", "events/9999-job.note.json", []byte("{"))
			r.age("j1")
			wantRefused(t, r, "j1", "owner-mismatch", "--no-owner")
			if receipt != "other" {
				wantRefused(t, r, "j1", "owner-mismatch", "--lane", "other", "--no-owner")
				return
			}
			_, id := r.planOf("j1", "--lane", "other")
			if out, code := r.apply(id, "j1", "--lane", "other"); code != 0 || r.exists("j1") {
				t.Fatalf("apply exit=%d: %s", code, out)
			}
		})
	}
}

func TestJobDirDisposeSurvivingOwner(t *testing.T) {
	for _, kind := range []string{"job.completed", "job.lost", "job.escalate", eventBriefSent, "job.custom_evidence"} {
		t.Run(kind, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedEvidence("j1", nil)
			delete(r.store.records, "j1")
			r.write("j1", "events/0000-job.claim.json", []byte("{"))
			r.write("j1", "events/0001-job.spawned.json", []byte("{"))
			putEvent(t, r.a, "j1", kind, map[string]any{"owner_lane": "other"})
			r.age("j1")
			wantRefused(t, r, "j1", "owner-mismatch", "--no-owner")
			r.planOf("j1", "--lane", "other")
			r.now = r.base
			putEvent(t, r.a, "j1", "job.reclaim", map[string]any{"owner_lane": "owner"})
			r.age("j1")
			r.planOf("j1")
		})
	}
}

func TestJobDirDisposeOwnerlessReclaim(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", nil)
	delete(r.store.records, "j1")
	r.write("j1", "events/0001-job.spawned.json", []byte("{"))
	putEvent(t, r.a, "j1", "job.reclaim", map[string]any{})
	r.write("j1", "events/9999-job.note.json", []byte("{"))
	r.age("j1")
	wantRefused(t, r, "j1", "owner-mismatch", "--lane", "other", "--no-owner")
	r.planOf("j1")

	r.now = r.base
	putEvent(t, r.a, "j1", "job.reclaim", map[string]any{"owner_lane": "default"})
	r.age("j1")
	wantRefused(t, r, "j1", "owner-unknown")
	r.planOf("j1", "--no-owner")
}

func TestJobDirDisposeCorruptReclaim(t *testing.T) {
	r := newTTLRig(t)
	r.seedEvidence("j1", nil)
	putEvent(t, r.a, "j1", "job.spawned", map[string]any{"owner_lane": "owner"})
	r.write("j1", "events/0005-job.reclaim.json", []byte("{"))
	r.write("j1", "events/0006-job.spawned.json", []byte("{"))
	putEvent(t, r.a, "j1", "job.completed", map[string]any{"owner_lane": "other"})
	r.age("j1")
	wantRefused(t, r, "j1", "owner-mismatch")
	wantRefused(t, r, "j1", "owner-mismatch", "--lane", "other", "--no-owner")
}

type disposeReplayHub struct {
	*ttlHub
	entered chan string
	resume  chan struct{}
}

func (h *disposeReplayHub) Submit(ctx context.Context, sub Submission) (Accepted, error) {
	h.entered <- sub.RequestID
	select {
	case <-h.resume:
		return Accepted{}, context.DeadlineExceeded
	case <-ctx.Done():
		return Accepted{}, ctx.Err()
	}
}

// replayFixture saves a request that either expired in retryable or aged
// out of the hub. Use the filesystem clock for the refresh and advance
// only the disposal clock after that.
func replayFixture(t *testing.T, state string) (*ttlRig, *App, Spawn, Submission) {
	t.Helper()
	a, s, _, _ := briefSubmitFixture(t, "brief.md")
	r := newTTLRig(t)
	a.Jobs = r.a.Jobs
	s.Owner = "owner"
	s.Prompt = filepath.Join(r.dir(s.Job), "brief.md")
	r.write(s.Job, "brief.md", []byte("replay me"))
	s.Expires = "90m"
	sub, err := a.PrepareSubmission(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.saveSubmission(sub); err != nil {
		t.Fatal(err)
	}
	r.now = time.Now()
	r.base = r.now.Add(-32 * 24 * time.Hour)
	r.age(s.Job)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if state == "not_found" {
			http.Error(w, `{"error":"not_found"}`, 404)
			return
		}
		fmt.Fprintf(w, `{"status":"retryable","expires_at":%q}`, r.base.Format(time.RFC3339))
	}))
	t.Cleanup(srv.Close)
	r.a.Hub = &hubHTTP{base: srv.URL, token: "fixture", client: srv.Client()}
	return r, a, s, sub
}

func TestJobDirDisposeReplayInFlight(t *testing.T) {
	for _, state := range []string{"retryable", "not_found"} {
		t.Run(state, func(t *testing.T) {
			r, a, s, sub := replayFixture(t, state)
			_, id := r.planOf(s.Job)
			h := &disposeReplayHub{ttlHub: &ttlHub{}, entered: make(chan string, 1), resume: make(chan struct{})}
			a.Hub = h
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- a.SubmitSpawn(ctx, s) }()
			select {
			case got := <-h.entered:
				if got != sub.RequestID {
					t.Fatalf("replay id %s, want %s", got, sub.RequestID)
				}
			case err := <-done:
				t.Fatalf("replay stopped before POST: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("replay never reached hub")
			}
			out, code := r.apply(id, s.Job)
			close(h.resume)
			if err := <-done; err == nil {
				t.Fatal("expected uncertain response")
			}
			if code != exitStateConflict || !strings.Contains(out, "too-young") || !r.exists(s.Job) {
				t.Fatalf("apply during replay exit=%d: %s", code, out)
			}
			wantRefused(t, r, s.Job, "too-young")
			saved, _, err := readSubmissionSpawn(r.dir(s.Job))
			if err != nil || saved.RequestID != sub.RequestID || !r.exists(filepath.Join(s.Job, "brief.md")) {
				t.Fatalf("lost replay evidence: %v", err)
			}

			if state == "not_found" {
				r.now = r.now.Add(5 * 24 * time.Hour)
				wantRefused(t, r, s.Job, "spawn-status-unreadable")
			}
			info, err := os.Stat(filepath.Join(r.dir(s.Job), "submission.json"))
			if err != nil {
				t.Fatal(err)
			}
			r.now = info.ModTime().Add(32 * 24 * time.Hour)
			_, fresh := r.planOf(s.Job)
			if out, code := r.apply(fresh, s.Job); code != 0 || r.exists(s.Job) {
				t.Fatalf("apply after retention exit=%d: %s", code, out)
			}
		})
	}
}

// Pause between saving the receipt and sending by withholding the feature
// probe's response. Expiry's hooks release it on either side of the rename.
func TestJobDirDisposeReplayAtRename(t *testing.T) {
	for _, state := range []string{"retryable", "not_found"} {
		for _, when := range []string{"before", "after"} {
			t.Run(state+"/"+when, func(t *testing.T) {
				r, a, s, sub := replayFixture(t, state)
				_, id := r.planOf(s.Job)
				req, err := parseJobDirDispose(planArgs(s.Job, "--apply", "--plan", id))
				if err != nil {
					t.Fatal(err)
				}
				d := &jobDirDisposer{a: r.a, req: req}
				var out bytes.Buffer
				r.a.Out = &out
				ready, resume := make(chan struct{}, 1), make(chan struct{})
				posted := make(chan string, 1)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if req.Method == http.MethodGet {
						ready <- struct{}{}
						select {
						case <-resume:
							fmt.Fprint(w, `{"features":["spawn_expires_v1"]}`)
						case <-req.Context().Done():
						}
						return
					}
					var got Submission
					if err := json.NewDecoder(req.Body).Decode(&got); err != nil {
						t.Error(err)
					}
					posted <- got.RequestID
					w.WriteHeader(http.StatusAccepted)
					fmt.Fprintf(w, `{"job_id":%q,"request_id":%q,"status":"accepted"}`, s.Job, got.RequestID)
				}))
				defer srv.Close()
				a.Hub = &hubHTTP{base: srv.URL, token: "fixture", client: srv.Client()}
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- a.SubmitSpawn(ctx, s) }()
				select {
				case <-ready:
				case err := <-done:
					t.Fatalf("stopped before feature probe: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				var sentErr error
				send := func() {
					close(resume)
					sentErr = <-done
				}
				if when == "before" {
					d.gate.beforeRename = func(string) { send() }
				} else {
					d.gate.afterRename = func(string, string) { send() }
				}
				err = d.run(ctx)
				if when == "after" {
					if err != nil || ErrorCode(sentErr) != exitStateConflict || len(posted) != 0 || r.exists(s.Job) {
						t.Fatalf("expiry=%v submit=%v POSTs=%d: %s", err, sentErr, len(posted), out.String())
					}
					return
				}
				if sentErr != nil || len(posted) != 1 || <-posted != sub.RequestID {
					t.Fatalf("expected one POST with the saved key before rename: %v", sentErr)
				}
				if exitCodeOf(err) != exitStateConflict || !r.exists(s.Job) || r.record(id).Rows[0].Outcome != "changed-during-pass" {
					t.Fatalf("expiry=%v submit=%v: %s", err, sentErr, out.String())
				}
			})
		}
	}
}

func TestJobDirDisposeRejectedSubmission(t *testing.T) {
	a, s, _, _ := briefSubmitFixture(t, "brief.md")
	r := newTTLRig(t)
	a.Jobs = r.a.Jobs
	s.Owner = "owner"
	s.Prompt = filepath.Join(r.dir(s.Job), "brief.md")
	r.write(s.Job, "brief.md", []byte("rejected brief"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost {
			http.Error(w, `{"error":"task_role_claimed"}`, http.StatusConflict)
			return
		}
		http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
	}))
	defer srv.Close()
	a.Hub = &hubHTTP{base: srv.URL, token: "fixture", client: srv.Client()}
	r.a.Hub = a.Hub
	if err := a.SubmitSpawn(t.Context(), s); ErrorCode(err) != exitDuplicate {
		t.Fatalf("expected a refused POST: %v", err)
	}
	wantRefused(t, r, s.Job, "too-young")
	info, err := os.Stat(filepath.Join(r.dir(s.Job), "submission.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.now = info.ModTime().Add(32 * 24 * time.Hour)
	_, id := r.planOf(s.Job)
	if out, code := r.apply(id, s.Job); code != 0 || r.exists(s.Job) {
		t.Fatalf("apply after 409 and old 404 exit=%d: %s", code, out)
	}
}
