package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// hk 10971: on the node's apply pass, the reports and result files of a job dir
// that passed the earlier gates are uploaded to hk by their exact bytes, then
// the gate judges the dir again. The gate requires what it required before;
// the one new proof is a result file's own document.

func archivePass() *JobDirTTL {
	return &JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true}
}

// run is one pass of p that fails the test on a pass error.
func (r *ttlRig) run(p *JobDirTTL) string {
	r.t.Helper()
	out, err := r.passWith(p)
	if err != nil {
		r.t.Fatal(err)
	}
	return out
}

// putKeys lists the document keys the fake hk got a PUT for, in order.
func putKeys(t *testing.T, hk *spawnHK) []string {
	t.Helper()
	var keys []string
	for _, req := range hk.Requests() {
		if req.Method != http.MethodPut || !strings.HasPrefix(req.Path, "/v1/documents/") {
			continue
		}
		key, err := url.PathUnescape(strings.TrimPrefix(req.Path, "/v1/documents/"))
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	return keys
}

// puts counts every upload the fake hk got: documents and attachments.
func puts(hk *spawnHK) int {
	n := 0
	for _, req := range hk.Requests() {
		if req.Method == http.MethodPut {
			n++
		}
	}
	return n
}

func putsTo(t *testing.T, hk *spawnHK, key string) int {
	t.Helper()
	n := 0
	for _, got := range putKeys(t, hk) {
		if got == key {
			n++
		}
	}
	return n
}

// onPut runs f before the fake hk answers a document PUT whose path holds
// part; f's ok=false lets the fake answer and store as usual.
func onPut(hk *spawnHK, part string, f func(hkRequest) (int, string, bool)) {
	hk.Handle(func(req hkRequest) (int, string, bool) {
		if req.Method == http.MethodPut && strings.HasPrefix(req.Path, "/v1/documents/") && strings.Contains(req.Path, part) {
			return f(req)
		}
		return 0, "", false
	})
}

// swallowPut answers a document PUT as a success without storing anything.
func swallowPut(req hkRequest) (int, string, bool) {
	var doc map[string]any
	_ = json.Unmarshal(req.Body, &doc)
	key, _ := url.PathUnescape(strings.TrimPrefix(req.Path, "/v1/documents/"))
	body, _ := doc["body"].(string)
	out, _ := json.Marshal(map[string]any{"document": map[string]any{"key": key, "sha256": sha([]byte(body))}, "changed": true})
	return http.StatusOK, string(out), true
}

// unconfirmedEvidence gives j1 an evidence file that no artifact record holds.
func (r *ttlRig) unconfirmedEvidence(id string) {
	r.t.Helper()
	r.hk.SetTask("42", hkTaskJSON(42, "merged", "t", "", "proj", "{}"))
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		return http.StatusOK, `{"documents":[]}`, req.Method == http.MethodGet && req.Path == "/v1/documents"
	})
	r.write(id, "evidence/run.log", []byte("log\n"))
	r.age(id)
}

// receipts counts the archive receipts of job id.
func (r *ttlRig) receipts(id string) int {
	r.t.Helper()
	events, err := r.a.events(id)
	if err != nil {
		r.t.Fatal(err)
	}
	n := 0
	for _, ev := range events {
		if ev.Kind == eventReportPublished && boolean(ev.Payload, "archived", false) {
			n++
		}
	}
	return n
}

func (r *ttlRig) wantStored(key string, body []byte) {
	r.t.Helper()
	doc, ok := storedDoc(r.hk, key)
	if !ok || doc["body"] != string(body) {
		r.t.Fatalf("hk document %s = %v (present=%t), want the bytes %q", key, doc, ok, body)
	}
}

func captureSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func logLines(buf *bytes.Buffer, part string) []string {
	var out []string
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, part) {
			out = append(out, l)
		}
	}
	return out
}

// Acceptance 1.
func TestJobDirArchiveUploadsEveryReportAndDeletes_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft, round := []byte("the draft\n"), []byte("round one\n")
	r.write("j1", "report.draft.md", draft)
	r.write("j1", "report-r1.md", round)
	r.age("j1")
	logs := captureSlog(t)

	out := r.run(archivePass())
	wantDelete(t, r, out, "j1", "confirmed")
	r.wantStored(reportDocumentKey("j1", sha(draft)), draft)
	r.wantStored(reportDocumentKey("j1", sha(round)), round)
	r.wantStored(reportDocumentKey("j1", sha([]byte("work done\nREADY: done\n"))), []byte("work done\nREADY: done\n"))
	if got := puts(r.hk); got != 2 {
		t.Fatalf("puts = %d, want 2: the confirmed report.md is not sent again (%v)", got, putKeys(t, r.hk))
	}
	if lines := logLines(logs, "job dir ttl pass"); len(lines) != 1 || !strings.HasSuffix(lines[0], " archived=2") {
		t.Fatalf("pass log lines = %q, want one ending archived=2", lines)
	}
}

// Acceptance 2: the evidence gate is unchanged, but it no longer holds the
// reports back, and it is the reason the dir is kept.
func TestJobDirArchiveEvidenceKeepsTheDirAfterTheUpload_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft, round := []byte("the draft\n"), []byte("round one\n")
	r.write("j1", "report.draft.md", draft)
	r.write("j1", "report-r1.md", round)
	r.unconfirmedEvidence("j1")

	out := r.run(archivePass())
	wantKeep(t, r, out, "j1", "evidence-unconfirmed")
	r.wantStored(reportDocumentKey("j1", sha(draft)), draft)
	r.wantStored(reportDocumentKey("j1", sha(round)), round)
	for _, key := range putKeys(t, r.hk) {
		if !strings.HasPrefix(key, "reports/j1/sha256/") {
			t.Fatalf("uploaded %s: evidence and other files are never uploaded", key)
		}
	}
}

// Acceptance 3.
func TestJobDirArchiveResultFiles_10971(t *testing.T) {
	findings, result := []byte(`{"findings":[]}`), []byte(`{"ok":true}`)
	seed := func(t *testing.T) *ttlRig {
		r := newTTLRig(t)
		r.seedJob("j1")
		r.write("j1", "findings.json", findings)
		r.write("j1", "result.json", result)
		r.age("j1")
		return r
	}
	findingsKey := "reports/j1/files/findings.json/sha256/" + sha(findings) + ".json"
	resultKey := "reports/j1/files/result.json/sha256/" + sha(result) + ".json"

	t.Run("empty record result", func(t *testing.T) {
		r := seed(t)
		out := r.run(archivePass())
		wantDelete(t, r, out, "j1", "confirmed")
		for key, body := range map[string][]byte{findingsKey: findings, resultKey: result} {
			r.wantStored(key, body)
			doc, _ := storedDoc(r.hk, key)
			if doc["kind"] != "report" || doc["job"] != "j1" || doc["task_id"] != float64(42) || doc["origin_class"] != "job" {
				t.Fatalf("document %s = %v, want kind report with the job and task of the publish path", key, doc)
			}
		}
	})
	t.Run("record result", func(t *testing.T) {
		r := seed(t)
		r.store.records["j1"]["result"] = map[string]any{"ok": true}
		out := r.run(archivePass())
		wantDelete(t, r, out, "j1", "confirmed")
		if got := puts(r.hk); got != 0 {
			t.Fatalf("puts = %d, want none: the record result confirms the files", got)
		}
	})
	t.Run("record result beside an unconfirmed report", func(t *testing.T) {
		r := seed(t)
		r.store.records["j1"]["result"] = map[string]any{"ok": true}
		round := []byte("unconfirmed round\n")
		r.write("j1", "report-r1.md", round)
		r.age("j1")
		wantDelete(t, r, r.run(archivePass()), "j1", "confirmed")
		if got := putKeys(t, r.hk); len(got) != 1 || got[0] != reportDocumentKey("j1", sha(round)) {
			t.Fatalf("puts = %v, want only the report", got)
		}
	})
	t.Run("other bytes at the key", func(t *testing.T) {
		r := seed(t)
		r.doc(findingsKey, []byte("other bytes"), "")
		out := r.run(archivePass())
		wantKeep(t, r, out, "j1", "result-unconfirmed")
		if got := putsTo(t, r.hk, findingsKey); got != 0 {
			t.Fatalf("puts to a key holding other bytes = %d, want none", got)
		}
		r.wantStored(findingsKey, []byte("other bytes"))
		r.wantStored(resultKey, result)
	})
	// The gate reads a result document in every pass, uploading or not.
	t.Run("document already in hk, dry run", func(t *testing.T) {
		r := seed(t)
		r.doc(findingsKey, findings, "")
		r.doc(resultKey, result, "")
		out := r.run(&JobDirTTL{TTL: DefaultJobDirTTL})
		if got := line(out, "j1"); !strings.HasPrefix(got, "job=j1 action=delete reason=confirmed ") {
			t.Fatalf("line = %q, want the result documents to confirm the files", got)
		}
	})
	t.Run("hk cannot be read", func(t *testing.T) {
		r := seed(t)
		r.hk.Handle(hkFails("GET /v1/documents/reports%2Fj1%2Ffiles", http.StatusInternalServerError, `{"error":"internal_error"}`))
		out := r.run(archivePass())
		wantKeep(t, r, out, "j1", "hk-unreadable")
		if got := puts(r.hk); got != 0 {
			t.Fatalf("puts = %d, want none while hk cannot be read", got)
		}
	})
}

// Acceptance 4: nothing is sent from a dir an earlier condition keeps.
func TestJobDirArchiveSendsNothingBeforeTheEarlierGates_10971(t *testing.T) {
	cases := []struct {
		name, reason string
		break_       func(r *ttlRig)
	}{
		{"young", "too-young", func(r *ttlRig) { r.now = r.base.Add(71 * time.Hour) }},
		{"watched", "watcher-active", func(r *ttlRig) {
			r.write("j1", "completion-sentinel.pid", []byte("123\n"))
			r.age("j1")
		}},
		{"kept flag", "protected", func(r *ttlRig) {
			putEvent(r.t, r.a, "j1", "job.note", map[string]any{"keep": true})
			r.age("j1")
		}},
		{"live pane", "pane-live", func(r *ttlRig) {
			r.agents = `{"result":{"agents":[{"pane_id":"w:j1","tab_id":"w:t1","name":"j1","agent_status":"idle"}]}}`
		}},
		{"leftover without a pane", "pane-unknown", func(r *ttlRig) {
			if err := os.RemoveAll(filepath.Join(r.dir("j1"), "events")); err != nil {
				r.t.Fatal(err)
			}
		}},
		{"job not ended", "hk-not-terminal", func(r *ttlRig) { r.store.records["j1"]["state"] = "claimed" }},
		{"no record", "hk-missing", func(r *ttlRig) { delete(r.store.records, "j1") }},
		{"not a job", "not-a-job", func(r *ttlRig) {
			if err := os.RemoveAll(filepath.Join(r.dir("j1"), "events")); err != nil {
				r.t.Fatal(err)
			}
			delete(r.store.records, "j1")
		}},
		{"ambiguous report path", "report-path-unreadable", func(r *ttlRig) {
			putEvent(r.t, r.a, "j1", "job.completed", map[string]any{"report": "sub/../x.md"})
			r.age("j1")
		}},
	}
	seed := func(t *testing.T) *ttlRig {
		r := newTTLRig(t)
		r.seedJob("j1")
		r.write("j1", "report-r1.md", []byte("unconfirmed round\n"))
		r.write("j1", "findings.json", []byte(`{"findings":[]}`))
		r.age("j1")
		return r
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := seed(t)
			c.break_(r)
			out := r.run(archivePass())
			wantKeep(t, r, out, "j1", c.reason)
			if got := puts(r.hk); got != 0 {
				t.Fatalf("puts = %d, want none: %v", got, putKeys(t, r.hk))
			}
		})
	}
	// The control: with no condition broken the same dir is uploaded.
	r := seed(t)
	wantDelete(t, r, r.run(archivePass()), "j1", "confirmed")
	if got := puts(r.hk); got != 2 {
		t.Fatalf("control puts = %d, want 2", got)
	}
}

// Acceptance 5.
func TestJobDirArchiveKeepsWhatItCannotConfirm_10971(t *testing.T) {
	t.Run("symlinked report and result", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedJob("j1")
		outside := filepath.Join(r.a.Home, "outside.md")
		if err := os.WriteFile(outside, []byte("not a file of the job\n"), 0600); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"report-r1.md", "findings.json"} {
			if err := os.Symlink(outside, filepath.Join(r.dir("j1"), name)); err != nil {
				t.Fatal(err)
			}
		}
		r.age("j1")
		// age cannot reach a link's own mtime, the wall clock's.
		r.now = time.Now().Add(73 * time.Hour)
		out := r.run(archivePass())
		wantKeep(t, r, out, "j1", "report-unconfirmed")
		if got := puts(r.hk); got != 0 {
			t.Fatalf("puts = %d, want none: a symlink is never followed", got)
		}
	})
	t.Run("over 32 MiB", func(t *testing.T) {
		for _, name := range []string{"report-r1.md", "findings.json"} {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", name, bytes.Repeat([]byte("x"), maxArchivedDraftBytes+1))
			r.age("j1")
			out := r.run(archivePass())
			if got := line(out, "j1"); !strings.HasPrefix(got, "job=j1 action=keep reason=") || !strings.Contains(got, "-unconfirmed ") || !r.exists("j1") {
				t.Fatalf("%s: line = %q, want it kept unconfirmed", name, got)
			}
			if got := puts(r.hk); got != 0 {
				t.Fatalf("%s: puts = %d, want none", name, got)
			}
		}
	})
	t.Run("not UTF-8", func(t *testing.T) {
		for _, name := range []string{"report-r1.md", "findings.json"} {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", name, []byte{0xff, 0xfe, '\n'})
			r.age("j1")
			out := r.run(archivePass())
			if !r.exists("j1") || puts(r.hk) != 0 {
				t.Fatalf("%s: puts=%d, want bytes hk would alter neither sent nor deleted\n%s", name, puts(r.hk), out)
			}
		}
	})
	for _, name := range []string{"report.draft.md", "report-r1.md", "findings.json"} {
		body := []byte("first bytes\n")
		t.Run("changed between read and confirm "+name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", name, body)
			r.age("j1")
			path := filepath.Join(r.dir("j1"), name)
			onPut(r.hk, sha(body), func(hkRequest) (int, string, bool) {
				// Same size and mtime: only the bytes tell.
				if err := os.WriteFile(path, []byte("later bytes\n"), 0600); err != nil {
					t.Error(err)
				}
				if err := os.Chtimes(path, r.base, r.base); err != nil {
					t.Error(err)
				}
				return 0, "", false
			})
			logs := captureSlog(t)
			out := r.run(archivePass())
			if got := line(out, "j1"); !strings.HasPrefix(got, "job=j1 action=keep reason=") || !strings.Contains(got, "-unconfirmed ") || !r.exists("j1") {
				t.Fatalf("line = %q, want it kept unconfirmed", got)
			}
			if got := r.receipts("j1"); got != 0 {
				t.Fatalf("receipts = %d, want none for a changed file", got)
			}
			if lines := logLines(logs, "job dir ttl pass"); len(lines) != 1 || !strings.HasSuffix(lines[0], " archived=0") {
				t.Fatalf("pass log lines = %q, want archived=0", lines)
			}
		})
		t.Run("hk answers success and holds nothing "+name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", name, body)
			r.age("j1")
			onPut(r.hk, sha(body), swallowPut)
			logs := captureSlog(t)
			out := r.run(archivePass())
			if got := line(out, "j1"); !strings.HasPrefix(got, "job=j1 action=keep reason=") || !strings.Contains(got, "-unconfirmed ") || !r.exists("j1") {
				t.Fatalf("line = %q, want it kept unconfirmed", got)
			}
			if puts(r.hk) != 1 || r.receipts("j1") != 0 {
				t.Fatalf("puts=%d receipts=%d, want one put and no receipt", puts(r.hk), r.receipts("j1"))
			}
			if lines := logLines(logs, "job dir ttl pass"); len(lines) != 1 || !strings.HasSuffix(lines[0], " archived=0") {
				t.Fatalf("pass log lines = %q, want archived=0", lines)
			}
		})
	}
}

// A job dir swapped for a symlink while the step runs: no file is read through
// the link.
func TestJobDirArchiveDoesNotReadThroughASwappedDir_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("j1", "report-r1.md", []byte("round one\n"))
	r.write("j1", "report-r2.md", []byte("round two\n"))
	r.age("j1")
	elsewhere := filepath.Join(r.a.Home, "elsewhere")
	if err := os.MkdirAll(elsewhere, 0700); err != nil {
		t.Fatal(err)
	}
	private := []byte("not a file of the job\n")
	if err := os.WriteFile(filepath.Join(elsewhere, "report-r2.md"), private, 0600); err != nil {
		t.Fatal(err)
	}
	swapped := false
	onPut(r.hk, sha([]byte("round one\n")), func(hkRequest) (int, string, bool) {
		swapped = true
		if err := os.Rename(r.dir("j1"), r.dir("j1")+".moved"); err != nil {
			t.Error(err)
		}
		if err := os.Symlink(elsewhere, r.dir("j1")); err != nil {
			t.Error(err)
		}
		return 0, "", false
	})
	r.run(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true, Only: []string{"j1"}})
	if !swapped {
		t.Fatal("the first report was never sent")
	}
	if got := putsTo(t, r.hk, reportDocumentKey("j1", sha(private))); got != 0 {
		t.Fatalf("puts of a file behind the link = %d, want none", got)
	}
}

// A pane that appeared after the scan listed panes: nothing of its job is sent,
// though the scan's list, taken for an earlier dir, does not name it.
func TestJobDirArchiveListsPanesAfreshBeforeSending_10971(t *testing.T) {
	r := newTTLRig(t)
	first, second := []byte("first job's draft\n"), []byte("second job's draft\n")
	for id, body := range map[string][]byte{"j1": first, "j2": second} {
		r.seedJob(id)
		r.write(id, "report.draft.md", body)
		r.age(id)
	}
	onPut(r.hk, sha(first), func(hkRequest) (int, string, bool) {
		r.panes = `{"result":{"panes":[{"pane_id":"w:j2","tab_id":"w:t1","label":"j2"}]}}`
		return 0, "", false
	})
	out := r.run(archivePass())
	wantDelete(t, r, out, "j1", "confirmed")
	wantKeep(t, r, out, "j2", "pane-live")
	if got := putsTo(t, r.hk, reportDocumentKey("j2", sha(second))); got != 0 {
		t.Fatalf("puts of the live job's draft = %d, want none", got)
	}
}

// A dir that changes while an earlier file is being sent sends nothing more.
func TestJobDirArchiveStopsSendingWhenTheDirChanges_10971(t *testing.T) {
	first := []byte("round one\n")
	cases := map[string]func(r *ttlRig){
		"job respawned": func(r *ttlRig) {
			putEvent(r.t, r.a, "j1", "job.spawned", map[string]any{"pane_id": "w:new", "tab_id": "w:t1", "herdr_session": "default", "label": "j1"})
			r.write("j1", "findings.json", []byte(`{"findings":["half`))
		},
		"a later report rewritten": func(r *ttlRig) {
			r.write("j1", "report-r2.md", []byte("round two, being rewritten\n"))
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", "report-r1.md", first)
			r.write("j1", "report-r2.md", []byte("round two\n"))
			r.write("j1", "findings.json", []byte(`{"findings":[]}`))
			r.age("j1")
			onPut(r.hk, sha(first), func(hkRequest) (int, string, bool) {
				change(r)
				return 0, "", false
			})
			out := r.run(archivePass())
			if !r.exists("j1") {
				t.Fatalf("a dir that changed during the step was deleted\n%s", out)
			}
			if got := puts(r.hk); got != 1 {
				t.Fatalf("puts = %d, want only the one in hand: %v", got, putKeys(t, r.hk))
			}
		})
	}
}

// The reader refuses a symlink anywhere in the path, not only as the file.
func TestJobDirArchiveReaderRefusesASymlinkedParent_10971(t *testing.T) {
	r := newTTLRig(t)
	body := []byte("behind a link\n")
	r.write("real", "report.md", body)
	if err := os.Symlink(r.dir("real"), r.dir("link")); err != nil {
		t.Fatal(err)
	}
	if _, err := readArchiveDraft(filepath.Join(r.dir("real"), "report.md"), sha(body)); err != nil {
		t.Fatalf("plain path refused: %v", err)
	}
	if _, err := readArchiveDraft(filepath.Join(r.dir("link"), "report.md"), sha(body)); err == nil {
		t.Fatal("a file read through a symlinked directory")
	}
}

// The locked re-check before a delete reads the bytes again.
func TestJobDirArchiveRecheckReadsTheBytesAgain_10971(t *testing.T) {
	for _, name := range []string{"report-r1.md", "findings.json"} {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", name, []byte("first bytes\n"))
			r.age("j1")
			path := filepath.Join(r.dir("j1"), name)
			p := archivePass()
			p.beforeRecheck = func(string) {
				if err := os.WriteFile(path, []byte("later bytes\n"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(path, r.base, r.base); err != nil {
					t.Fatal(err)
				}
			}
			out := r.run(p)
			if got := line(out, "j1"); !strings.HasPrefix(got, "job=j1 action=keep reason=") || !strings.Contains(got, "-unconfirmed ") || !r.exists("j1") {
				t.Fatalf("line = %q, want the re-check to keep it", got)
			}
		})
	}
}

// Acceptance 6.
func TestJobDirArchiveRefusalIsRememberedAndOnlyIt_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	refused, other := []byte("SENTINEL-CONTENT one\n"), []byte("another round\n")
	findings := []byte(`{"findings":[]}`)
	r.write("j1", "report-r1.md", refused)
	r.write("j1", "report-r2.md", other)
	r.write("j1", "findings.json", findings)
	r.age("j1")
	refusal := func(hkRequest) (int, string, bool) {
		return http.StatusBadRequest, `{"error":"secret_like_content","pattern":"SENTINEL_PATTERN"}`, true
	}
	onPut(r.hk, sha(refused), refusal)
	logs := captureSlog(t)
	p := archivePass()
	var listing JobDirListing
	p.Listing = func(l JobDirListing) { listing = l }

	for pass := 1; pass <= 2; pass++ {
		out := r.run(p)
		wantKeep(t, r, out, "j1", "report-refused")
		if len(listing.Rows) != 1 || listing.Rows[0].Reason != "report-refused" || listing.Reasons["report-refused"].Count != 1 {
			t.Fatalf("pass %d listing = %+v, want the reason after the step", pass, listing)
		}
	}
	if got := putsTo(t, r.hk, reportDocumentKey("j1", sha(refused))); got != 1 {
		t.Fatalf("puts of the refused file = %d, want one in two passes", got)
	}
	r.wantStored(reportDocumentKey("j1", sha(other)), other)
	r.wantStored(jobDirResultKey("j1", "findings.json", sha(findings)), findings)
	warns := logLines(logs, "level=WARN")
	if len(warns) != 1 || !strings.Contains(warns[0], `msg="job dir upload refused" job=j1 file=report-r1.md status=400`) {
		t.Fatalf("warnings = %q, want one for the refused file", warns)
	}
	if strings.Contains(logs.String(), "SENTINEL") || strings.Contains(logs.String(), "secret_like_content") {
		t.Fatalf("the log carries content or hk's message:\n%s", logs.String())
	}

	// A changed file is new bytes: it is sent again.
	changed := []byte("rewritten round\n")
	r.write("j1", "report-r1.md", changed)
	r.age("j1")
	wantDelete(t, r, r.run(p), "j1", "confirmed")
	r.wantStored(reportDocumentKey("j1", sha(changed)), changed)
}

// A refused result file is remembered as a refused report is.
func TestJobDirArchiveRefusedResultFile_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	findings := []byte(`{"findings":[]}`)
	r.write("j1", "findings.json", findings)
	r.age("j1")
	onPut(r.hk, sha(findings), func(hkRequest) (int, string, bool) {
		return http.StatusRequestEntityTooLarge, `{"error":"too_large"}`, true
	})
	p := archivePass()
	for range 2 {
		wantKeep(t, r, r.run(p), "j1", "report-refused")
	}
	if got := puts(r.hk); got != 1 {
		t.Fatalf("puts = %d, want one in two passes", got)
	}
}

// Acceptance 6: a failure that is not a refusal of the content is tried again.
func TestJobDirArchiveOtherFailuresAreTriedAgain_10971(t *testing.T) {
	prev := hkUploadTimeout
	hkUploadTimeout = 200 * time.Millisecond
	t.Cleanup(func() { hkUploadTimeout = prev })
	status := func(code int) func(hkRequest) (int, string, bool) {
		return func(hkRequest) (int, string, bool) { return code, `{"error":"later"}`, true }
	}
	for name, fail := range map[string]func(hkRequest) (int, string, bool){
		"500": status(http.StatusInternalServerError),
		"429": status(http.StatusTooManyRequests),
		"408": status(http.StatusRequestTimeout),
		"timeout": func(hkRequest) (int, string, bool) {
			time.Sleep(2 * hkUploadTimeout) // hk answers after the upload bound
			return http.StatusServiceUnavailable, `{"error":"later"}`, true
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			failing, other := []byte("failing round\n"), []byte("another round\n")
			r.write("j1", "report-r1.md", failing)
			r.write("j1", "report-r2.md", other)
			r.age("j1")
			onPut(r.hk, sha(failing), fail)
			logs := captureSlog(t)
			p := archivePass()
			for range 2 {
				wantKeep(t, r, r.run(p), "j1", "report-unconfirmed")
			}
			if got := putsTo(t, r.hk, reportDocumentKey("j1", sha(failing))); got != 2 {
				t.Fatalf("puts of the failing file = %d, want one in each pass", got)
			}
			r.wantStored(reportDocumentKey("j1", sha(other)), other)
			if warns := logLines(logs, "level=WARN"); len(warns) != 0 {
				t.Fatalf("warnings = %q, want none", warns)
			}
		})
	}
}

// Acceptance 7.
func TestJobDirArchiveStopsAtTheUploadLimit_10971(t *testing.T) {
	r := newTTLRig(t)
	counts := map[string]int{"j1": 150, "j2": 60}
	for id, n := range counts {
		r.seedJob(id)
		for i := range n {
			r.write(id, fmt.Sprintf("report-r%03d.md", i), fmt.Appendf(nil, "%s round %d\n", id, i))
		}
		r.age(id)
	}
	logs := captureSlog(t)
	p := archivePass()

	out := r.run(p)
	if got := puts(r.hk); got != maxJobDirUploads {
		t.Fatalf("first pass puts = %d, want %d", got, maxJobDirUploads)
	}
	wantDelete(t, r, out, "j1", "confirmed")
	wantKeep(t, r, out, "j2", "report-unconfirmed")

	out = r.run(p)
	if got := puts(r.hk); got != 210 {
		t.Fatalf("puts after two passes = %d, want the 10 left over", got)
	}
	wantDelete(t, r, out, "j2", "confirmed")
	lines := logLines(logs, "job dir ttl pass")
	if len(lines) != 2 || !strings.HasSuffix(lines[0], " archived=200") || !strings.HasSuffix(lines[1], " archived=10") {
		t.Fatalf("pass log lines = %q, want archived=200 then archived=10", lines)
	}
}

// stoppedContext reports cancellation through Err alone: its Done channel never
// closes, so the hk client keeps sending and only the step's own check stops it.
type stoppedContext struct {
	context.Context
	stopped *atomic.Bool
}

func (c stoppedContext) Err() error {
	if c.stopped.Load() {
		return context.Canceled
	}
	return nil
}

// Acceptance 7: a cancelled context stops the step between files.
func TestJobDirArchiveCancelledContextStops_10971(t *testing.T) {
	for _, kind := range []string{"cancelled", "only Err reports it"} {
		t.Run(kind, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			for i := range 3 {
				r.write("j1", fmt.Sprintf("report-r%d.md", i), fmt.Appendf(nil, "round %d\n", i))
			}
			r.write("j1", "findings.json", []byte(`{"findings":[]}`))
			r.age("j1")
			r.now = r.base.Add(73 * time.Hour)
			var stopped atomic.Bool
			var ctx context.Context = stoppedContext{context.Background(), &stopped}
			stop := func() { stopped.Store(true) }
			if kind == "cancelled" {
				ctx, stop = context.WithCancel(context.Background())
			}
			defer stop()
			onPut(r.hk, "", func(hkRequest) (int, string, bool) {
				stop()
				return 0, "", false
			})
			if _, err := archivePass().Pass(ctx, r.a); err != nil {
				t.Fatal(err)
			}
			if got := puts(r.hk); got != 1 || !r.exists("j1") {
				t.Fatalf("puts = %d exists=%t, want the step to stop after the file in hand", got, r.exists("j1"))
			}
		})
	}
}

// Acceptance 8: only the node's apply pass uploads.
func TestJobDirArchiveOnlyTheNodeApplyPassUploads_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("j1", "report.draft.md", []byte("the draft\n"))
	r.write("j1", "findings.json", []byte(`{"findings":[]}`))
	r.age("j1")
	r.now = r.base.Add(73 * time.Hour)

	for _, args := range [][]string{{"--expire-job-dirs"}, {"--apply", "--expire-job-dirs"}} {
		var out bytes.Buffer
		r.a.Out = &out
		if err := r.a.hygiene(context.Background(), "reap", args); err != nil {
			t.Fatalf("reap %v: %v", args, err)
		}
		wantKeep(t, r, out.String(), "j1", "report-unconfirmed")
	}
	if got := (&JobDirTTL{RelayOwed: relayOwes(false, nil)}).ExpireEnded(context.Background(), r.a, "j1"); got != "report-unconfirmed" {
		t.Fatalf("at-end reason = %q, want report-unconfirmed", got)
	}
	dry := &JobDirTTL{TTL: DefaultJobDirTTL, ArchiveUnconfirmed: true}
	wantKeep(t, r, r.run(dry), "j1", "report-unconfirmed")
	if got := puts(r.hk); got != 0 {
		t.Fatalf("puts = %d, want none: %v", got, putKeys(t, r.hk))
	}
	if r.receipts("j1") != 0 {
		t.Fatal("a pass that does not upload wrote a receipt")
	}
}

// Acceptance 9.
func TestJobDirArchiveDraftReceiptOnce_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("the draft\n")
	r.write("j1", "report.draft.md", draft)
	r.unconfirmedEvidence("j1")
	p := archivePass()
	// hk says yes and holds nothing: no receipt.
	var swallow bool
	onPut(r.hk, sha(draft), func(req hkRequest) (int, string, bool) {
		if swallow {
			return swallowPut(req)
		}
		return 0, "", false
	})
	swallow = true
	wantKeep(t, r, r.run(p), "j1", "report-unconfirmed")
	if got := r.receipts("j1"); got != 0 {
		t.Fatalf("receipts = %d before hk holds the draft", got)
	}

	swallow = false
	// Kept by the evidence both times: a receipt that restarted the quiet
	// period would read too-young on the second.
	for range 2 {
		wantKeep(t, r, r.run(p), "j1", "evidence-unconfirmed")
	}
	if got := r.receipts("j1"); got != 1 {
		t.Fatalf("receipts = %d, want exactly one", got)
	}
	if got := puts(r.hk); got != 2 {
		t.Fatalf("puts = %d, want the swallowed one and the stored one", got)
	}
}

// A draft hk already holds but whose receipt is missing gets the receipt with
// no second upload.
func TestJobDirArchiveDraftReceiptWithoutUpload_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("already in hk\n")
	r.write("j1", "report.draft.md", draft)
	r.doc(reportDocumentKey("j1", sha(draft)), draft, "")
	r.age("j1")
	wantDelete(t, r, r.run(archivePass()), "j1", "confirmed")
	if got := puts(r.hk); got != 0 {
		t.Fatalf("puts = %d, want none", got)
	}
}

// An announced draft is uploaded as any report is, and needs no receipt.
func TestJobDirArchiveAnnouncedDraft_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("announced draft\n")
	r.write("j1", "report.draft.md", draft)
	putEvent(t, r.a, "j1", "job.completed", map[string]any{"report": filepath.Join(r.dir("j1"), "report.draft.md"), "report_sha256": sha(draft)})
	r.age("j1")
	receipt := -1
	p := archivePass()
	p.beforeRecheck = func(id string) { receipt = r.receipts(id) }
	wantDelete(t, r, r.run(p), "j1", "confirmed")
	r.wantStored(reportDocumentKey("j1", sha(draft)), draft)
	if receipt != 0 {
		t.Fatalf("receipts = %d, want none for an announced draft", receipt)
	}
}

// The receipt is written after a re-check under the job lock: a draft that
// changed, or a job that is live again, since the upload gets none.
func TestJobDirArchiveReceiptRechecksUnderTheLock_10971(t *testing.T) {
	for _, kind := range []string{"draft changed", "pane live again"} {
		t.Run(kind, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			draft := []byte("first bytes\n")
			r.write("j1", "report.draft.md", draft)
			r.age("j1")
			path := filepath.Join(r.dir("j1"), "report.draft.md")
			// The re-check asks herdr again; that is its first read after the put.
			runner, changed := r.a.Runner, false
			r.a.Runner = &fakeRunner{Do: func(c Command) Result {
				if !changed && puts(r.hk) == 1 && c.Name == "herdr" && strings.Join(c.Args, " ") == "pane list" {
					changed = true
					if kind == "draft changed" {
						if err := os.WriteFile(path, []byte("later bytes\n"), 0600); err != nil {
							t.Error(err)
						}
						if err := os.Chtimes(path, r.base, r.base); err != nil {
							t.Error(err)
						}
					} else {
						r.panes = `{"result":{"panes":[{"pane_id":"w:j1","tab_id":"w:t1","label":"j1"}]}}`
					}
				}
				return runner.Run(context.Background(), c)
			}}
			r.run(archivePass())
			if !changed {
				t.Fatal("the re-check never asked herdr after the upload")
			}
			if r.receipts("j1") != 0 || !r.exists("j1") {
				t.Fatalf("receipts=%d exists=%t, want no receipt and the dir kept", r.receipts("j1"), r.exists("j1"))
			}
		})
	}
}

// A report hk confirms only at its legacy basename key is not sent again.
func TestJobDirArchiveLegacyConfirmedReportIsNotSent_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	round := []byte("published before content keys\n")
	r.write("j1", "report-r1.md", round)
	r.doc(legacyReportDocumentKey("j1", filepath.Join(r.dir("j1"), "report-r1.md")), round, "")
	r.write("j1", "report-r2.md", []byte("unpublished\n"))
	r.age("j1")
	wantDelete(t, r, r.run(archivePass()), "j1", "confirmed")
	if got := putKeys(t, r.hk); len(got) != 1 || got[0] != reportDocumentKey("j1", sha([]byte("unpublished\n"))) {
		t.Fatalf("puts = %v, want only the unpublished report", got)
	}
}

// A legacy basename key that holds other bytes does not hold any report back.
func TestJobDirArchivePastStaleLegacyKeyForAnyReport_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	round := []byte("current round\n")
	r.write("j1", "report-r1.md", round)
	legacy := legacyReportDocumentKey("j1", filepath.Join(r.dir("j1"), "report-r1.md"))
	r.doc(legacy, []byte("an earlier round\n"), "")
	r.age("j1")
	wantDelete(t, r, r.run(archivePass()), "j1", "confirmed")
	r.wantStored(reportDocumentKey("j1", sha(round)), round)
	r.wantStored(legacy, []byte("an earlier round\n"))
}

// A dir without events is uploaded from and never gains an events directory.
func TestJobDirArchiveDirsWithoutEvents_10971(t *testing.T) {
	for _, kind := range []string{"submitter", "leftover"} {
		t.Run(kind, func(t *testing.T) {
			r := newTTLRig(t)
			if kind == "submitter" {
				r.a.Hub = &ttlHub{}
				r.seedSubmission("j1")
				r.store.records["j1"] = map[string]any{"job_id": "j1", "state": "completed"}
			} else {
				r.seedJob("j1")
				if err := os.RemoveAll(filepath.Join(r.dir("j1"), "events")); err != nil {
					t.Fatal(err)
				}
				r.store.records["j1"]["pane_id"], r.store.records["j1"]["label"] = "w:j1", "j1"
			}
			draft := []byte("a draft with no ledger\n")
			r.write("j1", "report.draft.md", draft)
			r.unconfirmedEvidence("j1")
			out := r.run(archivePass())
			r.wantStored(reportDocumentKey("j1", sha(draft)), draft)
			if got := line(out, "j1"); !strings.HasPrefix(got, "job=j1 action=keep reason=evidence-") {
				t.Fatalf("line = %q, want the evidence to keep it", got)
			}
			if _, err := os.Lstat(filepath.Join(r.dir("j1"), "events")); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("events directory after the step: %v", err)
			}
		})
	}
}

// Nothing is read or sent under the job's operation lock or the pass's own.
func TestJobDirArchiveUploadsWithNoLockHeld_10971(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("j1", "report.draft.md", []byte("the draft\n"))
	r.write("j1", "findings.json", []byte(`{"findings":[]}`))
	r.age("j1")
	p := archivePass()
	exclusive := false
	p.Exclusive = func() func() {
		exclusive = true
		return func() { exclusive = false }
	}
	seen := 0
	onPut(r.hk, "", func(hkRequest) (int, string, bool) {
		seen++
		unlock, err := TryLockJobOperation(r.dir("j1"))
		if err != nil || exclusive {
			t.Errorf("put %d: job lock err=%v exclusive=%t, want neither held", seen, err, exclusive)
		} else {
			unlock()
		}
		return 0, "", false
	})
	wantDelete(t, r, r.run(p), "j1", "confirmed")
	if seen != 2 {
		t.Fatalf("puts seen = %d, want 2", seen)
	}
}
