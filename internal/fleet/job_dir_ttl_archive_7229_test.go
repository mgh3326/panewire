package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestJobDirTTLArchivesUnannouncedDraftBeforeExpiry_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("draft bytes to archive\n")
	r.write("j1", "report.draft.md", draft)
	r.age("j1")
	key := reportDocumentKey("j1", reportDigest(draft))
	receiptSeen := false

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true, afterRename: func(_ string, tomb string) {
		entries, err := os.ReadDir(filepath.Join(tomb, "events"))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			body, err := os.ReadFile(filepath.Join(tomb, "events", entry.Name()))
			if err != nil {
				t.Fatal(err)
			}
			var ev Event
			if json.Unmarshal(body, &ev) == nil && ev.Kind == eventReportPublished && str(ev.Payload, "report_sha256") == reportDigest(draft) && str(ev.Payload, "document") == key {
				receiptSeen = true
			}
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if r.exists("j1") {
		t.Fatalf("job directory remains after archiving its only unconfirmed report:\n%s", out)
	}
	if doc, ok := storedDoc(r.hk, key); !ok || doc["body"] != string(draft) {
		t.Fatalf("archived document = %v, present=%t; want exact draft bytes at %s", doc, ok, key)
	}
	if !receiptSeen {
		t.Fatal("the durable archive receipt was not present before deletion")
	}
}

func TestJobDirTTLArchivesAttachmentBackedDraftBeforeExpiry_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := bytes.Repeat([]byte("draft payload\n"), (600<<10)/len("draft payload\n")+1)
	r.write("j1", "report.draft.md", draft)
	r.age("j1")
	attachmentSHA := reportDigest(draft)
	var attachment []byte
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		switch {
		case req.Method == "PUT" && req.Path == "/v1/attachments":
			attachment = append([]byte(nil), req.Body...)
			body, _ := json.Marshal(map[string]any{"attachment": map[string]any{"sha256": attachmentSHA, "size_bytes": len(attachment), "mime": "text/markdown", "original_name": "report.draft.md"}, "created": true})
			return 201, string(body), true
		case req.Method == "GET" && req.Path == "/v1/attachments/"+attachmentSHA:
			return 200, string(attachment), true
		default:
			return 0, "", false
		}
	})

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	if r.exists("j1") {
		t.Fatalf("attachment-backed archived draft did not expire:\n%s", out)
	}
	if !bytes.Equal(attachment, draft) {
		t.Fatalf("uploaded attachment bytes=%d, want exact draft bytes=%d", len(attachment), len(draft))
	}
	doc, ok := storedDoc(r.hk, reportDocumentKey("j1", attachmentSHA))
	if !ok {
		t.Fatal("attachment-backed report manifest is missing")
	}
	var manifest reportManifest
	if err := json.Unmarshal([]byte(doc["body"].(string)), &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.ReportSHA256 != attachmentSHA || manifest.AttachmentSHA256 != attachmentSHA || manifest.SizeBytes != int64(len(draft)) {
		t.Fatalf("manifest=%+v, want attachment-backed report %s of %d bytes", manifest, attachmentSHA, len(draft))
	}
}

func TestJobDirTTLArchivesDraftPastStaleLegacyDocument_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	old := []byte("earlier draft bytes\n")
	draft := []byte("current draft bytes\n")
	r.write("j1", "report.draft.md", draft)
	r.doc(legacyReportDocumentKey("j1", filepath.Join(r.dir("j1"), "report.draft.md")), old, "")
	r.age("j1")

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	if r.exists("j1") {
		t.Fatalf("job directory remains after archiving draft past stale legacy document:\n%s", out)
	}
	if doc, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(draft))); !ok || doc["body"] != string(draft) {
		t.Fatalf("current draft archive = %v, present=%t; want exact bytes", doc, ok)
	}
	if doc, ok := storedDoc(r.hk, legacyReportDocumentKey("j1", filepath.Join(r.dir("j1"), "report.draft.md"))); !ok || doc["body"] != string(old) {
		t.Fatalf("stale legacy document = %v, present=%t; want prior bytes preserved", doc, ok)
	}
}

func TestJobDirTTLDoesNotArchivePastContentAddressedMismatch_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("current draft bytes\n")
	r.write("j1", "report.draft.md", draft)
	r.doc(reportDocumentKey("j1", reportDigest(draft)), []byte("different bytes\n"), "")
	r.age("j1")

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	wantKeep(t, r, out, "j1", "report-sha-mismatch")
	if events, err := r.a.events("j1"); err != nil {
		t.Fatal(err)
	} else if publishedDocument(events, reportDigest(draft)) != "" {
		t.Fatal("archive wrote a receipt despite an exact content-addressed key mismatch")
	}
}

func TestJobDirTTLConfirmsPublishedAttachmentAboveArchiveLimit_7229(t *testing.T) {
	r := newTTLRig(t)
	body := bytes.Repeat([]byte("large report\n"), (maxArchivedDraftBytes+1<<20)/len("large report\n")+1)
	r.write("j1", "report.md", body)
	digest := reportDigest(body)
	manifestBody, err := json.Marshal(reportManifest{
		Schema:           "panewire.report-manifest.v1",
		JobID:            "j1",
		ReportSHA256:     digest,
		SizeBytes:        int64(len(body)),
		AttachmentSHA256: digest,
		MIME:             reportAttachmentMIME,
		OriginalName:     "report.md",
	})
	if err != nil {
		t.Fatal(err)
	}
	r.doc(reportDocumentKey("j1", digest), manifestBody, "")
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		if req.Method == "GET" && req.Path == "/v1/attachments/"+digest {
			return 200, string(body), true
		}
		return 0, "", false
	})

	if reason := jobDirReports(context.Background(), []string{filepath.Join(r.dir("j1"), "report.md")}, "j1"); reason != "" {
		t.Fatalf("published report larger than archive capture limit was rejected: %s", reason)
	}
}

func TestJobDirTTLArchiveFailureKeepsDraft_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("unpublished\n")
	r.write("j1", "report.draft.md", draft)
	r.age("j1")
	fail := failReportUploads(r.hk)

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	fail.Store(false)
	wantKeep(t, r, out, "j1", "report-unconfirmed")
	events, err := r.a.events("j1")
	if err != nil {
		t.Fatal(err)
	}
	if got := publishedDocument(events, reportDigest(draft)); got != "" {
		t.Fatalf("failed upload left a publication receipt for %q", got)
	}
}

// hk 10971: another unconfirmed report no longer holds the draft back; both
// are uploaded and the dir goes.
func TestJobDirTTLArchivesDraftBesideAnotherUnconfirmedReport_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("draft\n")
	other := []byte("another unpublished report\n")
	r.write("j1", "report.draft.md", draft)
	r.write("j1", "report-r2.md", other)
	r.age("j1")

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	wantDelete(t, r, out, "j1", "confirmed")
	for _, body := range [][]byte{draft, other} {
		if _, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(body))); !ok {
			t.Fatalf("report %q was not uploaded", body)
		}
	}
}

func TestJobDirTTLValidatedArchiveReceiptDoesNotRestartQuietTime_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("j1", "report.draft.md", []byte("archive metadata is not job activity\n"))
	r.age("j1")
	var release func()
	p := &JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true}
	p.beforeRecheck = func(string) {
		var err error
		release, err = TryLockJobOperation(r.dir("j1"))
		if err != nil {
			t.Fatal(err)
		}
	}
	out, err := r.passWith(p)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	wantKeep(t, r, out, "j1", "locked")

	var second bytes.Buffer
	if _, err := (&JobDirTTL{TTL: DefaultJobDirTTL, Out: &second}).Pass(context.Background(), r.a); err != nil {
		t.Fatal(err)
	}
	if got := line(second.String(), "j1"); !strings.HasPrefix(got, "job=j1 action=delete reason=confirmed ") {
		shape, _ := jobDirShapeOf(r.dir("j1"))
		t.Fatalf("validated archive receipt restarted the TTL quiet period: %q newest=%s base=%s", got, shape.newest, r.base)
	}
}

func TestJobDirTTLArchiveSkipsLiveAndOpenCloseJobs_7229(t *testing.T) {
	for _, tc := range []struct {
		name string
		prep func(*ttlRig)
		want string
	}{
		{name: "live", prep: func(r *ttlRig) { r.store.records["j1"]["state"] = "running" }, want: "hk-not-terminal"},
		{name: "open-close", prep: func(r *ttlRig) {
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
		}, want: "hub-close-open"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			draft := []byte("do not archive yet\n")
			r.write("j1", "report.draft.md", draft)
			r.age("j1")
			tc.prep(r)
			r.age("j1")
			out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
			if err != nil {
				t.Fatal(err)
			}
			wantKeep(t, r, out, "j1", tc.want)
			if _, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(draft))); ok {
				t.Fatal("draft was uploaded before the job passed the end and close gates")
			}
		})
	}
}

func TestJobDirTTLResolvesRelativeReportAgainstRecordedCWD_7229(t *testing.T) {
	r := newTTLRig(t)
	cwd := r.dir("j1")
	putEvent(t, r.a, "j1", "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "t_level": "T1", "role": "implementer"})
	putEvent(t, r.a, "j1", "job.spawned", map[string]any{"pane_id": "w:j1", "tab_id": "w:t1", "herdr_session": "default", "label": "j1", "profile": "cmd-dsflash41", "family": "deepseek", "cwd": cwd})
	putEvent(t, r.a, "j1", "job.completed", map[string]any{"report": "report.md", "report_sha256": reportDigest([]byte("work done\nREADY: done\n"))})
	putEvent(t, r.a, "j1", "job.reaped", map[string]any{"pane_id": "w:j1"})
	r.store.records["j1"] = map[string]any{"job_id": "j1", "task_id": "42", "state": "completed"}
	r.pin("j1", "report.md", []byte("work done\nREADY: done\n"))
	draft := []byte("relative cwd draft\n")
	r.write("j1", "report.draft.md", draft)
	r.age("j1")

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	if r.exists("j1") {
		t.Fatalf("job with relative report path did not expire:\n%s", out)
	}
	if _, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(draft))); !ok {
		t.Fatal("relative report path prevented draft archive")
	}
}

func TestJobDirTTLArchiveRejectsUncleanRelativeReportBeforeJoin_7229(t *testing.T) {
	r := newTTLRig(t)
	cwd := r.dir("j1")
	putEvent(t, r.a, "j1", "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "42", "t_level": "T1", "role": "implementer"})
	putEvent(t, r.a, "j1", "job.spawned", map[string]any{"pane_id": "w:j1", "tab_id": "w:t1", "herdr_session": "default", "label": "j1", "profile": "cmd-dsflash41", "family": "deepseek", "cwd": cwd})
	putEvent(t, r.a, "j1", "job.completed", map[string]any{"report": "link/../summary.md", "report_sha256": reportDigest([]byte("nested summary\n"))})
	putEvent(t, r.a, "j1", "job.reaped", map[string]any{"pane_id": "w:j1"})
	report := []byte("work done\nREADY: done\n")
	r.write("j1", "report.md", report)
	r.write("j1", "brief.md", []byte("the brief\n"))
	r.store.records["j1"] = map[string]any{"job_id": "j1", "task_id": "42", "state": "completed"}
	r.pin("j1", "report.md", report)
	if err := os.MkdirAll(filepath.Join(r.dir("j1"), "sub", "deep"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.dir("j1"), "sub", "summary.md"), []byte("nested summary\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("sub/deep", filepath.Join(r.dir("j1"), "link")); err != nil {
		t.Fatal(err)
	}
	draft := []byte("draft must remain\n")
	r.write("j1", "report.draft.md", draft)
	r.age("j1")
	r.now = time.Now().Add(73 * time.Hour)

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	wantKeep(t, r, out, "j1", "report-path-unreadable")
	if !r.exists("j1") {
		t.Fatal("job directory with an ambiguous relative report path was deleted")
	}
	if _, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(draft))); ok {
		t.Fatal("archived a draft before rejecting the ambiguous relative report path")
	}
}

func TestJobDirTTLRelativeReportsUseTheirAttemptCWD_7229(t *testing.T) {
	first := filepath.Join(t.TempDir(), "first")
	second := filepath.Join(t.TempDir(), "second")
	job := Job{Events: []Event{
		{Kind: "job.spawned", name: "00001-job.spawned.json", Payload: map[string]any{"cwd": first}},
		{Kind: "job.completed", name: "00002-job.completed.json", Payload: map[string]any{"report": "report.md"}},
		{Kind: "job.spawned", name: "00003-job.spawned.json", Payload: map[string]any{"cwd": second}},
		{Kind: "job.completed", name: "00004-job.completed.json", Payload: map[string]any{"report": "report.md"}},
	}}
	want := []any{filepath.Join(first, "report.md"), filepath.Join(second, "report.md")}
	if got := ttlRecordedReports(job); !reflect.DeepEqual(got, want) {
		t.Fatalf("recorded reports=%v, want per-attempt paths %v", got, want)
	}
}

// hk 10971: a FIFO named like a report is never read and keeps the dir; the
// other files are still uploaded.
func TestJobDirTTLArchiveDoesNotReadReportFIFO_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("draft\n")
	r.write("j1", "report.draft.md", draft)
	if err := syscall.Mkfifo(filepath.Join(r.dir("j1"), "report.other.md"), 0600); err != nil {
		t.Fatal(err)
	}
	r.age("j1")

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	wantKeep(t, r, out, "j1", "report-unconfirmed")
	if _, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(draft))); !ok {
		t.Fatal("the FIFO kept the draft from being uploaded")
	}
}

func TestJobDirTTLArchiveInventoryDoesNotReadEventFIFO_7229(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "events"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "events", "99999-job.report_published.json"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := jobDirShapeOf(dir); err != nil {
		t.Fatalf("inventory failed to stat an event FIFO: %v", err)
	}
}

func TestJobDirTTLUnconfirmedArchiveMarkerRemainsActivity_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("must have a confirmed archive document\n")
	r.write("j1", "report.draft.md", draft)
	r.age("j1")
	sha := reportDigest(draft)
	if err := r.a.event(context.Background(), "j1", eventReportPublished, map[string]any{"report_sha256": sha, "document": reportDocumentKey("j1", sha), "archived": true}); err != nil {
		t.Fatal(err)
	}
	job, err := r.a.job("j1")
	if err != nil {
		t.Fatal(err)
	}
	if got := validatedArchiveReportReceipts(context.Background(), r.dir("j1"), "j1", job); len(got) != 0 {
		t.Fatalf("unconfirmed archive marker was trusted: %v", got)
	}
	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true})
	if err != nil {
		t.Fatal(err)
	}
	wantKeep(t, r, out, "j1", "too-young")
}

// hk 10971: unconfirmed evidence still keeps the dir, but no longer keeps the
// draft and the result file from being uploaded.
func TestJobDirTTLArchiveUploadsBeforeTheEvidenceGate_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.hk.SetTask("42", hkTaskJSON(42, "merged", "t", "", "proj", "{}"))
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		return http.StatusOK, `{"documents":[]}`, req.Method == http.MethodGet && req.Path == "/v1/documents"
	})
	draft := []byte("eligible although the evidence is not\n")
	findings := []byte(`{"findings":[]}`)
	r.write("j1", "report.draft.md", draft)
	r.write("j1", "findings.json", findings)
	r.write("j1", "evidence/run.log", []byte("log\n"))
	r.age("j1")

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true})
	if err != nil {
		t.Fatal(err)
	}
	wantKeep(t, r, out, "j1", "evidence-unconfirmed")
	if _, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(draft))); !ok {
		t.Fatal("unconfirmed evidence kept the draft from being uploaded")
	}
	if _, ok := storedDoc(r.hk, jobDirResultKey("j1", "findings.json", reportDigest(findings))); !ok {
		t.Fatal("unconfirmed evidence kept the result file from being uploaded")
	}
}

func TestJobDirTTLConfirmedNestedDraftNeedsNoArchiveReceipt_7229(t *testing.T) {
	r := newTTLRig(t)
	body := []byte("nested report already archived\n")
	path := filepath.Join(r.dir("j1"), "out", "report.draft.md")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	r.pin("j1", "report.draft.md", body)
	job := Job{ID: "j1", Events: []Event{{Kind: "job.spawned", Payload: map[string]any{"report": path}}}}
	if reason := r.a.jobDirArtifacts(context.Background(), r.a.Jobs, r.dir("j1"), job, nil, []any{path}); reason != "" {
		t.Fatalf("already-confirmed nested draft with no receipt was refused: %s", reason)
	}
}
