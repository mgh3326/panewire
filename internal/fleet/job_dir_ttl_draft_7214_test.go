package fleet

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hk 7214: a report.draft.md a job wrote and never published keeps its dir as
// report-unconfirmed. It is superseded when the job's ledger holds a
// job.report_published receipt for a report written after the draft's last
// write, and hk holds that report. The report need not be on disk: done removes
// a pinned report. A draft the job named anywhere (an announced completion, a
// spawn or submission report) is never superseded.

// publishedReceipt appends the receipt done writes for body, recording when the
// report was written (writtenAt; zero omits the field, as a receipt from before
// it existed). The receipt's own time is r.now.
func (r *ttlRig) publishedReceipt(id string, body []byte, writtenAt time.Time) {
	r.t.Helper()
	payload := map[string]any{"report_sha256": sha(body), "document": reportDocumentKey(id, sha(body))}
	if !writtenAt.IsZero() {
		payload[reportWrittenAtKey] = writtenAt.UTC().Format(time.RFC3339Nano)
	}
	putEvent(r.t, r.a, id, eventReportPublished, payload)
	// putEvent's file carries the wall clock's mtime; age the dir again so the
	// receipt does not make the job look newer than the rig's clock.
	r.age(id)
}

func (r *ttlRig) setMtime(id, name string, at time.Time) {
	r.t.Helper()
	if err := os.Chtimes(filepath.Join(r.dir(id), name), at, at); err != nil {
		r.t.Fatal(err)
	}
}

func TestJobDirTTLSupersededReportDraftDoesNotKeepTheDir(t *testing.T) {
	report := []byte("work done\nREADY: done\n")
	cases := []struct {
		name      string
		receipt   bool
		written   bool          // the receipt records the report's write time (the base time)
		late      bool          // the receipt is appended after the draft (its own time is base+10m)
		removeRep bool          // done removes the pinned report.md
		announce  bool          // a completion names the draft's path
		hkMissing bool          // hk does not hold the published report
		copyNewer bool          // a report-r2.md copy of the published bytes is newer than the draft
		draft     time.Duration // draft mtime relative to the base time
		reason    string        // "" for a delete
	}{
		{name: "draft older than the published report", receipt: true, written: true, draft: -time.Hour},
		{name: "normal done flow: published report removed after the pin", receipt: true, written: true, removeRep: true, draft: -time.Hour},
		{name: "draft newer than the published report", receipt: true, written: true, draft: time.Minute, reason: "report-unconfirmed"},
		{name: "draft written after the report, receipt appended later", receipt: true, written: true, late: true, draft: 30 * time.Second, reason: "report-unconfirmed"},
		{name: "round copy newer than the draft, receipt older", receipt: true, written: true, copyNewer: true, draft: 30 * time.Second, reason: "report-unconfirmed"},
		{name: "receipt without a write time", receipt: true, draft: -time.Hour, reason: "report-unconfirmed"},
		{name: "older draft with no receipt for the report", draft: -time.Hour, reason: "report-unconfirmed"},
		{name: "older draft announced by a completion", receipt: true, written: true, announce: true, draft: -time.Hour, reason: "report-unconfirmed"},
		{name: "receipt whose report hk does not hold", receipt: true, written: true, hkMissing: true, draft: -time.Hour, reason: "report-unconfirmed"},
		{name: "receipt whose report hk does not hold, report removed", receipt: true, written: true, removeRep: true, hkMissing: true, draft: -time.Hour, reason: "report-unconfirmed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			if c.receipt {
				var writtenAt time.Time
				if c.written {
					writtenAt = r.base
				}
				if c.late {
					r.now = r.base.Add(10 * time.Minute)
				}
				r.publishedReceipt("j1", report, writtenAt)
				r.now = r.base
			}
			if c.announce {
				putEvent(t, r.a, "j1", "job.completed", map[string]any{"report": filepath.Join(r.dir("j1"), jobDirDraftReport)})
				r.age("j1")
			}
			if c.removeRep {
				if err := os.Remove(filepath.Join(r.dir("j1"), "report.md")); err != nil {
					t.Fatal(err)
				}
			}
			if c.hkMissing {
				r.undoc(reportDocumentKey("j1", sha(report)))
			}
			if c.copyNewer {
				r.write("j1", "report-r2.md", report)
				r.setMtime("j1", "report-r2.md", r.base.Add(time.Minute))
			}
			r.write("j1", jobDirDraftReport, []byte("a draft the job never published\n"))
			r.setMtime("j1", jobDirDraftReport, r.base.Add(c.draft))
			out := r.pass(true)
			if c.reason == "" {
				wantDelete(t, r, out, "j1", "confirmed")
				return
			}
			wantKeep(t, r, out, "j1", c.reason)
		})
	}
}

// hk 7214: the node's pass logs the reasons its dirs were kept, so a keep is
// visible on every host without a dry run. The slog line names the keep
// reasons; a deleted dir is not counted among them.
func TestJobDirTTLPassLogNamesKeepReasons(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("scratch", "notes.txt", []byte("lead scratch\n"))
	r.setMtime("scratch", "notes.txt", r.base)

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	out := r.pass(true)
	wantKeep(t, r, out, "scratch", "not-a-job")
	var line string
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, "job dir ttl pass") {
			line = l
		}
	}
	if line == "" {
		t.Fatalf("no job dir ttl pass log line in %q", buf.String())
	}
	if !strings.Contains(line, "keep_reasons=not-a-job:1") {
		t.Fatalf("pass log line %q does not name the keep reasons keep_reasons=not-a-job:1", line)
	}
	if strings.Contains(line, "confirmed") {
		t.Fatalf("pass log line %q counts the deleted dir among the keep reasons", line)
	}
}

// hk 7214: the receipt records the report's write time only when the file
// still holds the published bytes, so a report edited under the upload records
// none and supersedes nothing.
func TestReportWrittenAtNeedsTheDigestsBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.md")
	body := []byte("work done\n")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 28, 12, 0, 0, 123456789, time.UTC)
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
	if got := reportWrittenAt(path, sha(body)); got != at.Format(time.RFC3339Nano) {
		t.Fatalf("written_at = %q, want %q", got, at.Format(time.RFC3339Nano))
	}
	if got := reportWrittenAt(path, sha([]byte("other bytes\n"))); got != "" {
		t.Fatalf("written_at for other bytes = %q, want none", got)
	}
	if got := reportWrittenAt(filepath.Join(t.TempDir(), "gone.md"), sha(body)); got != "" {
		t.Fatalf("written_at for a missing file = %q, want none", got)
	}
}
