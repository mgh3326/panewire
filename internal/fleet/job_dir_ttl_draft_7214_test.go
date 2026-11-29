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

// hk 7214: a report.draft.md a job wrote beside the report it published keeps
// its dir as report-unconfirmed, because hk never held the draft. The draft is
// superseded when the job's own ledger shows a report it published
// (job.report_published naming that file's sha256) that is newer than the
// draft. Only then does the draft stop blocking deletion; the published report
// is still confirmed in hk, as before. A draft newer than the published report,
// or with no published receipt beside it, still keeps the dir.

func (r *ttlRig) publishedReceipt(id string, body []byte) {
	r.t.Helper()
	putEvent(r.t, r.a, id, eventReportPublished, map[string]any{"report_sha256": sha(body), "document": reportDocumentKey(id, sha(body))})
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
		name    string
		receipt bool
		draft   time.Duration // draft mtime relative to the rig's base time
		reason  string        // "" for a delete
	}{
		{name: "draft older than a published report", receipt: true, draft: -time.Hour},
		{name: "draft newer than the published report", receipt: true, draft: time.Minute, reason: "report-unconfirmed"},
		{name: "older draft with no receipt for the report", receipt: false, draft: -time.Hour, reason: "report-unconfirmed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			if c.receipt {
				r.publishedReceipt("j1", report)
			}
			r.write("j1", "report.draft.md", []byte("a draft the job never published\n"))
			r.setMtime("j1", "report.draft.md", r.base.Add(c.draft))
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
