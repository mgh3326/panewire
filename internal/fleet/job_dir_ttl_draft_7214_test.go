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
// report-unconfirmed, even beside a published report. The gate does not infer
// that the draft is superseded from file or receipt times: hk holding a
// draft's exact bytes is the only proof, and the sweep that archives them is
// follow-up work (consult 7214-b070aacd).

func TestJobDirTTLUnpublishedDraftKeepsTheDirEvenBesideAPublishedReport(t *testing.T) {
	report := []byte("work done\nREADY: done\n")
	r := newTTLRig(t)
	r.seedJob("j1")
	putEvent(t, r.a, "j1", "job.report_published", map[string]any{"report_sha256": sha(report), "document": reportDocumentKey("j1", sha(report))})
	r.age("j1")
	r.write("j1", "report.draft.md", []byte("an older draft the job never published\n"))
	r.setMtime("j1", "report.draft.md", r.base.Add(-time.Hour))
	wantKeep(t, r, r.pass(true), "j1", "report-unconfirmed")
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

func (r *ttlRig) setMtime(id, name string, at time.Time) {
	r.t.Helper()
	if err := os.Chtimes(filepath.Join(r.dir(id), name), at, at); err != nil {
		r.t.Fatal(err)
	}
}
