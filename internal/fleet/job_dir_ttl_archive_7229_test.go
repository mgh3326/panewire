package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJobDirTTLArchivesUnannouncedDraftBeforeExpiry_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("draft bytes to archive\n")
	r.write("j1", "report.draft.md", draft)
	r.age("j1")
	key := reportDocumentKey("j1", reportDigest(draft))
	receiptSeen := false

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveDrafts: true, afterRename: func(_ string, tomb string) {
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

func TestJobDirTTLArchiveFailureKeepsDraft_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("unpublished\n")
	r.write("j1", "report.draft.md", draft)
	r.age("j1")
	fail := failReportUploads(r.hk)

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveDrafts: true})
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

func TestJobDirTTLDoesNotArchiveDraftBesideAnotherUnconfirmedReport_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	draft := []byte("draft\n")
	r.write("j1", "report.draft.md", draft)
	r.write("j1", "report-r2.md", []byte("another unpublished report\n"))
	r.age("j1")

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveDrafts: true})
	if err != nil {
		t.Fatal(err)
	}
	wantKeep(t, r, out, "j1", "report-unconfirmed")
	if _, ok := storedDoc(r.hk, reportDocumentKey("j1", reportDigest(draft))); ok {
		t.Fatal("archived a draft when another report was also unconfirmed")
	}
}

func TestJobDirTTLArchiveReceiptDoesNotRestartQuietTime_7229(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("j1", "report.draft.md", []byte("archive metadata is not job activity\n"))
	r.age("j1")
	var release func()
	p := &JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveDrafts: true}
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
		t.Fatalf("publication receipt restarted the TTL quiet period: %q newest=%s base=%s", got, shape.newest, r.base)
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
			out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveDrafts: true})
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

	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveDrafts: true})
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
