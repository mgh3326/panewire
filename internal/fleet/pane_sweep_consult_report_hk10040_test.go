package fleet

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// The node's completion of a consult that wrote its report and never ran
// `panewire done` (hk 10040). The fixture's base time is minute 0 (12:00); the
// consult is spawned then and writes its report at minute 10, so the report is
// six hours old at minute 370.

const (
	consultReportBody = "# the answer\n\nuse the first approach\n"
	reportMinute      = 10
	dueMinute         = reportMinute + 360
)

// reportedConsult is the pane sweep fixture with delivery journals.
type reportedConsult struct {
	*paneSweepFixture
	delivered    map[string]time.Time
	journalError error
}

func newReportedConsult(t *testing.T) *reportedConsult {
	t.Helper()
	f := &reportedConsult{paneSweepFixture: newPaneSweepFixture(t), delivered: map[string]time.Time{}}
	f.hk.Handle(hkCommentAnswer)
	f.sweeper.PaneDelivered = func(_ context.Context, pane string) (time.Time, bool, error) {
		at, ok := f.delivered[pane]
		return at, ok, f.journalError
	}
	return f
}

func (f *reportedConsult) minute(m int) time.Time {
	return time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC).Add(time.Duration(m) * time.Minute)
}

// consult seeds a live consult "c" on task 42 holding a quota lease. Its
// request limit is far off, so the sweep's quiet timeout stays out of the way.
func (f *reportedConsult) consult() string {
	f.t.Helper()
	seedLedger(f.t, f.a, "c")
	return f.seed("consult")
}

// seed adds job "c" of role. The lease's claim comes first, so the role is
// recorded on job.spawned, as a real spawn records it.
func (f *reportedConsult) seed(role string) string {
	f.t.Helper()
	return f.job("c", role, "42", map[string]any{"role": role, "expires_at": "2026-03-09T12:00:00Z"})
}

// report writes the job's report.md with the given mtime.
func (f *reportedConsult) report(job, body string, at time.Time) string {
	f.t.Helper()
	f.writeJobFile(job, "report.md", body)
	path := filepath.Join(f.a.Jobs, job, "report.md")
	if err := os.Chtimes(path, at, at); err != nil {
		f.t.Fatal(err)
	}
	return path
}

func (f *reportedConsult) events(job, kind string) []map[string]any {
	f.t.Helper()
	events, err := f.a.events(job)
	if err != nil {
		f.t.Fatal(err)
	}
	var out []map[string]any
	for _, ev := range events {
		if ev.Kind == kind {
			out = append(out, ev.Payload)
		}
	}
	return out
}

// notices counts the job.completed relays to the owner lane.
func (f *reportedConsult) notices() int {
	n := 0
	for _, c := range f.runner.Calls {
		if c.Name == "panewire" && slices.Contains(c.Args, "job.completed") && slices.Contains(c.Args, "owner") {
			n++
		}
	}
	return n
}

// assertCompleted checks the one completion of job with body.
func (f *reportedConsult) assertCompleted(job, body string) {
	f.t.Helper()
	digest := reportDigest([]byte(body))
	key := reportDocumentKey(job, digest)
	doc, ok := storedDoc(f.hk, key)
	if !ok || doc["body"] != body {
		f.t.Fatalf("hk document %s = %v", key, doc)
	}
	rec := f.store.record(f.t, job)
	if str(rec, "state") != "completed" || str(rec, "report_doc") != key || str(rec, "report_sha256") != digest {
		f.t.Fatalf("hk record = %v", rec)
	}
	completed := f.events(job, "job.completed")
	if len(completed) != 1 {
		f.t.Fatalf("job.completed events = %v", completed)
	}
	if got := completed[0]; got["completed_by"] != "node" || got["reason"] != "consult_report_idle" || got["report_sha256"] != digest || got["document"] != key || got["owner_lane"] != "owner" {
		f.t.Fatalf("job.completed = %v", got)
	}
	if _, pools := ledgerState(f.t, f.a, job); len(pools) != 0 {
		f.t.Fatalf("quota lease held: %v", pools)
	}
}

// snapshot is everything a pass may write for a job.
type reportedSnapshot struct {
	events []string
	record map[string]any
	pools  []string
	puts   int
}

func (f *reportedConsult) snapshot(job string) reportedSnapshot {
	f.t.Helper()
	_, pools := ledgerState(f.t, f.a, job)
	record := map[string]any{}
	for key, value := range f.store.records[job] {
		record[key] = value
	}
	return reportedSnapshot{events: eventKindsOf(f.t, f.a, job), record: record, pools: pools, puts: documentPuts(f.hk)}
}

func (f *reportedConsult) assertUntouched(job string, before reportedSnapshot) {
	f.t.Helper()
	if after := f.snapshot(job); !reflect.DeepEqual(before, after) {
		f.t.Fatalf("the job was written:\nbefore %+v\nafter  %+v", before, after)
	}
	if n := f.notices(); n != 0 {
		f.t.Fatalf("%d notices sent", n)
	}
}

func TestPaneSweepCompletesAConsultFromItsSixHourOldReport(t *testing.T) {
	f := newReportedConsult(t)
	pane := f.consult()
	path := f.report("c", consultReportBody, f.minute(reportMinute))
	before := f.snapshot("c")

	f.at(dueMinute - 1)
	f.assertUntouched("c", before)

	f.at(dueMinute)
	f.assertCompleted("c", consultReportBody)
	if n := f.notices(); n != 1 {
		t.Fatalf("notices = %d", n)
	}
	if !f.infoHas("node completed a consult from its report", "job=c") {
		t.Fatalf("info lines = %q", f.info)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the pinned report was not deleted: %v", err)
	}
	if len(f.closed()) != 0 {
		t.Fatalf("closed in the completion's pass: %v", f.closed())
	}

	// The completed job's pane closes by the sweep's present rule: idle for
	// the grace.
	f.at(dueMinute + 1)
	f.at(dueMinute + 11)
	if got := f.closed(); !slices.Equal(got, []string{pane}) {
		t.Fatalf("closed = %v", got)
	}
	if f.reaped("c") == nil {
		t.Fatal("not reaped")
	}
	f.assertCompleted("c", consultReportBody)
	if n := f.notices(); n != 1 {
		t.Fatalf("notices after the close = %d", n)
	}
}

// Each condition failing alone leaves the job live and writes nothing.
func TestPaneSweepConsultReportConditions(t *testing.T) {
	remove := func(t *testing.T, path string) {
		t.Helper()
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	chtimes := func(t *testing.T, path string, at time.Time) {
		t.Helper()
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	cases := map[string]func(f *reportedConsult, pane, path string){
		"1 no report": func(f *reportedConsult, _, path string) { remove(f.t, path) },
		"1 empty report": func(f *reportedConsult, _, _ string) {
			f.report("c", "", f.minute(reportMinute))
		},
		"1 report is a link": func(f *reportedConsult, _, path string) {
			target := f.report("c", consultReportBody, f.minute(reportMinute)) + ".real"
			if err := os.Rename(path, target); err != nil {
				f.t.Fatal(err)
			}
			if err := os.Symlink(filepath.Base(target), path); err != nil {
				f.t.Fatal(err)
			}
		},
		"1 report is a directory": func(f *reportedConsult, _, path string) {
			remove(f.t, path)
			if err := os.Mkdir(path, 0700); err != nil {
				f.t.Fatal(err)
			}
			chtimes(f.t, path, f.minute(reportMinute))
		},
		"1 report over the upload limit": func(f *reportedConsult, _, path string) {
			if err := os.Truncate(path, maxReportAttachmentBytes+1); err != nil {
				f.t.Fatal(err)
			}
			chtimes(f.t, path, f.minute(reportMinute))
		},
		"1 report older than the spawn": func(f *reportedConsult, _, path string) {
			chtimes(f.t, path, f.minute(-10))
		},
		"1 report older than a re-prompt": func(f *reportedConsult, pane, _ string) {
			f.now = f.minute(reportMinute + 1)
			putEvent(f.t, f.a, "c", "job.reprompted", map[string]any{"pane_id": pane})
		},
		"2 report younger than six hours": func(f *reportedConsult, _, path string) {
			chtimes(f.t, path, f.minute(reportMinute+1))
		},
		"3 pane working": func(f *reportedConsult, pane, _ string) { f.status[pane] = "working" },
		"3 another session on the pane": func(f *reportedConsult, pane, _ string) {
			f.sessions[pane] = `{"value":"someone-else"}`
		},
		"4 open question": func(f *reportedConsult, pane, _ string) { f.askQuestion(pane, f.minute(dueMinute-30)) },
		"4 decision answered after the report": func(f *reportedConsult, _, _ string) {
			f.now = f.minute(reportMinute + 1)
			putEvent(f.t, f.a, "c", "job.decision_resumed", map[string]any{})
		},
		"4 prompt delivered after the report": func(f *reportedConsult, pane, _ string) {
			f.delivered[pane] = f.minute(reportMinute + 1)
		},
		"4 delivery journals unreadable": func(f *reportedConsult, _, _ string) {
			f.journalError = errors.New("journal unreadable")
		},
		"4 no delivery journals": func(f *reportedConsult, _, _ string) { f.sweeper.PaneDelivered = nil },
		"5 hub close open":       func(f *reportedConsult, pane, _ string) { openHubClose(f.t, f.a, "c", pane) },
		"5 hk record lost":       func(f *reportedConsult, _, _ string) { f.store.records["c"]["state"] = "lost" },
		"5 hk record escalated": func(f *reportedConsult, _, _ string) {
			f.store.records["c"]["state"] = "escalated"
		},
		"5 hk record completed by another": func(f *reportedConsult, _, _ string) {
			f.store.records["c"]["state"] = "completed"
		},
		"5 no hk record": func(f *reportedConsult, _, _ string) { delete(f.store.records, "c") },
		"5 hk unreadable": func(f *reportedConsult, _, _ string) {
			f.store.getErr = errors.New("hk unreachable")
		},
	}
	for name, arrange := range cases {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			path := f.report("c", consultReportBody, f.minute(reportMinute))
			arrange(f, pane, path)
			before := f.snapshot("c")
			f.at(dueMinute)
			f.assertUntouched("c", before)
		})
	}
}

func openHubClose(t *testing.T, a *App, job, pane string) {
	t.Helper()
	j, err := a.job(job)
	if err != nil {
		t.Fatal(err)
	}
	intent := HubCloseIntent{RequestID: "close-1", Attempt: viewLedger(j.Events).Attempt, Pane: pane, Label: j.Label, EndReason: "hub_close"}
	if err := a.recordHubCloseIntent(t.Context(), job, intent); err != nil {
		t.Fatal(err)
	}
	if latest, err := a.job(job); err != nil {
		t.Fatal(err)
	} else if _, open := pendingHubCloseIntent(latest); !open {
		t.Fatal("the fixture's hub close is not open")
	}
}

// A quota stop announced before or after the report leaves the rule in force:
// the report is the answer.
func TestPaneSweepConsultReportOutranksAnAnnouncedQuotaStop(t *testing.T) {
	for name, stopMinute := range map[string]int{"before the report": reportMinute - 5, "after the report": reportMinute + 5} {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			f.now = f.minute(stopMinute)
			putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			j, err := f.a.job("c")
			if err != nil {
				t.Fatal(err)
			}
			if _, stopped := announcedQuotaStop(j); !stopped {
				t.Fatal("the fixture announced no quota stop")
			}
			// Passes between the stop and the report's sixth hour, past both
			// the idle grace and the ended job's hour, keep the pane.
			for _, minute := range []int{reportMinute + 10, reportMinute + 30, reportMinute + 120, dueMinute - 1} {
				f.at(minute)
			}
			if got := f.closed(); len(got) != 0 {
				t.Fatalf("closed while the report was young: %v", got)
			}
			f.at(dueMinute)
			f.assertCompleted("c", consultReportBody)
		})
	}
}

// The hold is only for the wait: a stopped consult without a report, or one
// whose sixth hour passes with another condition failing, is closed as before.
func TestPaneSweepConsultReportHoldsAStoppedPaneOnlyWhileItMayAct(t *testing.T) {
	for name, tc := range map[string]struct {
		report  bool
		closeAt int
	}{
		"no report":                 {closeAt: reportMinute + 70},
		"a prompt after the report": {report: true, closeAt: dueMinute},
	} {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			if tc.report {
				f.report("c", consultReportBody, f.minute(reportMinute))
				f.delivered[pane] = f.minute(reportMinute + 1)
			}
			f.now = f.minute(reportMinute + 5)
			putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			if tc.report {
				f.at(dueMinute - 1)
				if got := f.closed(); len(got) != 0 {
					t.Fatalf("closed while the report was young: %v", got)
				}
			}
			f.at(tc.closeAt)
			if got := f.closed(); !slices.Equal(got, []string{pane}) {
				t.Fatalf("closed = %v; info = %q", got, f.info)
			}
			if got := f.events("c", "job.completed"); len(got) != 0 {
				t.Fatalf("completed: %v", got)
			}
		})
	}
}

// A stopped consult whose pane is gone before the settle step is not held:
// condition 3 can never pass for it.
func TestPaneSweepConsultReportDoesNotHoldAGonePane(t *testing.T) {
	for name, stopped := range map[string]bool{"report still young": false, "completion stopped after publish": true} {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			f.now = f.minute(reportMinute + 5)
			putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			minute := dueMinute - 1
			if stopped {
				doneStepHook = func(_, step string) error { return errors.New("stopped after " + step) }
				t.Cleanup(func() { doneStepHook = nil })
				f.at(dueMinute)
				minute = dueMinute + 1
			}
			if f.reaped("c") != nil {
				t.Fatal("reaped while the pane was listed")
			}
			delete(f.status, pane)
			f.at(minute)
			if f.reaped("c") == nil {
				t.Fatalf("still held; info = %q", f.info)
			}
		})
	}
}

// What arrives between the decision and the locks leaves the job live.
func TestPaneSweepConsultReportRechecksUnderTheLocks(t *testing.T) {
	cases := map[string]func(f *reportedConsult, pane string){
		"report rewritten": func(f *reportedConsult, _ string) {
			f.report("c", "# a second answer\n", f.minute(dueMinute))
		},
		"report rewritten at the same size": func(f *reportedConsult, _ string) {
			f.report("c", strings.ToUpper(consultReportBody), f.minute(dueMinute))
		},
		"report swapped for a link": func(f *reportedConsult, _ string) {
			path := filepath.Join(f.a.Jobs, "c", "report.md")
			if err := os.Rename(path, path+".real"); err != nil {
				f.t.Fatal(err)
			}
			other := f.report("c", strings.ToUpper(consultReportBody), f.minute(reportMinute))
			if err := os.Rename(other, path+".other"); err != nil {
				f.t.Fatal(err)
			}
			if err := os.Symlink("report.md.other", path); err != nil {
				f.t.Fatal(err)
			}
		},
		"report rewritten with the old time": func(f *reportedConsult, _ string) {
			f.report("c", consultReportBody+"more\n", f.minute(reportMinute))
		},
		"prompt delivered": func(f *reportedConsult, pane string) { f.delivered[pane] = f.minute(dueMinute) },
		"question opened":  func(f *reportedConsult, pane string) { f.askQuestion(pane, f.minute(dueMinute)) },
		"hub close opened": func(f *reportedConsult, pane string) { openHubClose(f.t, f.a, "c", pane) },
		"hk record ended":  func(f *reportedConsult, _ string) { f.store.records["c"]["state"] = "lost" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			decided := 0
			paneSweepConsultDecidedHook = func(string) {
				decided++
				change(f, pane)
			}
			t.Cleanup(func() { paneSweepConsultDecidedHook = nil })
			f.at(dueMinute)
			if decided != 1 {
				t.Fatalf("decisions = %d", decided)
			}
			if got := f.events("c", "job.completed"); len(got) != 0 {
				t.Fatalf("completed: %v", got)
			}
			if got := f.events("c", consultReportIntentKind); len(got) != 0 {
				t.Fatalf("intent written: %v", got)
			}
			if _, pools := ledgerState(t, f.a, "c"); len(pools) != 1 || documentPuts(f.hk) != 0 || f.notices() != 0 {
				t.Fatalf("pools=%v puts=%d notices=%d", pools, documentPuts(f.hk), f.notices())
			}
		})
	}
}

// A stop after any step is finished by the next pass, with one notice.
func TestPaneSweepConsultReportFinishesAfterAStop(t *testing.T) {
	type setup struct {
		step string
		// uploadFails fails the first pass's report upload, so the pin is its
		// own step on the next one.
		uploadFails bool
		quotaStop   bool
		// after changes the world between the two passes.
		after func(f *reportedConsult, pane string)
	}
	cases := map[string]setup{
		"publish":                {step: "published"},
		"settle":                 {step: "settled"},
		"publish, quota stopped": {step: "published", quotaStop: true},
		"settle, quota stopped":  {step: "settled", quotaStop: true},
		"pin":                    {step: "pinned", uploadFails: true},
		"notify":                 {step: "notified"},
		// The flat record emit files names no completer.
		"notify, beside the flat record": {step: "notified", after: func(f *reportedConsult, _ string) {
			putEvent(f.t, f.a, "c", "job.completed", map[string]any{})
		}},
		"settle, then pane gone": {step: "settled", after: func(f *reportedConsult, pane string) { delete(f.status, pane) }},
		"settle, then a prompt":  {step: "settled", after: func(f *reportedConsult, pane string) { f.delivered[pane] = f.minute(dueMinute + 1) }},
		"settle write without its receipt": {step: "settled", after: func(f *reportedConsult, _ string) {
			paths, err := filepath.Glob(filepath.Join(f.a.Jobs, "c", "events", "*"+eventRecordSettled+"*"))
			if err != nil || len(paths) != 1 {
				f.t.Fatalf("settle receipts = %v %v", paths, err)
			}
			if err := os.Remove(paths[0]); err != nil {
				f.t.Fatal(err)
			}
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			if tc.quotaStop {
				f.now = f.minute(reportMinute + 5)
				putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			}
			stops := 0
			doneStepHook = func(_, step string) error {
				if step != tc.step || stops > 0 {
					return nil
				}
				stops++
				return errors.New("stopped after " + step)
			}
			t.Cleanup(func() { doneStepHook = nil })
			if tc.uploadFails {
				// The first pass settles without the report and stops there;
				// the second uploads it and stops after the pin.
				fail := failReportUploads(f.hk)
				doneStepHook = func(_, step string) error {
					if step == "settled" || step == tc.step && stops == 0 {
						if step == tc.step {
							stops++
						}
						return errors.New("stopped after " + step)
					}
					return nil
				}
				f.at(dueMinute)
				fail.Store(false)
			}
			f.at(dueMinute + 1)
			if stops != 1 {
				t.Fatalf("the %s step stopped %d times; events = %v", tc.step, stops, eventKindsOf(t, f.a, "c"))
			}
			if tc.after != nil {
				tc.after(f, pane)
			}
			// Nothing closes the pane of an unfinished completion, however
			// long after the job's quota stop the next pass runs.
			if got := f.closed(); len(got) != 0 {
				t.Fatalf("closed before the completion finished: %v", got)
			}
			f.at(dueMinute + 2)
			f.at(dueMinute + 3)
			if tc.after != nil && tc.step == "notified" {
				if _, pools := ledgerState(t, f.a, "c"); len(pools) != 0 {
					t.Fatalf("quota lease held: %v", pools)
				}
				return
			}
			f.assertCompleted("c", consultReportBody)
			// A stop between job.completed and the emit leaves the notice to
			// the node's scan of that event (the lifecycle envelope), so no
			// second one is emitted.
			want := 1
			if tc.step == "notified" {
				want = 0
			}
			if n := f.notices(); n != want {
				t.Fatalf("notices = %d, want %d", n, want)
			}
		})
	}
}

// A failed upload follows `done`: the job completes, the report stays on disk
// and the lease is released.
func TestPaneSweepConsultReportKeepsAReportItCouldNotUpload(t *testing.T) {
	f := newReportedConsult(t)
	f.consult()
	path := f.report("c", consultReportBody, f.minute(reportMinute))
	failReportUploads(f.hk)
	f.at(dueMinute)
	f.at(dueMinute + 1)
	completed := f.events("c", "job.completed")
	if len(completed) != 1 || completed[0]["document"] != "" || f.notices() != 1 {
		t.Fatalf("job.completed = %v, notices = %d", completed, f.notices())
	}
	if rec := f.store.record(t, "c"); str(rec, "state") != "completed" || str(rec, "report_doc") != "" {
		t.Fatalf("hk record = %v", rec)
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != consultReportBody {
		t.Fatalf("report = %q %v", body, err)
	}
	if _, pools := ledgerState(t, f.a, "c"); len(pools) != 0 {
		t.Fatalf("quota lease held: %v", pools)
	}
}

// Once hk holds the job completed, the completion is finished from the
// receipts. report.md may be gone or hold other bytes by then: the first report
// stays the completion's, its pane is not closed before it is announced, and
// the newer bytes are never announced.
func TestPaneSweepConsultReportFinishesFromReceiptsWithoutTheFile(t *testing.T) {
	const newer = "# a later draft\n"
	for name, tc := range map[string]struct{ deleted, quotaStop bool }{
		"deleted":                 {deleted: true},
		"deleted, quota stopped":  {deleted: true, quotaStop: true},
		"replaced":                {},
		"replaced, quota stopped": {quotaStop: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			path := f.report("c", consultReportBody, f.minute(reportMinute))
			if tc.quotaStop {
				f.now = f.minute(reportMinute + 5)
				putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			}
			doneStepHook = func(_, step string) error {
				if step == "settled" {
					return errors.New("stopped after " + step)
				}
				return nil
			}
			t.Cleanup(func() { doneStepHook = nil })
			f.at(dueMinute)
			doneStepHook = nil
			if tc.deleted {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			} else {
				f.report("c", newer, f.minute(dueMinute))
			}
			f.at(dueMinute + 1)
			f.assertCompleted("c", consultReportBody)
			f.at(dueMinute + 400)
			f.assertCompleted("c", consultReportBody)
			if n := f.notices(); n != 1 {
				t.Fatalf("notices = %d", n)
			}
			if _, ok := storedDoc(f.hk, reportDocumentKey("c", reportDigest([]byte(newer)))); ok {
				t.Fatal("the newer bytes were published")
			}
		})
	}
}

// The upload failed, hk recorded the completion, and the process stopped: with
// the file gone too there is no document to name, but the owner still hears of
// the completion and the lease is released.
func TestPaneSweepConsultReportFinishesAnUnuploadedReportThatIsGone(t *testing.T) {
	f := newReportedConsult(t)
	f.consult()
	path := f.report("c", consultReportBody, f.minute(reportMinute))
	failReportUploads(f.hk)
	doneStepHook = func(_, step string) error { return errors.New("stopped after " + step) }
	t.Cleanup(func() { doneStepHook = nil })
	f.at(dueMinute)
	doneStepHook = nil
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	f.at(dueMinute + 1)
	f.at(dueMinute + 2)
	completed := f.events("c", "job.completed")
	if len(completed) != 1 || completed[0]["document"] != "" || completed[0]["report_sha256"] != reportDigest([]byte(consultReportBody)) || f.notices() != 1 {
		t.Fatalf("job.completed = %v, notices = %d", completed, f.notices())
	}
	if _, pools := ledgerState(t, f.a, "c"); len(pools) != 0 {
		t.Fatalf("quota lease held: %v", pools)
	}
}

// Nothing is announced, released or closed until hk has the record completed.
func TestPaneSweepConsultReportWaitsForHKToRecordTheCompletion(t *testing.T) {
	for name, quotaStop := range map[string]bool{"live": false, "quota stopped": true} {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			if quotaStop {
				f.now = f.minute(reportMinute + 5)
				putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			}
			f.store.putErr = errors.New("hk unavailable")
			f.at(dueMinute)
			f.at(dueMinute + 120)
			if completed := f.events("c", "job.completed"); len(completed) != 0 || f.notices() != 0 {
				t.Fatalf("announced without an hk record: %v, notices = %d", completed, f.notices())
			}
			if _, pools := ledgerState(t, f.a, "c"); len(pools) != 1 {
				t.Fatalf("quota lease = %v", pools)
			}
			if got := f.closed(); len(got) != 0 || f.reaped("c") != nil {
				t.Fatalf("closed %v; info = %q", got, f.info)
			}
			f.store.putErr = nil
			f.at(dueMinute + 121)
			f.assertCompleted("c", consultReportBody)
			if n := f.notices(); n != 1 {
				t.Fatalf("notices = %d", n)
			}
		})
	}
}

// A quota-stopped consult that is due is not closed by a pass that could not
// read what the decision needs, and is completed once it can.
func TestPaneSweepConsultReportKeepsAPaneItCouldNotJudge(t *testing.T) {
	cases := map[string]func(*reportedConsult) (mend func()){
		"delivery journal": func(f *reportedConsult) func() {
			f.journalError = errors.New("journal unreadable")
			return func() { f.journalError = nil }
		},
		"hk record": func(f *reportedConsult) func() {
			f.store.getErr = errors.New("hk unavailable")
			return func() { f.store.getErr = nil }
		},
	}
	for name, broken := range cases {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			f.now = f.minute(reportMinute + 5)
			putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			mend := broken(f)
			f.at(dueMinute)
			f.at(dueMinute + 120)
			if got := f.closed(); len(got) != 0 || f.reaped("c") != nil {
				t.Fatalf("closed %v; info = %q", got, f.info)
			}
			mend()
			f.at(dueMinute + 121)
			f.assertCompleted("c", consultReportBody)
		})
	}
}

// A running watcher ends an announced quota stop after its grace. A consult
// whose report the sweep can still complete is left to the sweep, until no
// sweep has used it an hour past its six; a consult without a report is not.
func TestWatcherLeavesAQuotaStoppedConsultWithAReportToTheSweep(t *testing.T) {
	for name, tc := range map[string]struct {
		report     bool
		age, after time.Duration
	}{
		"report":    {report: true, age: 6 * time.Hour, after: 50 * time.Minute},
		"no report": {age: 6 * time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			a, _, h, report := quotaStopFixture(t, "consult", "idle", "I stopped here.\n")
			a.QuotaHandOffGrace = 2 * time.Minute
			announceQuotaStopEvent(t, a, "claude")
			if tc.report {
				at := a.Now().Add(time.Minute)
				if err := os.WriteFile(report, []byte(consultReportBody), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(report, at, at); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.Sleep(context.Background(), tc.age); err != nil {
				t.Fatal(err)
			}
			started := a.Now()
			if err := a.watch(context.Background(), []string{"j"}); err != nil {
				t.Fatal(err)
			}
			waited := a.Now().Sub(started)
			if waited < tc.after || tc.after == 0 && waited > 5*time.Minute {
				t.Fatalf("the watcher ended the job after %v", waited)
			}
			if rec := h.record(t, "j"); str(rec, "state") != "lost" {
				t.Fatalf("hk record %v", rec)
			}
		})
	}
}

// The watcher does not end a quota-stopped consult whose completion the sweep
// started and hk has not taken yet, however old the report is by then: that end
// would release the lease.
func TestWatcherLeavesAnUnfinishedConsultCompletionToTheSweep(t *testing.T) {
	a, _, h, report := quotaStopFixture(t, "consult", "idle", "I stopped here.\n")
	a.QuotaHandOffGrace = 2 * time.Minute
	announceQuotaStopEvent(t, a, "claude")
	if err := os.WriteFile(report, []byte(consultReportBody), 0o600); err != nil {
		t.Fatal(err)
	}
	at := a.Now().Add(time.Minute)
	if err := os.Chtimes(report, at, at); err != nil {
		t.Fatal(err)
	}
	putEvent(t, a, "j", consultReportIntentKind, map[string]any{"report_sha256": reportDigest([]byte(consultReportBody))})
	if err := a.Sleep(context.Background(), 8*time.Hour); err != nil {
		t.Fatal(err)
	}
	// The poll loop runs until hk ends the record, as the sweep would.
	started, sleep := a.Now(), a.Sleep
	a.Sleep = func(ctx context.Context, d time.Duration) error {
		if a.Now().Sub(started) >= time.Hour {
			return context.Canceled
		}
		return sleep(ctx, d)
	}
	if err := a.watch(context.Background(), []string{"j"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("the watcher ended the job after %v: %v", a.Now().Sub(started), err)
	}
	if rec := h.record(t, "j"); str(rec, "state") == "lost" {
		t.Fatalf("hk record %v", rec)
	}
}

// Text typed into the pane while the pass waits for the locks leaves no journal
// row. The pane is read again before anything is written.
func TestPaneSweepConsultReportReadsThePaneAgainBeforeCompleting(t *testing.T) {
	for name, quotaStop := range map[string]bool{"live": false, "quota stopped": true} {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			if quotaStop {
				f.now = f.minute(reportMinute + 5)
				putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			}
			paneSweepConsultDecidedHook = func(string) { f.status[pane] = "working" }
			t.Cleanup(func() { paneSweepConsultDecidedHook = nil })
			f.at(dueMinute)
			if completed := f.events("c", "job.completed"); len(completed) != 0 {
				t.Fatalf("completed a working consult: %v", completed)
			}
			if got := f.closed(); len(got) != 0 || f.reaped("c") != nil {
				t.Fatalf("closed %v; info = %q", got, f.info)
			}
		})
	}
}

// An unfinished completion whose job another end took stops holding its pane.
func TestPaneSweepConsultReportReleasesAPaneAnotherEndTook(t *testing.T) {
	f := newReportedConsult(t)
	pane := f.consult()
	f.report("c", consultReportBody, f.minute(reportMinute))
	f.now = f.minute(reportMinute + 5)
	putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
	doneStepHook = func(_, step string) error { return errors.New("stopped after " + step) }
	t.Cleanup(func() { doneStepHook = nil })
	f.at(dueMinute)
	if len(f.closed()) != 0 {
		t.Fatalf("closed: %v", f.closed())
	}
	f.store.records["c"]["state"] = "lost"
	f.at(dueMinute + 1)
	if got := f.closed(); !slices.Equal(got, []string{pane}) {
		t.Fatalf("closed = %v; info = %q", got, f.info)
	}
}

// `panewire done` by the pane at the same time ends in one completion.
func TestPaneSweepConsultReportAndDoneCompleteOnce(t *testing.T) {
	// The CLI is another process, so it gets its own App and buffers. The
	// returned func runs `done` for the report at path.
	done := func(f *reportedConsult, path string) func() error {
		cli := testApp(f.t)
		cli.Jobs, cli.Arbiter, cli.JobStore, cli.Now, cli.Runner = f.a.Jobs, f.a.ledger(), f.store, f.a.Now, f.runner
		cli.Out, cli.Err = &bytes.Buffer{}, &bytes.Buffer{}
		return func() error {
			return cli.lifecycle(context.Background(), "done", []string{"c", "--report", path})
		}
	}
	t.Run("done first", func(t *testing.T) {
		f := newReportedConsult(t)
		f.consult()
		path := f.report("c", consultReportBody, f.minute(reportMinute))
		run := done(f, path)
		paneSweepConsultDecidedHook = func(string) {
			if err := run(); err != nil {
				t.Errorf("done: %v", err)
			}
		}
		t.Cleanup(func() { paneSweepConsultDecidedHook = nil })
		f.at(dueMinute)
		completed := f.events("c", "job.completed")
		if len(completed) != 1 || completed[0]["completed_by"] != nil || f.notices() != 1 {
			t.Fatalf("job.completed = %v, notices = %d", completed, f.notices())
		}
		if got := f.events("c", consultReportIntentKind); len(got) != 0 {
			t.Fatalf("the node went on after done: %v", got)
		}
	})
	t.Run("done during the node's steps", func(t *testing.T) {
		f := newReportedConsult(t)
		f.consult()
		path := f.report("c", consultReportBody, f.minute(reportMinute))
		finished := make(chan error, 1)
		run := done(f, path)
		doneStepHook = func(_, step string) error {
			if step != "published" {
				return nil
			}
			// The node holds the operation lock `done` takes.
			if unlock, err := TryLockJobOperation(filepath.Join(f.a.Jobs, "c")); !errors.Is(err, ErrJobOperationBusy) {
				t.Errorf("operation lock: %v", err)
				if err == nil {
					unlock()
				}
			}
			started := make(chan struct{})
			go func() {
				close(started)
				finished <- run()
			}()
			<-started
			return nil
		}
		t.Cleanup(func() { doneStepHook = nil })
		f.at(dueMinute)
		if len(f.events("c", "job.completed")) == 0 {
			t.Fatal("the node completed nothing")
		}
		if err := <-finished; err != nil {
			t.Fatalf("done: %v", err)
		}
		f.assertCompleted("c", consultReportBody)
		if n := f.notices(); n != 1 {
			t.Fatalf("notices = %d", n)
		}
	})
}

// A reviewer and an implementer with the same old report and idle pane are
// judged as before this rule.
func TestPaneSweepConsultReportLeavesOtherRoles(t *testing.T) {
	for _, role := range []string{"reviewer", "implementer"} {
		t.Run(role, func(t *testing.T) {
			f := newReportedConsult(t)
			seedLedger(t, f.a, "c")
			f.seed(role)
			f.tasks["42"] = "in_progress"
			f.report("c", consultReportBody, f.minute(reportMinute))
			before := f.snapshot("c")
			f.at(dueMinute)
			f.at(dueMinute + 30)
			f.assertUntouched("c", before)
		})
	}
}
