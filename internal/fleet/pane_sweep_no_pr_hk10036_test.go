package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/jobowner"
)

// hk 10036: a completed author bound to its open task was kept for as long as
// the task stayed open, although it never had a PR. It now closes one hour after
// its newest completion (docs/pane-sweep.md, "Completed authors without a PR").

const (
	hk10036SHA      = "1111111111111111111111111111111111111111111111111111111111111111"
	hk10036NewerSHA = "2222222222222222222222222222222222222222222222222222222222222222"
	hk10036Tip      = "86bb9e9703c88506da92313f574d59390b490729"
	hk10036Other    = "ed1435bc1a8d0fe7f91cf6bb949454f1ac4a77a3"
)

// hk10036Copy is a relay copy as `panewire emit` files it after done's own
// record (emitRecord, emit.go), names replaced: no payload, and the report
// named at the top level (hk 11667).
const hk10036Copy = `{"type":"job.completed","kind":"job.completed","job_id":"j","epoch":1,"created_at":"2026-12-28T07:25:53Z","agent_label":"j","owner_lane":"lane","label":"j","host":"host","report_path":"reports/j/sha256/1111111111111111111111111111111111111111111111111111111111111111.md","report_last_line":"done","pane_id":"w1:p1"}`

// hk10036Rig is a completed author whose task 42 is open and names it, with a
// published report, no change in hk, no PR ref on origin and an idle pane:
// every condition of the rule holds.
type hk10036Rig struct {
	f         *paneSweepFixture
	g         *sweepGitFake
	pane      string
	state     string            // the task's state
	pulls     map[string]string // PR ref on origin → its commit
	branchErr bool              // `git branch --show-current` fails
	options   hk10036Options
}

type hk10036Options struct {
	noReceipt, noWorktree, keep bool
	noCopy                      bool          // emit filed no copy of the completion
	copyPath                    func() string // the copy's report_path, in place of the report's key
}

func newHK10036(t *testing.T, o hk10036Options) *hk10036Rig {
	t.Helper()
	r := &hk10036Rig{f: newPaneSweepFixture(t), g: newSweepGitFake(t), state: "developing",
		pulls: map[string]string{"refs/pull/7/head": hk10036Other}, options: o}
	r.f.withGit(r.g)
	base := r.f.runner.Do
	r.f.runner.Do = func(c Command) Result {
		switch {
		case c.Name == "git" && slices.Contains(c.Args, "refs/pull/*/head"):
			return r.lsRemote(c)
		case c.Name == "git" && slices.Contains(c.Args, "--show-current") && r.branchErr:
			return Result{Code: 128, Err: "fatal: cannot read HEAD"}
		}
		return base(c)
	}
	r.f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
		return TaskStatus{State: r.state, JobID: "j"}, nil
	}
	extra := map[string]any{}
	if !o.noWorktree {
		extra["cwd"] = r.g.worktree(t, "j")
	}
	if o.keep {
		extra["keep"] = true
	}
	r.pane = r.f.job("j", "implementer", "42", extra)
	if o.noReceipt {
		r.announce(t, hk10036SHA)
	} else {
		r.complete(t, hk10036SHA)
	}
	return r
}

// complete writes one completion as `done` does: the receipt that hk holds its
// report, then the two records that announce it.
func (r *hk10036Rig) complete(t *testing.T, sha string) {
	t.Helper()
	putEvent(t, r.f.a, "j", eventReportPublished, map[string]any{"report_sha256": sha, "document": reportDocumentKey("j", sha)})
	r.announce(t, sha)
}

// announce writes done's job.completed record and then the relay copy.
func (r *hk10036Rig) announce(t *testing.T, sha string) {
	t.Helper()
	putEvent(t, r.f.a, "j", "job.completed", map[string]any{"report": "report.md", "report_sha256": sha, "question": "",
		"owner_lane": "owner", "parent_lane": "parent", "label": "agent-j", "pane_id": r.pane, "document": reportDocumentKey("j", sha)})
	if r.options.noCopy {
		return
	}
	path := reportDocumentKey("j", sha)
	if r.options.copyPath != nil {
		path = r.options.copyPath()
	}
	r.relayCopy(t, path)
}

// relayCopy files hk10036Copy as the job's next record, at the rig's time and
// with path as its report_path; "" leaves the field out.
func (r *hk10036Rig) relayCopy(t *testing.T, path string) {
	t.Helper()
	var record map[string]any
	if err := json.Unmarshal([]byte(hk10036Copy), &record); err != nil {
		t.Fatal(err)
	}
	record["created_at"] = r.f.a.Now().UTC().Format(time.RFC3339)
	record["label"], record["agent_label"], record["pane_id"] = "agent-j", "agent-j", r.pane
	record["report_path"] = path
	if path == "" {
		delete(record, "report_path")
	}
	body, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(r.f.a.Jobs, "j", "events")
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%05d-job.completed.json", len(files))), body, 0o600); err != nil {
		t.Fatal(err)
	}
}

// lsRemote answers the one ls-remote the rule makes, as git does: the PR refs
// and, when the worktree's branch is on origin, its tip.
func (r *hk10036Rig) lsRemote(c Command) Result {
	if r.g.lsRemoteErr {
		return Result{Code: 128, Err: "could not read from remote repository"}
	}
	var out strings.Builder
	if last := c.Args[len(c.Args)-1]; strings.HasPrefix(last, "refs/heads/") && r.g.originTip != "" {
		out.WriteString(r.g.originTip + "\t" + last + "\n")
	}
	for ref, sha := range r.pulls {
		out.WriteString(sha + "\t" + ref + "\n")
	}
	return Result{Out: out.String()}
}

// completedAt is the time of the job's newest completion.
func (r *hk10036Rig) completedAt(t *testing.T) time.Time {
	t.Helper()
	j, err := r.f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	return j.At
}

// passAt runs one pass at now.
func (r *hk10036Rig) passAt(t *testing.T, now time.Time) {
	t.Helper()
	r.f.now = now
	if err := r.f.sweeper.Pass(t.Context(), r.f.a); err != nil {
		t.Fatal(err)
	}
}

func (r *hk10036Rig) originReads() int {
	n := 0
	for _, c := range r.f.runner.Calls {
		if c.Name == "git" && slices.Contains(c.Args, "ls-remote") && slices.Contains(c.Args, "refs/pull/*/head") {
			n++
		}
	}
	return n
}

func (r *hk10036Rig) wantKept(t *testing.T, reason string) {
	t.Helper()
	if closed := r.f.closed(); len(closed) != 0 || r.f.reaped("j") != nil {
		t.Fatalf("pane closed (%v), want it kept as %s; info %q", closed, reason, r.f.info)
	}
	if !r.f.infoHas("task pane kept", "job=j", "reason="+reason) {
		t.Fatalf("no keep as %s in %q", reason, r.f.info)
	}
}

func (r *hk10036Rig) wantClosed(t *testing.T) {
	t.Helper()
	if closed := r.f.closed(); !slices.Equal(closed, []string{r.pane}) || r.f.reaped("j") == nil {
		t.Fatalf("closed %v, want %s reaped; info %q", closed, r.pane, r.f.info)
	}
}

func TestPaneSweepClosesACompletedAuthorWithNoPRAfterAnHour_hk10036(t *testing.T) {
	r := newHK10036(t, hk10036Options{})
	r.g.originTip = hk10036Tip
	at := r.completedAt(t)

	// Short of the hour an idle pane reaches the rule only after its idle
	// grace, so an earlier pass sees it idle first.
	r.passAt(t, at.Add(time.Hour-11*time.Minute))
	r.passAt(t, at.Add(time.Hour-time.Nanosecond))
	r.wantKept(t, "task_bound")
	if r.f.prRead != 0 || r.originReads() != 0 {
		t.Fatalf("before the hour: %d change reads and %d origin reads, want none", r.f.prRead, r.originReads())
	}

	r.passAt(t, at.Add(time.Hour))
	r.wantClosed(t)
	if r.f.prRead != 1 || r.originReads() != 1 {
		t.Fatalf("closing pass: %d change reads and %d origin reads, want one each", r.f.prRead, r.originReads())
	}
	if reaped := r.f.reaped("j"); str(reaped, "reason") != "job_completed" {
		t.Fatalf("job.reaped = %v", reaped)
	}

	r.passAt(t, at.Add(time.Hour+5*time.Minute))
	notices := r.f.ownerNotices()
	if len(notices) != 1 || !slices.Contains(notices[0], "completed-author-close-j-"+strings.ReplaceAll(r.pane, ":", "-")) {
		t.Fatalf("owner notices = %q, want one", notices)
	}
	text := notices[0][slices.Index(notices[0], "--text")+1]
	if !strings.Contains(text, "reason=job_completed, no PR recorded, completed 1h ago; last screen: ") {
		t.Fatalf("notice text = %q", text)
	}
	for _, req := range r.f.hk.Requests() {
		if strings.HasPrefix(req.Path, "/v1/tasks") && req.Method != http.MethodGet {
			t.Fatalf("the sweep wrote to the hk task: %s", req.Route())
		}
	}
}

// Each condition fails alone, from a rig where every other one holds: the pane
// stays, with the table's reason, at the hour and still 23 hours after the
// completion. The local conditions cost neither the change read nor git.
func TestPaneSweepKeepsACompletedAuthorWhenOneNoPRConditionFails_hk10036(t *testing.T) {
	change := func(state string) func(t *testing.T, r *hk10036Rig) {
		return func(_ *testing.T, r *hk10036Rig) {
			r.f.prChanges["42"] = []PRChange{{Number: 306, State: state, Head: hk10036Other}}
		}
	}
	copyOf := func(path string) hk10036Options {
		return hk10036Options{copyPath: func() string { return path }}
	}
	short := strings.Repeat("1", 63)
	for _, tc := range []struct {
		name    string
		options hk10036Options
		early   time.Duration // how long before the hour the pass runs; runs once
		break_  func(t *testing.T, r *hk10036Rig)
		reason  string // "" closes
		local   bool   // kept without reading hk's changes or origin
		ask     bool   // the pane asks a question a minute before the pass
	}{
		{name: "every condition holds"},
		{name: "1 a second short of an hour", early: time.Second, reason: "task_bound", local: true},
		{name: "2 no publish receipt", options: hk10036Options{noReceipt: true}, reason: "task_bound", local: true},
		{name: "2 receipt for an older completion only", reason: "task_bound", local: true, break_: func(t *testing.T, r *hk10036Rig) {
			r.announce(t, hk10036NewerSHA)
		}},
		// A later completion with no payload record is still the newest one:
		// the first report's receipt does not speak for it (hk 11667).
		{name: "2 newer copy alone names an unpublished report", reason: "task_bound", local: true, break_: func(t *testing.T, r *hk10036Rig) {
			r.relayCopy(t, reportDocumentKey("j", hk10036NewerSHA))
		}},
		{name: "2 copy names a local path", options: copyOf("/work/jobs/j/report.md"), reason: "task_bound", local: true},
		{name: "2 copy names a local path that ends in the key", options: copyOf("/work/" + reportDocumentKey("j", hk10036SHA)), reason: "task_bound", local: true},
		{name: "2 copy names another job's key", options: copyOf(reportDocumentKey("k", hk10036SHA)), reason: "task_bound", local: true},
		{name: "2 copy names a key of 63 digits", options: copyOf(reportDocumentKey("j", short)), reason: "task_bound", local: true, break_: func(t *testing.T, r *hk10036Rig) {
			// A receipt for those digits, so only their count keeps the pane.
			putEvent(t, r.f.a, "j", eventReportPublished, map[string]any{"report_sha256": short, "document": reportDocumentKey("j", short)})
		}},
		{name: "2 copy names no report", options: copyOf(""), reason: "task_bound", local: true},
		{name: "2 the payload record is the only completion", options: hk10036Options{noCopy: true}},
		{name: "3 task in review", reason: "task_bound", local: true, break_: func(_ *testing.T, r *hk10036Rig) { r.state = "reviewing" }},
		{name: "3 open change", reason: "task_bound", break_: change("open")},
		{name: "3 merged change", reason: "task_bound", break_: change("merged")},
		{name: "3 closed change", reason: "task_bound", break_: change("closed")},
		{name: "3 change list unreadable", reason: "pr_state_unknown", break_: func(_ *testing.T, r *hk10036Rig) { r.f.prErr = errors.New("hk down") }},
		{name: "4 joined", reason: "task_bound", local: true, break_: func(t *testing.T, r *hk10036Rig) {
			putEvent(t, r.f.a, "j", "job.joined", map[string]any{})
			putEvent(t, r.f.a, "j", "job.reprompted", map[string]any{})
			r.complete(t, hk10036NewerSHA)
		}},
		{name: "5 HEAD is a PR head", reason: "task_bound", break_: func(_ *testing.T, r *hk10036Rig) { r.pulls["refs/pull/8/head"] = r.g.head }},
		{name: "5 origin branch tip is a PR head", reason: "task_bound", break_: func(_ *testing.T, r *hk10036Rig) {
			r.g.originTip, r.pulls["refs/pull/8/head"] = hk10036Tip, hk10036Tip
		}},
		{name: "5 detached HEAD is a PR head", reason: "task_bound", break_: func(_ *testing.T, r *hk10036Rig) {
			r.g.detached, r.pulls["refs/pull/8/head"] = true, r.g.head
		}},
		{name: "5 origin unreadable", reason: "pr_state_unknown", break_: func(_ *testing.T, r *hk10036Rig) { r.g.lsRemoteErr = true }},
		{name: "5 worktree HEAD unreadable", reason: "pr_state_unknown", break_: func(_ *testing.T, r *hk10036Rig) { r.g.headErr = true }},
		{name: "5 worktree branch unreadable", reason: "pr_state_unknown", break_: func(_ *testing.T, r *hk10036Rig) { r.branchErr = true }},
		{name: "5 no worktree", options: hk10036Options{noWorktree: true}, reason: "pr_state_unknown"},
		{name: "6 working pane", reason: "task_bound", local: true, break_: func(_ *testing.T, r *hk10036Rig) { r.f.status[r.pane] = "working" }},
		{name: "6 renamed pane", reason: "task_bound", local: true, break_: func(_ *testing.T, r *hk10036Rig) { r.f.names[r.pane] = "somebody-else" }},
		{name: "6 open question", reason: "task_bound", local: true, ask: true},
	} {
		afters := []time.Duration{time.Hour, 23 * time.Hour}
		if tc.early != 0 {
			afters = []time.Duration{time.Hour - tc.early}
		}
		for _, after := range afters {
			t.Run(tc.name+" at "+after.String(), func(t *testing.T) {
				r := newHK10036(t, tc.options)
				if tc.break_ != nil {
					tc.break_(t, r)
				}
				now := r.completedAt(t).Add(after)
				if tc.early != 0 {
					// The idle grace runs first, or it is what keeps the pane.
					r.passAt(t, now.Add(-11*time.Minute))
				}
				if tc.ask {
					// An unanswered question stays open only for the
					// decision timeout, so it is asked close to the pass.
					r.f.askQuestion(r.pane, now.Add(-time.Minute))
				}
				r.passAt(t, now)
				if tc.reason == "" {
					r.wantClosed(t)
					return
				}
				r.wantKept(t, tc.reason)
				if tc.local && (r.f.prRead != 0 || r.originReads() != 0) {
					t.Fatalf("%d change reads and %d origin reads, want none", r.f.prRead, r.originReads())
				}
			})
		}
	}
}

// A re-prompt and a new completion restart the hour: it is counted from the
// newest completion, not from the first.
func TestPaneSweepCountsTheNoPRHourFromTheNewestCompletion_hk10036(t *testing.T) {
	r := newHK10036(t, hk10036Options{})
	first := r.completedAt(t)
	// This pass starts the idle grace, so the rule is what keeps the pane below.
	r.passAt(t, first)
	r.f.now = first.Add(50 * time.Minute)
	putEvent(t, r.f.a, "j", "job.reprompted", map[string]any{})
	r.f.now = first.Add(55 * time.Minute)
	r.complete(t, hk10036NewerSHA)
	newest := r.completedAt(t)
	if newest.Sub(first) < 55*time.Minute {
		t.Fatalf("newest completion %v, first %v: the second one did not land", newest, first)
	}

	for _, now := range []time.Time{first.Add(time.Hour), newest.Add(time.Hour - time.Nanosecond)} {
		r.f.info = nil
		r.passAt(t, now)
		r.wantKept(t, "task_bound")
	}
	r.passAt(t, newest.Add(time.Hour))
	r.wantClosed(t)
}

// A --keep author without a PR keeps its day (decision 268): the hour of the
// rule above is not its deadline.
func TestPaneSweepKeepsAKeptAuthorWithNoPRUntilItsDay_hk10036(t *testing.T) {
	r := newHK10036(t, hk10036Options{keep: true})
	at := r.completedAt(t)
	for _, after := range []time.Duration{time.Hour, 24*time.Hour - time.Nanosecond} {
		r.passAt(t, at.Add(after))
		if closed := r.f.closed(); len(closed) != 0 || r.f.reaped("j") != nil {
			t.Fatalf("--keep pane closed %v after %v; info %q", closed, after, r.f.info)
		}
	}
	r.passAt(t, at.Add(24*time.Hour))
	r.wantClosed(t)
}

// What lands after the decision and before the close keeps the pane, whether it
// lands while the screen is read (before the lock) or on the last agent listing
// (under the lock).
func TestPaneSweepKeepsACompletedAuthorThatChangesBeforeTheNoPRClose_hk10036(t *testing.T) {
	event := func(kinds ...string) func(t *testing.T, r *hk10036Rig) {
		return func(t *testing.T, r *hk10036Rig) {
			for _, kind := range kinds {
				putEvent(t, r.f.a, "j", kind, map[string]any{})
			}
		}
	}
	for _, tc := range []struct {
		name   string
		land   func(t *testing.T, r *hk10036Rig)
		reason string
	}{
		{"revival", func(t *testing.T, r *hk10036Rig) {
			putEvent(t, r.f.a, "j", "job.reprompted", map[string]any{"reason": CompletedPaneReviveReason})
		}, "job_changed"},
		{"reprompt", event("job.reprompted"), "job_changed"},
		{"joined", event("job.joined"), "job_changed"},
		{"reprompt and a new completion", func(t *testing.T, r *hk10036Rig) {
			putEvent(t, r.f.a, "j", "job.reprompted", map[string]any{})
			r.complete(t, hk10036NewerSHA)
		}, "task_bound"},
		{"pane working", func(_ *testing.T, r *hk10036Rig) { r.f.status[r.pane] = "working" }, "task_bound"},
		{"open question", func(_ *testing.T, r *hk10036Rig) { r.f.askQuestion(r.pane, r.f.now) }, "task_bound"},
	} {
		for _, listing := range []int{0, 2} {
			name := tc.name + " during the screen read"
			if listing != 0 {
				name = tc.name + " under the lock"
			}
			t.Run(name, func(t *testing.T) {
				r := newHK10036(t, hk10036Options{})
				base, read, listed, landed := r.f.runner.Do, false, 0, false
				r.f.runner.Do = func(c Command) Result {
					line := strings.Join(c.Args, " ")
					if c.Name == "herdr" && strings.HasPrefix(line, "pane read ") {
						read = true
					}
					if c.Name == "herdr" && line == "agent list" && read {
						listed++
					}
					if read && listed == listing && !landed {
						landed = true
						tc.land(t, r)
					}
					return base(c)
				}
				r.passAt(t, r.completedAt(t).Add(paneSweepNoPRAge))
				if !landed {
					t.Fatal("nothing landed: the pass did not reach the close")
				}
				r.wantKept(t, tc.reason)
				if notices := r.f.ownerNotices(); len(notices) != 0 {
					t.Fatalf("owner notices for a kept pane: %q", notices)
				}
			})
		}
	}
}

// A join or a re-prompt is written under the job's events lock, not the end
// lock. One that starts after the last re-check, as the pane close runs, must
// not land before that close; the lock is free again afterwards, for the reap.
func TestPaneSweepHoldsTheEventsLockAcrossTheNoPRClose_hk10036(t *testing.T) {
	for _, kind := range []string{"job.joined", "job.reprompted"} {
		t.Run(kind, func(t *testing.T) {
			r := newHK10036(t, hk10036Options{})
			base := r.f.runner.Do
			var during error
			var bound time.Duration
			r.f.runner.Do = func(c Command) Result {
				if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
					// The writer's own wait, long enough to try the lock.
					ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
					defer cancel()
					during, bound = r.f.a.event(ctx, "j", kind, map[string]any{}), c.Timeout
				}
				return base(c)
			}
			r.passAt(t, r.completedAt(t).Add(paneSweepNoPRAge))
			r.wantClosed(t)
			if during == nil || !strings.Contains(during.Error(), "events lock") {
				t.Fatalf("%s written while the pane closed: %v", kind, during)
			}
			if bound != paneSweepNoPRCloseTimeout {
				t.Fatalf("pane close timeout = %v, want %v", bound, paneSweepNoPRCloseTimeout)
			}
		})
	}
}

// A writer that holds the events lock when the close comes keeps the pane; the
// sweep does not wait for it, and the next pass closes.
func TestPaneSweepKeepsTheNoPRPaneWhileAWriterHoldsTheEventsLock_hk10036(t *testing.T) {
	r := newHK10036(t, hk10036Options{})
	base := r.f.runner.Do
	var release func()
	held := false
	r.f.runner.Do = func(c Command) Result {
		call := c.Name + " " + strings.Join(c.Args, " ")
		if release == nil && strings.HasPrefix(call, "herdr pane read ") {
			unlock, ok, err := jobowner.TryLock(r.f.a.Jobs, "j")
			if err != nil || !ok {
				t.Fatalf("take the events lock: held=%t err=%v", ok, err)
			}
			release, held = unlock, true
		}
		if held && strings.HasPrefix(call, "herdr pane close ") {
			// Release first: the reap writes the ledger and would wait for ever.
			release()
			held = false
			t.Error("the pane was closed while a writer held the events lock")
		}
		return base(c)
	}
	at := r.completedAt(t).Add(paneSweepNoPRAge)
	r.passAt(t, at)
	if !held {
		t.Fatal("the writer's hold did not last to the end of the pass")
	}
	r.wantKept(t, "job_changed")
	release()
	held = false
	r.passAt(t, at.Add(5*time.Minute))
	r.wantClosed(t)
}

// A hub-ordered pass with a longer age than the rule's hour has no deadline
// yet, so the pane closes on its idle grace. The owner still hears of it.
func TestPaneSweepTellsTheOwnerOfAnIdleNoPRClose_hk10036(t *testing.T) {
	r := newHK10036(t, hk10036Options{})
	at := r.completedAt(t)
	for _, now := range []time.Time{at.Add(paneSweepNoPRAge - 11*time.Minute), at.Add(paneSweepNoPRAge)} {
		r.f.now = now
		if _, err := r.f.sweeper.SweepEnded(t.Context(), r.f.a, 48*time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	r.wantClosed(t)
	if notices := r.f.ownerNotices(); len(notices) != 1 {
		t.Fatalf("owner notices = %q, want one", notices)
	}
}

// The rule's one ls-remote, against real git: the PR refs and the branch tip
// come back from one call, a PR ref on either of the worktree's commits
// matches, and an origin that cannot be read is unknown.
func TestPaneSweepPullRefMatchReadsRealGit_hk10036(t *testing.T) {
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_SYSTEM", os.DevNull)
	root := t.TempDir()
	origin, work := filepath.Join(root, "origin.git"), filepath.Join(root, "work")
	git := func(args ...string) {
		t.Helper()
		args = append([]string{"-c", "user.name=t", "-c", "user.email=t@example.invalid"}, args...)
		if out, err := exec.CommandContext(t.Context(), "git", args...).CombinedOutput(); err != nil {
			t.Fatalf("git %q: %v: %s", args, err, out)
		}
	}
	git("init", "-q", "--bare", origin)
	git("init", "-q", "-b", "wk/x", work)
	git("-C", work, "remote", "add", "origin", origin)
	git("-C", work, "commit", "-q", "--allow-empty", "-m", "base")
	git("-C", work, "push", "-q", "origin", "wk/x", "wk/x:refs/heads/other")
	a := testApp(t)
	a.Runner = ExecRunner{}
	want := func(step string, match, ok bool) {
		t.Helper()
		if gotMatch, gotOK := paneSweepPullRefMatch(t.Context(), a, work); gotMatch != match || gotOK != ok {
			t.Fatalf("%s: match=%t ok=%t, want match=%t ok=%t", step, gotMatch, gotOK, match, ok)
		}
	}
	want("no PR ref", false, true)
	git("-C", work, "push", "-q", "origin", "wk/x:refs/pull/7/head")
	want("HEAD is the PR head", true, true)
	// A local commit past the pushed one: only the branch tip on origin names it.
	git("-C", work, "commit", "-q", "--allow-empty", "-m", "local")
	want("origin branch tip is the PR head", true, true)
	git("-C", work, "checkout", "-q", "--detach")
	want("detached past the PR head", false, true)
	git("-C", work, "remote", "set-url", "origin", filepath.Join(root, "gone.git"))
	want("origin unreadable", false, false)
}
