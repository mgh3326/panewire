package fleet

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// Long runs with nothing pushed (docs/pane-sweep.md, "Long runs with nothing
// pushed"). git runs for real against a bare origin in a temporary directory;
// herdr and panewire are the sweep fixture's fakes.

// longRunRig is a pane sweep fixture with a checkout on branch wk/job of a
// local origin. The branch is not on origin until a test pushes it.
type longRunRig struct {
	*paneSweepFixture
	origin, clone string
	// start is when every seeded job is claimed and spawned.
	start time.Time
}

func newLongRunRig(t *testing.T) *longRunRig {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := &longRunRig{paneSweepFixture: newPaneSweepFixture(t), start: staleStart,
		origin: filepath.Join(root, "origin.git"), clone: filepath.Join(root, "checkout")}
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "git" {
			return ExecRunner{}.Run(t.Context(), c)
		}
		return base(c)
	}
	gitIn(t, root, "init", "-q", "--bare", f.origin)
	gitIn(t, root, "init", "-q", f.clone)
	gitIn(t, f.clone, "remote", "add", "origin", f.origin)
	f.commit(t, f.clone, "base.txt", "base", f.start.Add(-48*time.Hour))
	gitIn(t, f.clone, "push", "-q", "origin", "HEAD:refs/heads/main")
	gitIn(t, f.clone, "checkout", "-q", "-b", "wk/job")
	return f
}

// commit commits a new file in dir with the committer time at, and returns the
// commit's short id.
func (f *longRunRig) commit(t *testing.T, dir, name, message string, at time.Time) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(name+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_AUTHOR_DATE", at.Format(time.RFC3339))
	t.Setenv("GIT_COMMITTER_DATE", at.Format(time.RFC3339))
	gitIn(t, dir, "add", name)
	gitIn(t, dir, "commit", "-q", "-m", message)
	return gitIn(t, dir, "rev-parse", "--short", "HEAD")
}

func (f *longRunRig) push(t *testing.T) {
	t.Helper()
	gitIn(t, f.clone, "push", "-q", "origin", "HEAD")
}

// record appends one ledger event stamped at.
func (f *longRunRig) record(t *testing.T, id, kind string, p map[string]any, at time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(f.a.Jobs, id, "events"), 0700); err != nil {
		t.Fatal(err)
	}
	putEventAt(t, f.a, id, kind, p, at)
}

// receipt is a job.spawned of an implementer in the checkout, with extra over
// it; a nil value leaves the key out.
func (f *longRunRig) receipt(id string, extra map[string]any) map[string]any {
	p := map[string]any{"pane_id": "p-" + id, "label": id, "role": "implementer", "tags": []string{}, "cwd": f.clone}
	for key, value := range extra {
		if value == nil {
			delete(p, key)
			continue
		}
		p[key] = value
	}
	return p
}

// seed claims and spawns job id at the start.
func (f *longRunRig) seed(t *testing.T, id string, extra map[string]any) {
	t.Helper()
	f.record(t, id, "job.claim", map[string]any{"owner_lane": "owner", "task_id": "7", "role": "implementer"}, f.start)
	f.record(t, id, "job.spawned", f.receipt(id, extra), f.start)
}

// run runs the step after after the start with setting as spawn.json's.
func (f *longRunRig) run(after time.Duration, setting string) {
	f.now = f.start.Add(after)
	var raw json.RawMessage
	if setting != "" {
		raw = json.RawMessage(setting)
	}
	f.sweeper.TellLongRuns(f.t.Context(), f.a, raw)
}

// want checks the notices emitted so far and the records of job j.
func (f *longRunRig) want(t *testing.T, notices int) {
	t.Helper()
	if got := len(f.findings()); got != notices {
		t.Fatalf("at %s: %d notices, want %d: %q; warnings %s", f.now.Sub(f.start), got, notices, f.findings(), f.warnings())
	}
	if _, err := os.Lstat(filepath.Join(f.a.Jobs, "j", "events")); err != nil {
		return
	}
	events, err := f.a.events("j")
	if err != nil {
		t.Fatal(err)
	}
	records := len(slices.DeleteFunc(events, func(ev Event) bool { return ev.Kind != LongRunToldKind }))
	if records != notices {
		t.Fatalf("at %s: %d records, want %d; warnings %s", f.now.Sub(f.start), records, notices, f.warnings())
	}
}

// askAt writes a lane event from pane that asks for a decision at at.
func (f *longRunRig) askAt(t *testing.T, pane string, at time.Time) {
	t.Helper()
	dir := filepath.Join(filepath.Dir(f.a.Jobs), "events-lane")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ask.json")
	body := fmt.Sprintf(`{"kind":"lane.event","pane_id":%q,"event_id":"ask-1","notify_type":"decision","text":"which one"}`, pane)
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

func TestLongRunIsToldAtTheBoundAndNotBefore(t *testing.T) {
	f := newLongRunRig(t)
	f.seed(t, "j", nil)
	f.run(2*time.Hour-time.Minute, "")
	f.want(t, 0)
	f.run(2*time.Hour, "")
	f.want(t, 1)
	args := f.findings()[0]
	if emitArg(args, "--kind") != "lane.event" || emitArg(args, "--lane") != "owner" || emitArg(args, "--event-id") != "long-run-j" ||
		emitArg(args, "--inbox-root") != filepath.Dir(f.a.Jobs) || slices.Contains(args, "--pane") {
		t.Fatalf("notice = %q", args)
	}
}

// Rows 1 to 3 and 7 of the table: each case changes one thing about a job that
// is otherwise told three hours after its start.
func TestLongRunConditions(t *testing.T) {
	const hour = time.Hour
	add := func(kind string, p map[string]any) func(*testing.T, *longRunRig) {
		return func(t *testing.T, f *longRunRig) { f.record(t, "j", kind, p, f.start.Add(time.Minute)) }
	}
	quota := func(reset time.Duration, final bool) func(*testing.T, *longRunRig) {
		return func(t *testing.T, f *longRunRig) {
			f.record(t, "j", "job.lost", map[string]any{"pane_id": "p-j", "reason": "quota_stop", "pool": "some-pool",
				"final": final, "reset_at": f.start.Add(reset).Format(time.RFC3339)}, f.start.Add(time.Minute))
		}
	}
	for _, tc := range []struct {
		name   string
		spawn  map[string]any
		change func(*testing.T, *longRunRig)
		told   bool
	}{
		{name: "nothing broken", told: true},
		{name: "1 a reviewer", spawn: map[string]any{"role": "reviewer"}},
		{name: "1 no tags field, an older release's job", spawn: map[string]any{"tags": nil}},
		{name: "1 reaped", change: add("job.reaped", nil)},
		{name: "1 spawned only under an earlier claim", change: add("job.reclaim", map[string]any{"owner_lane": "owner", "role": "implementer"})},
		{name: "2 completed", change: add("job.completed", nil)},
		{name: "2 escalated", change: add("job.escalate", nil)},
		{name: "2 lost", change: add("job.lost", map[string]any{"reason": "pane_gone", "final": true})},
		{name: "2 a final quota loss", change: quota(-hour, true)},
		{name: "2 completed under an earlier claim", change: func(t *testing.T, f *longRunRig) {
			add("job.completed", nil)(t, f)
			add("job.reclaim", map[string]any{"owner_lane": "owner", "role": "implementer"})(t, f)
			add("job.spawned", f.receipt("j", nil))(t, f)
		}},
		{name: "2 an announced quota stop is no report", change: quota(0, false), told: true},
		{name: "3 an unanswered decision", change: func(t *testing.T, f *longRunRig) { f.askAt(t, "p-j", f.start.Add(hour)) }},
		{name: "3 an answered decision", change: func(t *testing.T, f *longRunRig) {
			f.askAt(t, "p-j", f.start.Add(hour))
			add("job.decision_resumed", map[string]any{"event_id": "ask-1"})(t, f)
		}, told: true},
		{name: "3 a quota reset ahead", change: quota(4*hour, false)},
		{name: "7 told before", change: add(LongRunToldKind, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLongRunRig(t)
			f.seed(t, "j", tc.spawn)
			if tc.change != nil {
				tc.change(t, f)
			}
			f.run(3*hour, "")
			want := 0
			if tc.told {
				want = 1
			}
			if got := len(f.findings()); got != want {
				t.Fatalf("%d notices, want %d: %q; warnings %s", got, want, f.findings(), f.warnings())
			}
		})
	}
}

// Row 4: the start is the newest of the spawn, a quota resume and an announced
// quota reset, and a blender job has twice the bound.
func TestLongRunStartAndBound(t *testing.T) {
	const m = time.Minute
	for _, tc := range []struct {
		name   string
		spawn  map[string]any
		change func(*testing.T, *longRunRig)
		due    time.Duration
	}{
		{name: "blender", spawn: map[string]any{"tags": []string{"blender", "gpu"}}, due: 240 * m},
		{name: "another tag", spawn: map[string]any{"tags": []string{"unity"}}, due: 120 * m},
		{name: "a quota resume", change: func(t *testing.T, f *longRunRig) {
			f.record(t, "j", "job.reprompted", map[string]any{"reason": QuotaStopResumeReason}, f.start.Add(60*m))
		}, due: 180 * m},
		{name: "another re-prompt", change: func(t *testing.T, f *longRunRig) {
			f.record(t, "j", "job.reprompted", map[string]any{"reason": "owner"}, f.start.Add(60*m))
		}, due: 120 * m},
		{name: "an announced quota reset", change: func(t *testing.T, f *longRunRig) {
			f.record(t, "j", "job.lost", map[string]any{"reason": "quota_stop", "pool": "some-pool",
				"reset_at": f.start.Add(90 * m).Format(time.RFC3339)}, f.start.Add(30*m))
		}, due: 210 * m},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLongRunRig(t)
			f.seed(t, "j", tc.spawn)
			if tc.change != nil {
				tc.change(t, f)
			}
			f.run(tc.due-m, "")
			f.want(t, 0)
			f.run(tc.due, "")
			f.want(t, 1)
		})
	}
}

// Row 5: what counts as pushed.
func TestLongRunPushed(t *testing.T) {
	// elsewhere pushes a commit to branch from another clone, which the job's
	// clone then does not know.
	elsewhere := func(t *testing.T, f *longRunRig, branch string, at time.Time) {
		other := filepath.Join(t.TempDir(), "other")
		gitIn(t, filepath.Dir(other), "clone", "-q", f.origin, other)
		gitIn(t, other, "checkout", "-q", "-B", branch)
		f.commit(t, other, "other.txt", "other", at)
		gitIn(t, other, "push", "-q", "origin", branch)
	}
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *longRunRig)
		// want is a part of the notice; "" expects none.
		want string
	}{
		{name: "no commit and no branch on origin", want: "changed files 0, commits not pushed 0, "},
		{name: "a commit not pushed", setup: func(t *testing.T, f *longRunRig) {
			f.commit(t, f.clone, "work.txt", "work", f.start.Add(time.Hour))
		}, want: "commits not pushed 1, "},
		{name: "a new commit pushed", setup: func(t *testing.T, f *longRunRig) {
			f.commit(t, f.clone, "work.txt", "work", f.start.Add(time.Hour))
			f.push(t)
		}},
		{name: "pushed, then more commits", setup: func(t *testing.T, f *longRunRig) {
			f.commit(t, f.clone, "work.txt", "work", f.start.Add(time.Hour))
			f.push(t)
			f.commit(t, f.clone, "more.txt", "more", f.start.Add(2*time.Hour))
		}},
		{name: "a successor on a branch pushed before the start", setup: func(t *testing.T, f *longRunRig) {
			f.commit(t, f.clone, "work.txt", "work", f.start.Add(-time.Hour))
			f.push(t)
		}, want: "changed files 0, commits not pushed 0, "},
		{name: "a successor with its own commit", setup: func(t *testing.T, f *longRunRig) {
			f.commit(t, f.clone, "work.txt", "work", f.start.Add(-time.Hour))
			f.push(t)
			f.commit(t, f.clone, "more.txt", "more", f.start.Add(time.Hour))
		}, want: "commits not pushed 1, "},
		{name: "a head the clone does not know", setup: func(t *testing.T, f *longRunRig) {
			// Older than the start, so only being unknown counts it.
			elsewhere(t, f, "wk/job", f.start.Add(-time.Hour))
		}},
		{name: "detached head", setup: func(t *testing.T, f *longRunRig) {
			gitIn(t, f.clone, "checkout", "-q", "--detach")
			f.commit(t, f.clone, "work.txt", "work", f.start.Add(time.Hour))
		}, want: "since the start, no branch of its own (detached head), changed files 0, commits not pushed 1, "},
		{name: "the default branch", setup: func(t *testing.T, f *longRunRig) {
			gitIn(t, f.clone, "checkout", "-q", "-B", "main")
			elsewhere(t, f, "main", f.start.Add(time.Hour))
		}, want: "since the start, no branch of its own (on the default branch main), changed files 0, commits not pushed 0, "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLongRunRig(t)
			f.seed(t, "j", nil)
			if tc.setup != nil {
				tc.setup(t, f)
			}
			f.run(3*time.Hour, "")
			if tc.want == "" {
				f.want(t, 0)
				if got := f.warnings(); got != "" {
					t.Fatalf("warnings = %q", got)
				}
				return
			}
			f.want(t, 1)
			if text := emitArg(f.findings()[0], "--text"); !strings.Contains(text, tc.want) {
				t.Fatalf("notice text = %q, want %q", text, tc.want)
			}
		})
	}
}

// Row 5 asks again: a job that had pushed nothing and then pushes is not told.
func TestLongRunAsksAgainUntilTold(t *testing.T) {
	f := newLongRunRig(t)
	f.seed(t, "j", nil)
	f.commit(t, f.clone, "work.txt", "work", f.start.Add(time.Hour))
	f.push(t)
	f.run(3*time.Hour, "")
	f.want(t, 0)
	// The work moves to a branch origin does not have.
	gitIn(t, f.clone, "checkout", "-q", "-b", "wk/next")
	f.run(4*time.Hour, "")
	f.want(t, 1)
}

// Row 6: a read that fails sends nothing and warns once an hour per job.
func TestLongRunUnreadableCheckoutWaits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		spawn   map[string]any
		setup   func(*testing.T, *longRunRig)
		warning string
	}{
		{name: "ls-remote fails", setup: func(t *testing.T, f *longRunRig) {
			gitIn(t, f.clone, "remote", "set-url", "origin", filepath.Join(f.origin, "gone"))
		}, warning: "git ls-remote exited "},
		{name: "ls-remote fails on a detached head", setup: func(t *testing.T, f *longRunRig) {
			gitIn(t, f.clone, "checkout", "-q", "--detach")
			gitIn(t, f.clone, "remote", "remove", "origin")
		}, warning: "git ls-remote exited "},
		{name: "cwd gone", spawn: map[string]any{"cwd": "/nonexistent/panewire-long-run"}, warning: "cwd unreadable"},
		{name: "no cwd", spawn: map[string]any{"cwd": nil}, warning: "no cwd recorded"},
		{name: "no git work tree", setup: func(t *testing.T, f *longRunRig) {
			if err := os.RemoveAll(filepath.Join(f.clone, ".git")); err != nil {
				t.Fatal(err)
			}
		}, warning: "cwd is no git work tree"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLongRunRig(t)
			f.seed(t, "j", tc.spawn)
			if tc.setup != nil {
				tc.setup(t, f)
			}
			warned := func(n int) {
				t.Helper()
				f.want(t, 0)
				if got := f.warnings(); strings.Count(got, "long run of job j not judged: ") != n || !strings.Contains(got, tc.warning) {
					t.Fatalf("at %s: warnings = %q, want %d of %q", f.now.Sub(f.start), got, n, tc.warning)
				}
			}
			f.run(3*time.Hour, "")
			warned(1)
			f.run(3*time.Hour+59*time.Minute, "")
			warned(1)
			f.run(4*time.Hour, "")
			warned(2)
		})
	}
}

// The whole line, and what follows it: nothing more, whether the sweeper lives
// on or is restarted. The step types into no pane, closes none and ends no job.
func TestLongRunLineAndOnce(t *testing.T) {
	f := newLongRunRig(t)
	f.seed(t, "j", nil)
	subject := "Wire the long run notice through the node's own pass\nso that the owner lane hears of a worker with nothing pushed before a stop loses the work it holds"
	short := f.commit(t, f.clone, "work.txt", subject, f.start.Add(80*time.Minute))
	for name, body := range map[string]string{"work.txt": "changed\n", "new.txt": "new\n"} {
		if err := os.WriteFile(filepath.Join(f.clone, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	before, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	f.run(2*time.Hour+5*time.Minute, "")
	f.want(t, 1)
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	// The subject is one line, cut at 120 bytes.
	cut := "Wire the long run notice through the node's own pass so that the owner lane hears of a worker with nothing pushed before…"
	want := "[panewire] long run with nothing pushed: job j, task 7, host " + host + ", pane p-j, 2h05m since the start, changed files 2, commits not pushed 1, last commit " +
		short + " \"" + cut + "\" (0h45m old), nothing was stopped"
	if text := emitArg(f.findings()[0], "--text"); text != want {
		t.Fatalf("notice text = %q\nwant          %q", text, want)
	}
	f.run(3*time.Hour, "")
	f.want(t, 1)
	f.restart()
	f.run(30*time.Hour, "")
	f.want(t, 1)
	after, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if after.Terminal || after.Reaped || after.Ended != "" || len(after.Events) != len(before.Events)+1 {
		t.Fatalf("job changed: %+v", after)
	}
	for _, c := range f.runner.Calls {
		if c.Name != "git" && (c.Name != "panewire" || c.Args[0] != "emit") {
			t.Fatalf("the step ran %s %q", c.Name, c.Args)
		}
	}
}

func TestLongRunFailedEmitRetriesAfterAnHour(t *testing.T) {
	f := newLongRunRig(t)
	f.seed(t, "j", nil)
	healthy := f.runner.Do
	f.emitAnswers(Result{Code: 1, Err: "emit: event file could not be written"})
	for _, step := range []struct {
		after time.Duration
		emits int
	}{{2 * time.Hour, 1}, {3*time.Hour - time.Second, 1}, {3 * time.Hour, 2}} {
		f.run(step.after, "")
		if len(f.findings()) != step.emits || len(f.staleRecords("j")) != 0 {
			t.Fatalf("at %s: %d emits", step.after, len(f.findings()))
		}
		if events, err := f.a.events("j"); err != nil || len(events) != 2 {
			t.Fatalf("at %s: %d events %v", step.after, len(events), err)
		}
	}
	f.runner.Do = healthy
	f.emitAnswers(Result{Code: 1, Err: "emit: duplicate event_id"})
	f.run(4*time.Hour, "")
	if events, err := f.a.events("j"); err != nil || len(events) != 3 || events[2].Kind != LongRunToldKind || len(f.findings()) != 3 {
		t.Fatalf("a duplicate did not count as sent: %d emits, %v", len(f.findings()), err)
	}
}

func TestLongRunWithNoOwnerLaneTellsTheDesk(t *testing.T) {
	f := newLongRunRig(t)
	f.record(t, "j", "job.claim", map[string]any{"role": "implementer"}, f.start)
	f.record(t, "j", "job.spawned", f.receipt("j", nil), f.start)
	f.run(2*time.Hour, "")
	f.want(t, 1)
	args := f.findings()[0]
	if emitArg(args, "--lane") != "operator-desk" || !strings.Contains(emitArg(args, "--text"), "job j, no task, ") {
		t.Fatalf("notice = %q", args)
	}
}

// The setting: off, another bound, tag bounds of its own, the longest match.
func TestLongRunSetting(t *testing.T) {
	const m = time.Minute
	blender := map[string]any{"tags": []string{"blender"}}
	gpu := map[string]any{"tags": []string{"gpu"}}
	for _, tc := range []struct {
		name, setting string
		spawn         map[string]any
		// due is when the job is told; 0 is never.
		due time.Duration
	}{
		{name: "empty object", setting: `{}`, due: 120 * m},
		{name: "null", setting: `null`, due: 120 * m},
		{name: "off", setting: `{"off":true}`},
		{name: "not off", setting: `{"off":false}`, due: 120 * m},
		{name: "another bound", setting: `{"bound_minutes":45}`, due: 45 * m},
		{name: "the default blender bound stays", setting: `{"bound_minutes":45}`, spawn: blender, due: 240 * m},
		{name: "the longest wins", setting: `{"bound_minutes":300}`, spawn: blender, due: 300 * m},
		{name: "tag bounds replace the defaults", setting: `{"tag_bound_minutes":{"gpu":180}}`, spawn: blender, due: 120 * m},
		{name: "a tag bound", setting: `{"tag_bound_minutes":{"gpu":180}}`, spawn: gpu, due: 180 * m},
		{name: "no tag bounds", setting: `{"tag_bound_minutes":{}}`, spawn: blender, due: 120 * m},
		{name: "an unknown key is ignored", setting: `{"bound_minutes":45,"later_key":1}`, due: 45 * m},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLongRunRig(t)
			f.seed(t, "j", tc.spawn)
			if tc.due == 0 {
				f.run(30*time.Hour, tc.setting)
				f.want(t, 0)
				return
			}
			f.run(tc.due-m, tc.setting)
			f.want(t, 0)
			f.run(tc.due, tc.setting)
			f.want(t, 1)
		})
	}
}

func TestLongRunInvalidSettingWarnsOnceAndUsesTheDefaults(t *testing.T) {
	for _, setting := range []string{
		`"off"`, `{"off":"yes"}`, `{"off":true,"bound_minutes":0}`, `{"bound_minutes":-5}`, `{"bound_minutes":1.5}`,
		`{"bound_minutes":999999999999999999}`, `{"tag_bound_minutes":{"blender":0}}`, `{"tag_bound_minutes":{"Blender":300}}`,
		`{"tag_bound_minutes":[240]}`,
	} {
		t.Run(setting, func(t *testing.T) {
			f := newLongRunRig(t)
			f.seed(t, "j", nil)
			f.run(2*time.Hour-time.Minute, setting)
			f.run(2*time.Hour-time.Minute, setting)
			f.want(t, 0)
			f.run(2*time.Hour, setting)
			f.want(t, 1)
			if got := f.warnings(); strings.Count(got, "long_run_notice is invalid, the defaults apply") != 1 {
				t.Fatalf("warnings = %q", got)
			}
		})
	}
}

// The record is the node's own note: every reader that skips the stale-pane
// record skips it through the one predicate. The readers themselves are tested
// with both kinds beside the stale-pane record's tests.
func TestLongRunRecordIsANodeNote(t *testing.T) {
	for _, kind := range []string{StalePaneToldKind, LongRunToldKind} {
		if !NodeNoteKind(kind) {
			t.Errorf("%s is no node note", kind)
		}
	}
	for _, kind := range []string{"job.spawned", "job.completed", "job.lost", "job.reprompted", paneSweepEndIntentKind, ""} {
		if NodeNoteKind(kind) {
			t.Errorf("%q is a node note", kind)
		}
	}
	at := func(kind string, minute int) Event {
		return Event{Kind: kind, name: fmt.Sprintf("%05d-%s.json", minute, kind), when: staleStart.Add(time.Duration(minute) * time.Minute)}
	}
	seen := Job{Events: []Event{at("job.claim", 1), at("job.spawned", 2)}}
	noted := Job{Events: append(slices.Clone(seen.Events), at(LongRunToldKind, 3))}
	if last, kind := paneLedgerActivity(noted.Events); !last.Equal(seen.Events[1].when) || kind != "job.spawned" {
		t.Errorf("activity %v %s", last, kind)
	}
	// A leftover shell judged before the record is still the same shell.
	if !paneSweepSameRecords(seen, noted) {
		t.Error("the record changed a leftover shell's records")
	}
}

// job.spawned carries the request's tags, sorted, and an empty list for none.
func TestLongRunSpawnReceiptCarriesTheTags(t *testing.T) {
	for _, tc := range []struct {
		name      string
		spawn     Spawn
		wantJSONs string
	}{
		{"none", Spawn{}, `[]`},
		{"sorted once each", Spawn{Tags: "unity, blender,unity"}, `["blender","unity"]`},
		{"carried over ssh", Spawn{delegatedTags: "gpu,blender"}, `["blender","gpu"]`},
	} {
		got, err := json.Marshal(requestTags(tc.spawn))
		if err != nil || string(got) != tc.wantJSONs {
			t.Errorf("%s: %s %v, want %s", tc.name, got, err, tc.wantJSONs)
		}
	}
	a, s, _, _ := cmdFixture(t)
	s.Tags = "blender"
	if err := a.Spawn(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	j, err := a.job(s.Job)
	if err != nil {
		t.Fatal(err)
	}
	if got := jsonText(t, j.Receipt["tags"]); got != `["blender"]` {
		t.Fatalf("receipt tags = %s", got)
	}
}

// An SSH delegation carries the tags beside its envelope, which an older host
// decodes strictly; a request with none sends the command it always did.
func TestLongRunDelegationCarriesTheTags(t *testing.T) {
	for tags, want := range map[string]string{
		"":      "env HERDR_SESSION='worker' panewire _spawn-stdin",
		"unity": "env HERDR_SESSION='worker' PANEWIRE_DELEGATED_TAGS='unity' panewire _spawn-stdin",
	} {
		a, s, runner := remoteFixture(t, &fakePlacementSource{hosts: []HostView{{Name: "h1", Connected: true, LoadRatio: ptrF(0.1)}}}, &fakeWaker{}, "2026-01-01T00:00:00Z", func(string) Result {
			return Result{Out: "OK pane=w:p1 job=job-a\n"}
		})
		a.Config.Hosts = map[string]map[string]any{"h1": {"tags": "unity"}}
		a.Config.HostOrder = []string{"h1"}
		s.Tags = tags
		if handled, _, err := a.placeAuto(context.Background(), s, "brief"); err != nil || !handled {
			t.Fatalf("%q: %v", tags, err)
		}
		var commands, inputs []string
		for _, c := range runner.Calls {
			if c.Name == "ssh" && strings.Contains(strings.Join(c.Args, " "), "_spawn-stdin") {
				commands, inputs = append(commands, c.Args[len(c.Args)-1]), append(inputs, c.Input)
			}
		}
		if len(commands) != 1 || commands[0] != want || strings.Contains(inputs[0], `"unity"`) {
			t.Fatalf("%q: commands %q", tags, commands)
		}
	}
}
