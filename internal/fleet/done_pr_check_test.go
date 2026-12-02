package fleet

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The implementer checkout check of `panewire done` (done_pr_check.go, hk
// 7997). git runs for real in a temp checkout whose branch is pushed to a bare
// origin; gh is a stub that answers from a file, and no GitHub request is made.

const (
	donePRNone   = `[]`
	donePROpen   = `[{"number":21,"state":"OPEN"}]`
	donePRMerged = `[{"number":21,"state":"MERGED"}]`
	donePRClosed = `[{"number":21,"state":"CLOSED"}]`
)

// donePRRepo is a checkout on branch wk/job, pushed to origin.
type donePRRepo struct {
	cwd    string
	origin string
}

func newDonePRRepo(t *testing.T) donePRRepo {
	t.Helper()
	if _, e := exec.LookPath("git"); e != nil {
		t.Skip("git is not installed")
	}
	root := t.TempDir()
	repo := donePRRepo{cwd: filepath.Join(root, "checkout"), origin: filepath.Join(root, "origin.git")}
	gitIn(t, root, "init", "-q", "--bare", repo.origin)
	gitIn(t, root, "init", "-q", repo.cwd)
	gitIn(t, repo.cwd, "remote", "add", "origin", repo.origin)
	repo.commit(t, "base.txt", "base\n")
	gitIn(t, repo.cwd, "push", "-q", "origin", "HEAD:refs/heads/main")
	gitIn(t, repo.cwd, "checkout", "-q", "-b", "wk/job")
	repo.commit(t, "work.txt", "work\n")
	gitIn(t, repo.cwd, "push", "-q", "origin", "wk/job")
	return repo
}

// commit adds a file with body and commits it on the checkout's branch.
func (r donePRRepo) commit(t *testing.T, name, body string) {
	t.Helper()
	if e := os.WriteFile(filepath.Join(r.cwd, name), []byte(body), 0600); e != nil {
		t.Fatal(e)
	}
	gitIn(t, r.cwd, "add", name)
	gitIn(t, r.cwd, "commit", "-q", "-m", "change "+name)
}

// dirty changes a tracked file without committing it.
func (r donePRRepo) dirty(t *testing.T) {
	t.Helper()
	if e := os.WriteFile(filepath.Join(r.cwd, "work.txt"), []byte("uncommitted\n"), 0600); e != nil {
		t.Fatal(e)
	}
}

// gitIn runs git in dir with a fixed identity and no signing.
func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	full := append([]string{"-c", "user.name=test", "-c", "user.email=test@example.test", "-c", "commit.gpgsign=false", "-c", "init.defaultBranch=main"}, args...)
	cmd := exec.Command("git", full...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// donePRStub is a gh that appends its argv to argvLog and prints answer. An
// empty answer makes it exit 1, as a gh outage does.
type donePRStub struct {
	path, argvLog, answerFile string
}

func newDonePRStub(t *testing.T, answer string) donePRStub {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake gh is a POSIX shell script")
	}
	dir := t.TempDir()
	s := donePRStub{path: filepath.Join(dir, "gh"), argvLog: filepath.Join(dir, "gh-argv"), answerFile: filepath.Join(dir, "answer")}
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + s.argvLog + "'\n[ -s '" + s.answerFile + "' ] || exit 1\ncat '" + s.answerFile + "'\n"
	if e := os.WriteFile(s.path, []byte(script), 0755); e != nil {
		t.Fatal(e)
	}
	s.set(t, answer)
	return s
}

// set changes what the stub answers from now on.
func (s donePRStub) set(t *testing.T, answer string) {
	t.Helper()
	if e := os.WriteFile(s.answerFile, []byte(answer), 0600); e != nil {
		t.Fatal(e)
	}
}

// ghCalls is the number of gh invocations so far.
func (s donePRStub) ghCalls() int {
	b, _ := os.ReadFile(s.argvLog)
	return strings.Count(string(b), "\n")
}

// doneGitRunner runs git and the gh stub for real and sends every other
// command to the rig's fake.
type doneGitRunner struct {
	fake *fakeRunner
	gh   string
}

func (r doneGitRunner) Run(ctx context.Context, c Command) Result {
	if c.Name == "git" || c.Name == r.gh {
		return ExecRunner{}.Run(ctx, c)
	}
	return r.fake.Run(ctx, c)
}

// newDonePRCase is a done rig whose job j was spawned with role in repo, with
// git and the gh stub running for real.
func newDonePRCase(t *testing.T, role string, repo donePRRepo, answer string) (*doneRig, donePRStub) {
	t.Helper()
	r := newDoneRig(t)
	gh := newDonePRStub(t, answer)
	r.a.Bins["gh"] = gh.path
	r.a.Runner = doneGitRunner{fake: r.f, gh: gh.path}
	putEvent(t, r.a, "j", "job.spawned", map[string]any{"pane_id": "w:p1", "tab_id": "w:t1", "label": "agent-a", "role": role, "cwd": repo.cwd, "family": "deepseek", "profile": "cmd-dsflash41"})
	r.write("report\n")
	return r, gh
}

// completions is the number of job.completed events the job has.
func (r *doneRig) completions() int {
	r.t.Helper()
	return len(r.events("job.completed"))
}

func TestDoneImplementerDirtyCheckoutIsRefused(t *testing.T) {
	repo := newDonePRRepo(t)
	repo.dirty(t)
	r, _ := newDonePRCase(t, "implementer", repo, donePROpen)
	before := r.hkCalls()
	err := r.done()
	if got := code(err); got != exitUsage {
		t.Fatalf("exit %d, want %d: %v", got, exitUsage, err)
	}
	if !strings.Contains(err.Error(), "work.txt") {
		t.Fatalf("the refusal does not name the dirty path: %v", err)
	}
	if n := r.completions(); n != 0 {
		t.Fatalf("a refused done recorded %d job.completed", n)
	}
	if got := r.hkCalls(); got != before {
		t.Fatalf("a refused done made %d hk calls", got-before)
	}
}

func TestDoneImplementerWithoutPRIsRefused(t *testing.T) {
	for name, answer := range map[string]string{"none": donePRNone, "closed": donePRClosed} {
		t.Run(name, func(t *testing.T) {
			r, _ := newDonePRCase(t, "implementer", newDonePRRepo(t), answer)
			err := r.done()
			if got := code(err); got != exitUsage {
				t.Fatalf("exit %d, want %d: %v", got, exitUsage, err)
			}
			if !strings.Contains(err.Error(), "branch wk/job has no open or merged PR") {
				t.Fatalf("the refusal does not name the branch: %v", err)
			}
			if n := r.completions(); n != 0 {
				t.Fatalf("a refused done recorded %d job.completed", n)
			}
		})
	}
}

func TestDoneImplementerUnpushedHeadIsRefused(t *testing.T) {
	repo := newDonePRRepo(t)
	repo.commit(t, "later.txt", "not pushed\n")
	r, _ := newDonePRCase(t, "implementer", repo, donePROpen)
	err := r.done()
	if got := code(err); got != exitUsage {
		t.Fatalf("exit %d, want %d: %v", got, exitUsage, err)
	}
	if !strings.Contains(err.Error(), "is not on origin") {
		t.Fatalf("the refusal does not say the head is unpushed: %v", err)
	}
	if strings.Contains(err.Error(), "no open or merged PR") {
		t.Fatalf("an open PR was reported missing: %v", err)
	}
}

// A clean, pushed checkout with an open or merged PR completes as before. An
// untracked file does not count as a change.
func TestDoneImplementerCleanPushedWithPRCompletes(t *testing.T) {
	for name, answer := range map[string]string{"open": donePROpen, "merged": donePRMerged} {
		t.Run(name, func(t *testing.T) {
			repo := newDonePRRepo(t)
			if e := os.WriteFile(filepath.Join(repo.cwd, "scratch.txt"), []byte("untracked\n"), 0600); e != nil {
				t.Fatal(e)
			}
			r, gh := newDonePRCase(t, "implementer", repo, answer)
			if err := r.done(); err != nil {
				t.Fatalf("a clean pushed checkout with a PR was refused: %v", err)
			}
			events := r.events("job.completed")
			if len(events) != 1 {
				t.Fatalf("job.completed events = %d, want 1", len(events))
			}
			if _, ok := events[0]["no_pr"]; ok {
				t.Fatalf("a PR-backed completion recorded no_pr: %v", events[0])
			}
			if gh.ghCalls() != 1 {
				t.Fatalf("gh was called %d times, want 1", gh.ghCalls())
			}
		})
	}
}

// --no-pr --reason waives the push and PR parts and records the reason, and gh
// is not asked at all.
func TestDoneNoPRReasonIsRecorded(t *testing.T) {
	r, gh := newDonePRCase(t, "implementer", newDonePRRepo(t), donePRNone)
	if err := r.done("--no-pr", "--reason", "  spike, not for merge  "); err != nil {
		t.Fatalf("--no-pr --reason was refused: %v", err)
	}
	events := r.events("job.completed")
	if len(events) != 1 {
		t.Fatalf("job.completed events = %d, want 1", len(events))
	}
	if events[0]["no_pr"] != true || events[0]["no_pr_reason"] != "spike, not for merge" {
		t.Fatalf("job.completed carries no_pr=%v no_pr_reason=%v", events[0]["no_pr"], events[0]["no_pr_reason"])
	}
	if gh.ghCalls() != 0 {
		t.Fatalf("gh was called %d times with --no-pr, want 0", gh.ghCalls())
	}
}

// --no-pr waives only the push and PR parts: a dirty checkout still refuses.
func TestDoneNoPRReasonStillRefusesDirtyCheckout(t *testing.T) {
	repo := newDonePRRepo(t)
	repo.dirty(t)
	r, _ := newDonePRCase(t, "implementer", repo, donePRNone)
	err := r.done("--no-pr", "--reason", "spike")
	if got := code(err); got != exitUsage {
		t.Fatalf("exit %d, want %d: %v", got, exitUsage, err)
	}
	if !strings.Contains(err.Error(), "work.txt") {
		t.Fatalf("the refusal does not name the dirty path: %v", err)
	}
	if n := r.completions(); n != 0 {
		t.Fatalf("a refused done recorded %d job.completed", n)
	}
}

// Consult and reviewer jobs are not checked, with or without a dirty checkout
// and no PR, as before.
func TestDoneNonImplementerIsNotChecked(t *testing.T) {
	for _, role := range []string{"reviewer", "consult"} {
		t.Run(role, func(t *testing.T) {
			repo := newDonePRRepo(t)
			repo.dirty(t)
			r, gh := newDonePRCase(t, role, repo, donePRNone)
			if err := r.done(); err != nil {
				t.Fatalf("a %s without a PR was refused: %v", role, err)
			}
			if gh.ghCalls() != 0 {
				t.Fatalf("gh was called %d times for a %s, want 0", gh.ghCalls(), role)
			}
		})
	}
}

// A gh outage warns and completion proceeds (acceptance 3). So does a
// checkout whose origin cannot be read, for the push part.
func TestDoneCheckoutLookupFailureWarnsAndProceeds(t *testing.T) {
	cases := map[string]func(t *testing.T, repo donePRRepo){
		"gh fails": func(t *testing.T, repo donePRRepo) {},
		"origin is gone": func(t *testing.T, repo donePRRepo) {
			gitIn(t, repo.cwd, "remote", "remove", "origin")
		},
	}
	for name, breakLookup := range cases {
		t.Run(name, func(t *testing.T) {
			repo := newDonePRRepo(t)
			breakLookup(t, repo)
			answer := donePROpen
			if name == "gh fails" {
				answer = ""
			}
			r, _ := newDonePRCase(t, "implementer", repo, answer)
			if err := r.done(); err != nil {
				t.Fatalf("a failed lookup refused the completion: %v", err)
			}
			if n := r.completions(); n != 1 {
				t.Fatalf("job.completed events = %d, want 1", n)
			}
			if warn := r.a.Err.(*bytes.Buffer).String(); !strings.Contains(warn, "skipped") {
				t.Fatalf("no warning for the failed lookup: %q", warn)
			}
		})
	}
}

// Once a completion is recorded, a rerun repairs receipts and is not judged
// again: the branch may have been merged and deleted since.
func TestDoneRerunAfterCompletionIsNotRejudged(t *testing.T) {
	repo := newDonePRRepo(t)
	r, gh := newDonePRCase(t, "implementer", repo, donePROpen)
	if err := r.done(); err != nil {
		t.Fatalf("first done: %v", err)
	}
	gitIn(t, repo.cwd, "push", "-q", "origin", "--delete", "wk/job")
	gh.set(t, donePRNone)
	if err := r.done(); err != nil {
		t.Fatalf("rerun after completion was refused: %v", err)
	}
	if out := r.stdout(); !strings.Contains(out, "duplicate=yes") {
		t.Fatalf("rerun out=%q, want a duplicate", out)
	}
}

// --no-pr and --reason belong to done alone, and --reason needs --no-pr with a
// non-blank reason of at most donePRReasonMaxBytes.
func TestDoneNoPRFlagUsage(t *testing.T) {
	long := strings.Repeat("r", donePRReasonMaxBytes+1)
	cases := map[string][]string{
		"no-pr alone":           {"--no-pr"},
		"reason alone":          {"--reason", "x"},
		"blank reason":          {"--no-pr", "--reason", "   "},
		"reason over the limit": {"--no-pr", "--reason", long},
		"reason with no-pr off": {"--no-pr=false", "--reason", "x"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			r, _ := newDonePRCase(t, "implementer", newDonePRRepo(t), donePRNone)
			if got := code(r.done(args...)); got != exitUsage {
				t.Fatalf("exit %d, want %d", got, exitUsage)
			}
			if n := r.completions(); n != 0 {
				t.Fatalf("a usage refusal recorded %d job.completed", n)
			}
		})
	}
	r, _ := newDonePRCase(t, "implementer", newDonePRRepo(t), donePRNone)
	err := r.a.lifecycle(context.Background(), "escalate", []string{"j", "--question", "q", "--no-pr", "--reason", "x"})
	if got := code(err); got != exitUsage {
		t.Fatalf("escalate --no-pr exit %d, want %d: %v", got, exitUsage, err)
	}
}

func TestDonePathListNamesAtMostTheLimit(t *testing.T) {
	if got := donePathList([]string{"a", "b"}); got != "a, b" {
		t.Fatalf("short list = %q", got)
	}
	var many []string
	for i := 0; i < doneCheckoutMaxPaths+2; i++ {
		many = append(many, fmt.Sprintf("f%02d", i))
	}
	got := donePathList(many)
	if !strings.HasSuffix(got, ", and 2 more") || strings.Contains(got, "f10") {
		t.Fatalf("long list = %q", got)
	}
}

// donePRTestHead is the head answerPRBackedCheckout reports when the runner it
// wraps has none.
const donePRTestHead = "1111111111111111111111111111111111111111"

// answerPRBackedCheckout makes a fake runner answer the implementer checkout
// check (done_pr_check.go) as a clean checkout of branch wk/job, pushed, with an
// open PR. It is for tests whose subject is not the check but whose job records
// a checkout: their fixture stands for one that passes. Every other command goes
// to the fake's own Do.
func answerPRBackedCheckout(t *testing.T, f *fakeRunner) {
	t.Helper()
	next := f.Do
	pass := func(c Command) Result {
		if next == nil {
			return Result{}
		}
		return next(c)
	}
	head := func(cwd string) string {
		out := strings.TrimSpace(pass(Command{Name: "git", Args: []string{"-C", cwd, "rev-parse", "HEAD"}}).Out)
		if out == "" {
			return donePRTestHead
		}
		return out
	}
	f.Do = func(c Command) Result {
		if c.Name == "gh" && len(c.Args) > 1 && c.Args[0] == "pr" && c.Args[1] == "list" {
			return Result{Out: donePROpen}
		}
		if c.Name == "git" && len(c.Args) >= 4 && c.Args[0] == "-C" {
			switch {
			case c.Args[2] == "branch" && c.Args[3] == "--show-current":
				return Result{Out: "wk/job\n"}
			case c.Args[2] == "rev-parse" && c.Args[3] == "HEAD":
				return Result{Out: head(c.Args[1]) + "\n"}
			case c.Args[2] == "ls-remote" && len(c.Args) >= 5 && c.Args[3] == "--heads":
				return Result{Out: head(c.Args[1]) + "\trefs/heads/wk/job\n"}
			}
		}
		return pass(c)
	}
}
