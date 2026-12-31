package panewire

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"reflect"
	"strings"
	"time"
)

// The read-only eligibility check for a pool hand-over (docs/quota-stop.md).
// The same check runs again within pane.close_op, bound to the saved commit.
const (
	nodeCommandHandoverCheck   = "worktree.handover_check"
	hubCapabilityHandoverCheck = "handover_check_v1"
	handoverCheckOK            = "ok"
	handoverDirty              = "dirty_worktree"
	handoverUnpushed           = "unpushed_commits"
	handoverBranchMismatch     = "branch_mismatch"
	handoverGitFailed          = "git_failed"
	handoverGitUnread          = "git_unread"
	// handoverQuestionOpen: the pane's job holds an open question, so an idle
	// pane is waiting for an answer and was left open (hk 7362). The pane-state
	// reason is handoverPaneChanged (node_handover_snapshot.go).
	handoverQuestionOpen = "question_open"
)

type nodeHandoverCheckArgs struct {
	Job    string `json:"job"`
	Cwd    string `json:"cwd"`
	Origin string `json:"origin"`
	Branch string `json:"branch"`
}

type nodeHandoverCheckResult struct {
	Outcome string `json:"outcome"`
	Top     string `json:"top,omitempty"`
	Branch  string `json:"branch,omitempty"`
	Pushed  string `json:"pushed,omitempty"`
}

func validNodeHandoverCheckArgs(args nodeHandoverCheckArgs) bool {
	return validNodeJobName(args.Job) && validNodeCommandPath(args.Cwd) && args.Origin != "" && validNodeRefName(args.Branch)
}

func validNodeHandoverCheckResult(result nodeHandoverCheckResult) bool {
	switch result.Outcome {
	case handoverCheckOK:
		return validNodeCommandPath(result.Top) && validNodeRefName(result.Branch) && nodeShaPattern.MatchString(result.Pushed)
	case handoverDirty, handoverUnpushed, handoverBranchMismatch, handoverGitFailed, handoverGitUnread, nodeCaptureNotAJob:
		return reflect.DeepEqual(result, nodeHandoverCheckResult{Outcome: result.Outcome})
	}
	return false
}

func (client *HubClient) nodeHandoverCheck(ctx context.Context, args nodeHandoverCheckArgs) (any, string) {
	job, _, found, err := client.openNodeJobDir(args.Job)
	switch {
	case errors.Is(err, errNodeJobsRootUnset):
		return nil, "jobs_root_unset"
	case err != nil:
		return nil, "worktree_unavailable"
	case !found:
		return nodeHandoverCheckResult{Outcome: nodeCaptureNotAJob}, ""
	}
	defer job.Close()
	target, err := readNodeCloseTarget(job)
	if err != nil || !target.receipt || target.ended {
		return nodeHandoverCheckResult{Outcome: handoverGitFailed}, ""
	}
	return client.handoverCheckTarget(ctx, args, target), ""
}

// nodeHandoverPrepared holds the remote tip and worktree identity obtained
// before the final pane look. The local check compares HEAD with this tip.
type nodeHandoverPrepared struct {
	args                 nodeHandoverCheckArgs
	top, tip, receiptCwd string
}

// handoverReadFailure is a git read of a hand-over check that failed rather
// than answered: the command returned an error, or its context ended. It holds
// no argument and no output, so it can be logged.
type handoverReadFailure struct {
	subcommand string
	elapsed    time.Duration
	err        error // git's error; nil when only the context ended
	ctxErr     error // set when the context the read ran under had ended
}

// handoverRead runs one git command of a hand-over check.
func handoverRead(ctx context.Context, git relayCommandRunner, args ...string) (string, *handoverReadFailure) {
	start := time.Now()
	out, err := git(ctx, args...)
	if err == nil && ctx.Err() == nil {
		return string(out), nil
	}
	return "", &handoverReadFailure{subcommand: nodeGitSubcommand(args), elapsed: time.Since(start), err: err, ctxErr: ctx.Err()}
}

// The two halves of a hand-over check, as a failed read's log names them.
const (
	handoverHalfPrepare = "prepare"
	handoverHalfLocal   = "local"
)

// handoverTries runs one half of a hand-over check and, when a git read in it
// failed while ctx, the command's own context, is still alive, runs the whole
// half once more (hk 10328; docs/node-commands.md). run stores the half's
// answer, so the last run's is the one that counts. beforeRetry, when set, runs
// ahead of the second run and can refuse it. Each failed read logs one WARN.
// The result is true only if both runs ended in a read failure.
func handoverTries(ctx context.Context, job, half string, beforeRetry func() bool, run func() *handoverReadFailure) bool {
	warn := func(failed *handoverReadFailure, try int) {
		slog.Warn("hand-over git read failed", "job", job, "half", half, "git", failed.subcommand,
			"elapsed_ms", failed.elapsed.Milliseconds(), "timeout", errors.Is(failed.ctxErr, context.DeadlineExceeded), "try", try)
	}
	failed := run()
	if failed == nil {
		return false
	}
	warn(failed, 1)
	if ctx.Err() != nil || beforeRetry != nil && !beforeRetry() {
		return false
	}
	// beforeRetry reads for itself, so ctx may have ended during it.
	if ctx.Err() != nil {
		return false
	}
	if failed = run(); failed != nil {
		warn(failed, 2)
		return true
	}
	return false
}

// handoverSameRepo reports whether the worktree's origin remote and the
// origin a hand-over names are the same repository: the clone-identity rule
// of worktree.prepare (nodeCloneRepoMatch), plus the checks' own tolerance —
// a remote and an origin that are exactly equal once the remote is trimmed
// stay the same even when they do not parse, as the checks always compared
// them (hk 11237).
func handoverSameRepo(remote, origin string) bool {
	return strings.TrimSpace(remote) == origin || nodeCloneRepoMatch(remote, origin)
}

// handoverOriginMismatch logs the refusal of an origin check: the job and
// the check half, never the URLs, which can hold credentials.
func handoverOriginMismatch(job, half string) {
	slog.Warn("hand-over origin mismatch", "job", job, "half", half)
}

// handoverIdentity validates the worktree root, branch, origin and the
// receipt's worktree, with local reads only. Nothing here writes the checkout.
// A failed read is answered git_failed and returned for the caller to retry.
func (client *HubClient) handoverIdentity(ctx context.Context, args nodeHandoverCheckArgs, target *nodeCloseTarget) (nodeHandoverPrepared, string, *handoverReadFailure) {
	git := client.nodeGitRunner()
	read := func(dir string, gitArgs ...string) (string, *handoverReadFailure) {
		return handoverRead(ctx, git, append([]string{"-C", dir}, gitArgs...)...)
	}
	refuse := func(reason string) (nodeHandoverPrepared, string, *handoverReadFailure) {
		return nodeHandoverPrepared{}, reason, nil
	}
	unread := func(failed *handoverReadFailure) (nodeHandoverPrepared, string, *handoverReadFailure) {
		return nodeHandoverPrepared{}, handoverGitFailed, failed
	}
	top, failed := read(args.Cwd, "rev-parse", "--show-toplevel")
	if failed != nil {
		return unread(failed)
	}
	top = strings.TrimSpace(top)
	if !validNodeCommandPath(top) {
		return refuse(handoverGitFailed)
	}
	// symbolic-ref's own error is its answer for a detached HEAD; only an
	// ended context makes it a failed read.
	branch, failed := read(top, "symbolic-ref", "--quiet", "--short", "HEAD")
	if failed != nil && failed.ctxErr != nil {
		return unread(failed)
	}
	if failed != nil || strings.TrimSpace(branch) != args.Branch {
		return refuse(handoverBranchMismatch)
	}
	origin, failed := read(top, "remote", "get-url", "origin")
	if failed != nil {
		return unread(failed)
	}
	if !handoverSameRepo(origin, args.Origin) {
		handoverOriginMismatch(args.Job, handoverHalfPrepare)
		return refuse(handoverGitFailed)
	}
	prepared := nodeHandoverPrepared{args: args, top: top}
	if target != nil {
		if !validNodeCommandPath(target.cwd) {
			return refuse(handoverGitFailed)
		}
		out, failed := read(target.cwd, "rev-parse", "--show-toplevel")
		if failed != nil {
			return unread(failed)
		}
		want, err1 := filepath.EvalSymlinks(strings.TrimSpace(out))
		got, err2 := filepath.EvalSymlinks(top)
		if err1 != nil || err2 != nil || want != got {
			return refuse(handoverGitFailed)
		}
		prepared.receiptCwd = target.cwd
	}
	return prepared, "", nil
}

var handoverRemoteTimeout = 8 * time.Second

// The branch check and the snapshot close guard both retry the prepare
// half. Bound a single remote read so a hung first probe leaves time for it.
func (client *HubClient) handoverRemoteRead(ctx context.Context, dir, ref string) (string, *handoverReadFailure) {
	remote, cancel := context.WithTimeout(ctx, handoverRemoteTimeout)
	defer cancel()
	return handoverRead(remote, client.nodeGitRunner(), "-C", dir, "ls-remote", "origin", ref)
}

// handoverPrepare does the identity checks and the network read before the
// final pane look.
func (client *HubClient) handoverPrepare(ctx context.Context, args nodeHandoverCheckArgs, target *nodeCloseTarget) (nodeHandoverPrepared, string, *handoverReadFailure) {
	prepared, reason, failed := client.handoverIdentity(ctx, args, target)
	if reason != "" {
		return nodeHandoverPrepared{}, reason, failed
	}
	out, failed := client.handoverRemoteRead(ctx, prepared.top, "refs/heads/"+args.Branch)
	if failed != nil {
		return nodeHandoverPrepared{}, handoverGitFailed, failed
	}
	fields := strings.Fields(out)
	if len(fields) != 2 || fields[1] != "refs/heads/"+args.Branch || !nodeShaPattern.MatchString(fields[0]) {
		return nodeHandoverPrepared{}, handoverUnpushed, nil
	}
	prepared.tip = strings.ToLower(fields[0])
	return prepared, "", nil
}

// handoverCheckLocal uses only local Git reads. It inspects every populated
// submodule because its index can hide changes from the superproject's status.
func (client *HubClient) handoverCheckLocal(ctx context.Context, prepared nodeHandoverPrepared) (nodeHandoverCheckResult, *handoverReadFailure) {
	refuse := func(reason string) (nodeHandoverCheckResult, *handoverReadFailure) {
		return nodeHandoverCheckResult{Outcome: reason}, nil
	}
	unread := func(failed *handoverReadFailure) (nodeHandoverCheckResult, *handoverReadFailure) {
		return nodeHandoverCheckResult{Outcome: handoverGitFailed}, failed
	}
	git := client.nodeGitRunner()
	read := func(dir string, gitArgs ...string) (string, *handoverReadFailure) {
		// A configured fsmonitor hook can invoke arbitrary slow work: the last
		// check uses Git's local view, within the caller's deadline.
		return handoverRead(ctx, git, append([]string{"-C", dir, "-c", "core.fsmonitor=false"}, gitArgs...)...)
	}
	args, top := prepared.args, prepared.top
	current, failed := read(args.Cwd, "rev-parse", "--show-toplevel")
	if failed != nil {
		return unread(failed)
	}
	if strings.TrimSpace(current) != top {
		return refuse(handoverGitFailed)
	}
	if prepared.receiptCwd != "" {
		current, failed = read(prepared.receiptCwd, "rev-parse", "--show-toplevel")
		if failed != nil {
			return unread(failed)
		}
		if strings.TrimSpace(current) != top {
			return refuse(handoverGitFailed)
		}
	}
	branch, failed := read(top, "symbolic-ref", "--quiet", "--short", "HEAD")
	if failed != nil && failed.ctxErr != nil {
		return unread(failed)
	}
	if failed != nil || strings.TrimSpace(branch) != args.Branch {
		return refuse(handoverBranchMismatch)
	}
	origin, failed := read(top, "remote", "get-url", "origin")
	if failed != nil {
		return unread(failed)
	}
	if !handoverSameRepo(origin, args.Origin) {
		handoverOriginMismatch(args.Job, handoverHalfLocal)
		return refuse(handoverGitFailed)
	}
	submodules, failed := read(top, "submodule", "foreach", "--quiet", "--recursive", `printf '%s\0' "$PWD"`)
	if failed != nil {
		return unread(failed)
	}
	dirs := append([]string{top}, strings.Split(submodules, "\x00")...)
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		status, failed := read(dir, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none")
		if failed != nil {
			return unread(failed)
		}
		if status != "" {
			return refuse(handoverDirty)
		}
		files, failed := read(dir, "ls-files", "-v", "-z")
		if failed != nil {
			return unread(failed)
		}
		for _, entry := range strings.Split(files, "\x00") {
			if len(entry) >= 2 && (entry[0] >= 'a' && entry[0] <= 'z' || entry[0] == 'S') {
				return refuse(handoverDirty)
			}
		}
	}
	head, failed := read(top, "rev-parse", "--verify", "HEAD^{commit}")
	if failed != nil {
		return unread(failed)
	}
	head = strings.ToLower(strings.TrimSpace(head))
	if !nodeShaPattern.MatchString(head) {
		return refuse(handoverGitFailed)
	}
	if head != prepared.tip {
		return refuse(handoverUnpushed)
	}
	return nodeHandoverCheckResult{Outcome: handoverCheckOK, Top: top, Branch: args.Branch, Pushed: prepared.tip}, nil
}

func (client *HubClient) handoverCheck(ctx context.Context, args nodeHandoverCheckArgs) nodeHandoverCheckResult {
	return client.handoverCheckBoth(ctx, args, nil)
}

func (client *HubClient) handoverCheckTarget(ctx context.Context, args nodeHandoverCheckArgs, target nodeCloseTarget) nodeHandoverCheckResult {
	return client.handoverCheckBoth(ctx, args, &target)
}

// handoverCheckBoth runs the two halves, each with its one retry. The local
// half has no limit of its own here: ctx is the command's run budget.
func (client *HubClient) handoverCheckBoth(ctx context.Context, args nodeHandoverCheckArgs, target *nodeCloseTarget) nodeHandoverCheckResult {
	var prepared nodeHandoverPrepared
	var reason string
	if handoverTries(ctx, args.Job, handoverHalfPrepare, nil, func() (failed *handoverReadFailure) {
		prepared, reason, failed = client.handoverPrepare(ctx, args, target)
		return failed
	}) {
		return nodeHandoverCheckResult{Outcome: handoverGitUnread}
	}
	if reason != "" {
		return nodeHandoverCheckResult{Outcome: reason}
	}
	var check nodeHandoverCheckResult
	if handoverTries(ctx, args.Job, handoverHalfLocal, nil, func() (failed *handoverReadFailure) {
		check, failed = client.handoverCheckLocal(ctx, prepared)
		return failed
	}) {
		return nodeHandoverCheckResult{Outcome: handoverGitUnread}
	}
	return check
}
