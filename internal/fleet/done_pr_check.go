package fleet

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// The implementer checkout check of `panewire done` (hk 7997). An implementer
// job whose spawn recorded its checkout completes only when that checkout has
// no uncommitted tracked changes, its branch head is on origin, and an open or
// merged PR exists for the branch. `--no-pr --reason TEXT` records a deliberate
// no-PR outcome and waives the push and PR parts; the clean-worktree part still
// applies. A lookup that cannot be read (git or gh fails) warns and completion
// proceeds: an outage never blocks completion. Consult, reviewer and other
// roles are not checked. The contract is docs/config.md §"Implementer checkout
// check".

// doneCheckoutMaxPaths bounds how many dirty paths a refusal names.
const doneCheckoutMaxPaths = 10

// doneLookupTimeout bounds the gh PR lookup `done` makes.
const doneLookupTimeout = 30 * time.Second

// donePRReasonMaxBytes bounds the --reason text a no-PR outcome records.
const donePRReasonMaxBytes = 512

// doneCheckout refuses `done` for an implementer job whose recorded checkout
// does not pass the check. It returns nil for every other job, and when the
// checks pass or cannot be read.
func (a *App) doneCheckout(ctx context.Context, j Job, noPR bool) error {
	cwd := str(j.Receipt, "cwd")
	if cwd == "" || paneSweepRole(j) != "implementer" {
		return nil
	}
	var missing []string
	if dirty, err := a.doneDirtyPaths(ctx, cwd); err != nil {
		a.warn("done: clean-worktree check skipped for %s: %v", cwd, err)
	} else if len(dirty) > 0 {
		missing = append(missing, fmt.Sprintf("uncommitted tracked changes in %s (%s); commit them, then run done again", cwd, donePathList(dirty)))
	}
	if !noPR {
		missing = append(missing, a.donePRProblems(ctx, cwd)...)
	}
	if len(missing) == 0 {
		return nil
	}
	return fail(exitUsage, "done refused for job %s: %s", j.ID, strings.Join(missing, "; "))
}

// donePRProblems names what the checkout's branch lacks: its head on origin,
// and an open or merged PR. Each lookup is independent, so one that cannot be
// read warns while the other still decides.
func (a *App) donePRProblems(ctx context.Context, cwd string) []string {
	branch, head, err := a.doneBranchHead(ctx, cwd)
	if err != nil {
		a.warn("done: PR check skipped for %s: %v", cwd, err)
		return nil
	}
	if branch == "" {
		return []string{"the checkout is on a detached HEAD, so there is no branch to open a PR from"}
	}
	var problems []string
	pushed, err := a.doneHeadPushed(ctx, cwd, branch, head)
	switch {
	case err != nil:
		a.warn("done: push check skipped for branch %s: %v", branch, err)
	case !pushed:
		problems = append(problems, fmt.Sprintf("branch %s head %s is not on origin; push it", branch, head))
	}
	hasPR, err := a.doneHasPR(ctx, cwd, branch)
	switch {
	case err != nil:
		a.warn("done: PR lookup skipped for branch %s: %v", branch, err)
	case !hasPR:
		problems = append(problems, fmt.Sprintf("branch %s has no open or merged PR; open one, or record a deliberate no-PR outcome with --no-pr --reason TEXT", branch))
	}
	return problems
}

// doneDirtyPaths lists the tracked paths whose worktree bytes differ from
// HEAD. Untracked files are not tracked changes and never count.
func (a *App) doneDirtyPaths(ctx context.Context, cwd string) ([]string, error) {
	r := a.call(ctx, "git", "-C", cwd, "diff", "--no-ext-diff", "--name-only", "-z", "HEAD", "--")
	if r.Code != 0 {
		return nil, fmt.Errorf("git diff exited %d", r.Code)
	}
	var paths []string
	for _, p := range strings.Split(r.Out, "\x00") {
		if p != "" {
			paths = append(paths, p)
		}
	}
	return paths, nil
}

// doneBranchHead returns the checkout's branch ("" when HEAD is detached) and
// its head commit.
func (a *App) doneBranchHead(ctx context.Context, cwd string) (branch, head string, err error) {
	b := a.call(ctx, "git", "-C", cwd, "branch", "--show-current")
	if b.Code != 0 {
		return "", "", fmt.Errorf("git branch exited %d", b.Code)
	}
	h := a.call(ctx, "git", "-C", cwd, "rev-parse", "HEAD")
	if h.Code != 0 {
		return "", "", fmt.Errorf("git rev-parse exited %d", h.Code)
	}
	return strings.TrimSpace(b.Out), strings.TrimSpace(h.Out), nil
}

// doneHeadPushed reports whether origin's branch names exactly head. A branch
// that is not on origin is not pushed.
func (a *App) doneHeadPushed(ctx context.Context, cwd, branch, head string) (bool, error) {
	ref := "refs/heads/" + branch
	r := a.call(ctx, "git", "-C", cwd, "ls-remote", "--heads", "origin", ref)
	if r.Code != 0 {
		return false, fmt.Errorf("git ls-remote exited %d", r.Code)
	}
	for _, line := range strings.Split(r.Out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[1] == ref && fields[0] == head {
			return true, nil
		}
	}
	return false, nil
}

// doneHasPR reports whether the branch has an open or merged PR. The lookup
// runs in the checkout, so gh resolves the repository from its origin.
func (a *App) doneHasPR(ctx context.Context, cwd, branch string) (bool, error) {
	r := a.callCommand(ctx, "gh", Command{
		Name:    a.commandName("gh"),
		Args:    []string{"pr", "list", "--head", branch, "--state", "all", "--json", "number,state", "--limit", "100"},
		Dir:     cwd,
		Timeout: doneLookupTimeout,
	})
	if r.Code != 0 {
		return false, fmt.Errorf("gh pr list exited %d", r.Code)
	}
	var prs []struct {
		Number int    `json:"number"`
		State  string `json:"state"`
	}
	if err := json.Unmarshal([]byte(r.Out), &prs); err != nil {
		return false, fmt.Errorf("gh pr list output is not JSON: %v", err)
	}
	for _, pr := range prs {
		if s := strings.ToUpper(pr.State); s == "OPEN" || s == "MERGED" {
			return true, nil
		}
	}
	return false, nil
}

// noPRReason is the reason a deliberate no-PR outcome records in its job.completed
// event, "" when --no-pr was not given.
func noPRReason(noPR bool, reason string) string {
	if !noPR {
		return ""
	}
	return strings.TrimSpace(reason)
}

// donePathList names the paths of a refusal, at most doneCheckoutMaxPaths.
func donePathList(paths []string) string {
	if len(paths) <= doneCheckoutMaxPaths {
		return strings.Join(paths, ", ")
	}
	return fmt.Sprintf("%s, and %d more", strings.Join(paths[:doneCheckoutMaxPaths], ", "), len(paths)-doneCheckoutMaxPaths)
}
