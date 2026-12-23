package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// worktree.prune (docs/node-commands.md) removes stale registrations whose
// directory is gone: <common>/worktrees/<name> entries that git still lists
// but whose working tree no longer exists. It removes one registration at a
// time with `git worktree remove` (never --force, never a blanket
// `git worktree prune`) under the same per-clone lock as worktree.remove.

// nodeWorktreePruneMinOlderThanS is the smallest age a registration must reach
// before it may be pruned: one day.
const nodeWorktreePruneMinOlderThanS = 86400

// Kept reasons: the closed vocabulary a kept row carries.
const (
	nodePruneKeptLocked          = "locked"
	nodePruneKeptParentMissing   = "parent-missing"
	nodePruneKeptTooYoung        = "too-young"
	nodePruneKeptAgeUnreadable   = "age-unreadable"
	nodePruneKeptHeadUnreachable = "head-unreachable"
	nodePruneKeptPathUnreadable  = "path-unreadable"
	nodePruneKeptGitRefused      = "git-refused"
)

// nodePruneOK is the outcome of a prune that ran; every other outcome reuses
// an existing node outcome (busy, outside-work-root, git-failed, ...).
const nodePruneOK = "ok"

// nodePruneAdminFiles are the admin-dir files whose newest mtime says how
// recently a registration was used. Those that do not exist are skipped.
var nodePruneAdminFiles = []string{"gitdir", "HEAD", "index", filepath.Join("logs", "HEAD")}

type nodeWorktreePruneArgs struct {
	Common     string `json:"common"`
	OlderThanS int64  `json:"older_than_s"`
	DryRun     bool   `json:"dry_run"`
}

type nodeWorktreePruneKept struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

// nodeWorktreePruneResult is the ok reply. Its lists are never nil on the wire.
type nodeWorktreePruneResult struct {
	Outcome   string                  `json:"outcome"`
	Pruned    []string                `json:"pruned"`
	Kept      []nodeWorktreePruneKept `json:"kept"`
	Truncated bool                    `json:"truncated"`
}

// nodeWorktreePruneOutcome is every refusal reply: an outcome, and a retry
// hint only for busy.
type nodeWorktreePruneOutcome struct {
	Outcome     string `json:"outcome"`
	RetryAfterS int    `json:"retry_after_s,omitempty"`
}

// nodePruneRegistration is one <common>/worktrees/<name> admin directory and
// the working-tree path its gitdir file names.
type nodePruneRegistration struct {
	admin string
	path  string
}

func validNodeWorktreePruneResult(result nodeWorktreePruneResult) bool {
	if result.Pruned == nil || result.Kept == nil {
		return false
	}
	for _, path := range result.Pruned {
		if !validNodeCommandPath(path) {
			return false
		}
	}
	for _, kept := range result.Kept {
		if !validNodeCommandPath(kept.Path) || !validNodePruneKeptReason(kept.Reason) {
			return false
		}
	}
	return true
}

func validNodePruneKeptReason(reason string) bool {
	switch reason {
	case nodePruneKeptLocked, nodePruneKeptParentMissing, nodePruneKeptTooYoung, nodePruneKeptAgeUnreadable,
		nodePruneKeptHeadUnreachable, nodePruneKeptPathUnreadable, nodePruneKeptGitRefused:
		return true
	}
	return false
}

// validNodeWorktreePruneOutcome accepts only the refusal outcomes a prune may
// answer, and a retry hint only with busy.
func validNodeWorktreePruneOutcome(result nodeWorktreePruneOutcome) bool {
	switch result.Outcome {
	case nodeOutcomeBusy:
		return result.RetryAfterS > 0
	case nodeRemoveOutsideWorkRoot, nodeOutcomeGitFailed, nodeOutcomeGitTooOld, nodeOutcomeCancelled:
		return result.RetryAfterS == 0
	}
	return false
}

// nodeWorktreePruneCandidates lists every registration under commonDir with
// its admin directory and the path its gitdir names. An admin directory with
// no readable gitdir names no path, so it is skipped rather than guessed at.
func nodeWorktreePruneCandidates(commonDir string) ([]nodePruneRegistration, error) {
	root := filepath.Join(commonDir, "worktrees")
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var regs []nodePruneRegistration
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		admin := filepath.Join(root, entry.Name())
		raw, err := os.ReadFile(filepath.Join(admin, "gitdir"))
		if err != nil {
			slog.Warn("worktree.prune: registration has no readable gitdir; skipped", "admin", entry.Name())
			continue
		}
		gitFile := strings.TrimSpace(string(raw))
		if !filepath.IsAbs(gitFile) {
			gitFile = filepath.Join(admin, gitFile)
		}
		regs = append(regs, nodePruneRegistration{admin: admin, path: filepath.Dir(filepath.Clean(gitFile))})
	}
	return regs, nil
}

// nodePruneNewestUse is the newest mtime among the admin files that exist. An
// error other than not-exist means the age cannot be read.
func nodePruneNewestUse(admin string) (time.Time, error) {
	var newest time.Time
	for _, name := range nodePruneAdminFiles {
		info, err := os.Lstat(filepath.Join(admin, name))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return time.Time{}, err
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
	}
	if newest.IsZero() {
		return time.Time{}, fs.ErrNotExist
	}
	return newest, nil
}

// nodePruneHeadReachable reports whether the HEAD commit of a registration is
// reachable from a ref of the clone. An attached HEAD names a ref, which is
// reachable by definition when it exists. A HEAD that cannot be read or
// checked is not reachable.
func nodePruneHeadReachable(ctx context.Context, git relayCommandRunner, commonDir, admin string) bool {
	raw, err := os.ReadFile(filepath.Join(admin, "HEAD"))
	if err != nil {
		return false
	}
	head := strings.TrimSpace(string(raw))
	if ref, attached := strings.CutPrefix(head, "ref: "); attached {
		if !strings.HasPrefix(ref, "refs/") || !validNodeRefName(ref) {
			return false
		}
		_, err := git(ctx, "-C", commonDir, "show-ref", "--verify", "--quiet", ref)
		return err == nil
	}
	if !nodeShaPattern.MatchString(head) {
		return false
	}
	out, err := git(ctx, "-C", commonDir, "for-each-ref", "--count=1", "--contains", head, "--format=%(refname)")
	return err == nil && strings.TrimSpace(string(out)) != ""
}

// nodePruneKeptReason returns why a missing registration must stay, or "" when
// it may be pruned. The caller has already established that path is missing.
func nodePruneKeptReason(ctx context.Context, git relayCommandRunner, commonDir string, reg nodePruneRegistration, olderThanS int64, now time.Time) string {
	if _, err := os.Lstat(filepath.Join(reg.admin, "locked")); !errors.Is(err, fs.ErrNotExist) {
		// An unreadable lock file cannot prove the registration unlocked.
		return nodePruneKeptLocked
	}
	if _, err := os.Lstat(filepath.Dir(reg.path)); errors.Is(err, fs.ErrNotExist) {
		return nodePruneKeptParentMissing
	} else if err != nil {
		return nodePruneKeptPathUnreadable
	}
	newest, err := nodePruneNewestUse(reg.admin)
	if err != nil {
		return nodePruneKeptAgeUnreadable
	}
	// Whole seconds: a Duration of older_than_s seconds overflows int64 for
	// large values, which would turn the age guard off.
	if int64(now.Sub(newest)/time.Second) < olderThanS {
		return nodePruneKeptTooYoung
	}
	// A linked worktree's submodules keep their git directories under its admin
	// directory. Removing a missing worktree deletes them with it, and the
	// superproject HEAD does not show what they hold, so the registration stays.
	if _, err := os.Lstat(filepath.Join(reg.admin, "modules")); !errors.Is(err, fs.ErrNotExist) {
		return nodePruneKeptGitRefused
	}
	if !nodePruneHeadReachable(ctx, git, commonDir, reg.admin) {
		return nodePruneKeptHeadUnreachable
	}
	// The admin index is the only record of paths staged but never committed.
	// Removing the registration deletes it, so the row stays: git-refused is the
	// closed reason for a removal that would lose work (as for submodules).
	if staged, err := nodePruneStagedChanges(ctx, git, commonDir, reg.admin); err != nil || staged {
		return nodePruneKeptGitRefused
	}
	return ""
}

// nodePruneStagedChanges reports whether a registration's admin index records
// changes its HEAD commit lacks. A missing index records nothing. An error
// reading the state counts as staged: the row is kept, not pruned blind.
func nodePruneStagedChanges(ctx context.Context, git relayCommandRunner, commonDir, admin string) (bool, error) {
	if _, err := os.Lstat(filepath.Join(admin, "index")); errors.Is(err, fs.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	_, err := git(ctx, "--no-optional-locks", "--git-dir="+admin, "--work-tree="+filepath.Dir(commonDir), "diff-index", "--cached", "--quiet", "HEAD")
	if err == nil {
		return false, nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 {
		return true, nil
	}
	return false, err
}

// nodePruneMissing classifies a registration's working-tree path: missing (the
// only case prune considers), present (neither list), or unreadable.
func nodePruneMissing(path string) (missing bool, unreadable bool) {
	_, err := os.Lstat(path)
	switch {
	case err == nil:
		return false, false
	case errors.Is(err, fs.ErrNotExist):
		return true, false
	default:
		return false, true
	}
}

// nodePruneBudget tracks the encoded size of the reply so a long list is cut
// before the result exceeds nodeCommandMaxResultBytes. Pruning continues past
// a cut; only the reporting stops.
type nodePruneBudget struct {
	used int
	cut  bool
}

func newNodePruneBudget() nodePruneBudget {
	empty, _ := json.Marshal(nodeWorktreePruneResult{Outcome: nodePruneOK, Pruned: []string{}, Kept: []nodeWorktreePruneKept{}})
	// Slack for the truncated flag, which encodes one byte longer than false.
	return nodePruneBudget{used: len(empty) + 16}
}

// fits reports whether a row of encoded size cost can be added; a row that
// does not fit sets cut.
func (b *nodePruneBudget) fits(cost int) bool {
	if b.used+cost > nodeCommandMaxResultBytes {
		b.cut = true
		return false
	}
	b.used += cost
	return true
}

func nodePruneEncodedLen(v any) int {
	encoded, _ := json.Marshal(v)
	// +1 for the list separator the row takes in the reply.
	return len(encoded) + 1
}

func (client *HubClient) nodeWorktreePrune(ctx context.Context, args nodeWorktreePruneArgs) (any, string) {
	git := client.nodeGitRunner()
	if ok, err := nodeGitVersionOK(ctx, git); err != nil {
		return nodeWorktreePruneOutcome{Outcome: nodeOutcomeGitFailed}, ""
	} else if !ok {
		return nodeWorktreePruneOutcome{Outcome: nodeOutcomeGitTooOld}, ""
	}
	workRoot, err := client.nodeWorkRoot()
	if err != nil {
		return nil, "work_root_unset"
	}
	if !nodeCommonDirIsGit(args.Common) {
		return nil, "invalid_args"
	}
	if !nodePathWithin(workRoot, args.Common) {
		return nodeWorktreePruneOutcome{Outcome: nodeRemoveOutsideWorkRoot}, ""
	}
	commonDir, err := nodeGitCommonDir(ctx, git, args.Common)
	if err != nil {
		return nodeWorktreePruneOutcome{Outcome: nodeOutcomeGitFailed}, ""
	}
	// The registrations live in <commonDir>/worktrees: a symlink there that leads
	// out of the root would make foreign registrations candidates.
	if !nodePathWithin(workRoot, filepath.Join(commonDir, "worktrees")) {
		return nodeWorktreePruneOutcome{Outcome: nodeRemoveOutsideWorkRoot}, ""
	}
	// The git directory itself may be a symlink out of the root (a .git link in
	// a clone under the root): the registrations it names are not ours to prune.
	if !nodePathWithin(workRoot, commonDir) {
		return nodeWorktreePruneOutcome{Outcome: nodeRemoveOutsideWorkRoot}, ""
	}
	// The per-clone lock is named by the main checkout, as worktree.remove names
	// it: the parent of the common git directory.
	main := filepath.Dir(filepath.Clean(commonDir))
	if !nodePathWithin(workRoot, main) {
		return nodeWorktreePruneOutcome{Outcome: nodeRemoveOutsideWorkRoot}, ""
	}
	lockPath, err := nodeGitOpLockPath(main)
	if err != nil {
		return nodeWorktreePruneOutcome{Outcome: nodeOutcomeGitFailed}, ""
	}
	wait := client.nodeGitOpWait()
	release, err := acquireNodeGitOpLock(ctx, lockPath, wait)
	if err != nil {
		switch {
		case errors.Is(err, errNodeGitOpBusy):
			return nodeWorktreePruneOutcome{Outcome: nodeOutcomeBusy, RetryAfterS: nodeGitOpRetryAfter(wait)}, ""
		case errors.Is(err, errNodeGitOpCancelled):
			return nodeWorktreePruneOutcome{Outcome: nodeOutcomeCancelled}, ""
		}
		return nodeWorktreePruneOutcome{Outcome: nodeOutcomeGitFailed}, ""
	}
	defer release()

	regs, err := nodeWorktreePruneCandidates(commonDir)
	if err != nil {
		return nodeWorktreePruneOutcome{Outcome: nodeOutcomeGitFailed}, ""
	}
	now := client.nowUTC()
	result := nodeWorktreePruneResult{Outcome: nodePruneOK, Pruned: []string{}, Kept: []nodeWorktreePruneKept{}}
	budget := newNodePruneBudget()
	keep := func(path, reason string) {
		row := nodeWorktreePruneKept{Path: path, Reason: reason}
		if budget.fits(nodePruneEncodedLen(row)) {
			result.Kept = append(result.Kept, row)
		}
	}
	prunedRow := func(path string) {
		if budget.fits(nodePruneEncodedLen(path)) {
			result.Pruned = append(result.Pruned, path)
		}
	}
	for _, reg := range regs {
		if ctx.Err() != nil {
			// The run deadline ended the sweep before every registration was
			// examined: the list is cut, and a repeat run picks up the rest.
			result.Truncated = true
			slog.Warn("worktree.prune: run ended before every registration was examined", "common", args.Common)
			break
		}
		// A present path is in neither list. An unreadable one is kept.
		if missing, unreadable := nodePruneMissing(reg.path); unreadable {
			keep(reg.path, nodePruneKeptPathUnreadable)
			continue
		} else if !missing {
			continue
		}
		reason := nodePruneKeptReason(ctx, git, commonDir, reg, args.OlderThanS, now)
		if ctx.Err() != nil {
			// A git call the deadline killed reads as an empty answer, so the
			// reason above proves nothing: stop and report the run as cut.
			result.Truncated = true
			slog.Warn("worktree.prune: run ended during a registration check", "common", args.Common)
			break
		}
		if reason != "" {
			keep(reg.path, reason)
			continue
		}
		if args.DryRun {
			slog.Info("worktree.prune: dry run would prune missing registration", "path", reg.path)
			prunedRow(reg.path)
			continue
		}
		// The absence is checked again immediately before the removal: a
		// directory that reappeared since the listing is a present worktree.
		if missing, unreadable := nodePruneMissing(reg.path); unreadable {
			keep(reg.path, nodePruneKeptPathUnreadable)
			continue
		} else if !missing {
			continue
		}
		if _, err := git(ctx, "-C", commonDir, "worktree", "remove", reg.path); err != nil {
			if ctx.Err() != nil {
				// A removal the deadline killed is not git's refusal.
				result.Truncated = true
				slog.Warn("worktree.prune: run ended during a removal", "path", reg.path)
				break
			}
			slog.Warn("worktree.prune: git refused to remove missing registration", "path", reg.path)
			keep(reg.path, nodePruneKeptGitRefused)
			continue
		}
		slog.Info("worktree.prune: pruned missing registration", "path", reg.path)
		prunedRow(reg.path)
	}
	result.Truncated = result.Truncated || budget.cut
	return result, ""
}
