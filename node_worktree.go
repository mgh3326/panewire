package panewire

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"

	"github.com/mgh3326/panewire/internal/ctxwait"
	"github.com/mgh3326/panewire/internal/durable"
	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/harnessstate"
	"github.com/mgh3326/panewire/internal/herdrpanes"
	"github.com/mgh3326/panewire/internal/spawnargs"
	"github.com/mgh3326/panewire/internal/textbound"
)

// worktree.prepare, worktree.remove and quota.refresh (docs/node-commands.md,
// hk design design/2026-10-30/cross-host-jobs §5.3–5.6). The work root comes
// only from the node's own spawn.json `work_root`; every op touching one
// clone serializes on the per-clone lock <clone>.git-op.lock.
const (
	nodeGitOpLockWait = 60 * time.Second
	nodeGitOpLockPoll = 100 * time.Millisecond

	nodeOutcomeBusy      = "busy"
	nodeOutcomeDirty     = "dirty"
	nodeOutcomeGitFailed = "git-failed"
	nodeOutcomeGitTooOld = "git_too_old"
	nodeOutcomeCancelled = "cancelled"

	nodePreparePrepared        = "prepared"
	nodePrepareReused          = "reused"
	nodePrepareBranchElsewhere = "branch-elsewhere"
	nodePrepareShaMissing      = "sha-missing"
	nodePrepareOriginMismatch  = "origin-mismatch"
	// nodePrepareSuccessorStale and nodePrepareBranchInUse refuse a successor
	// spec checkout (hk 5118): origin advanced past the brief's commit, or
	// another worktree of the clone already holds the branch.
	nodePrepareSuccessorStale = "successor_stale"
	nodePrepareBranchInUse    = "branch_in_use"
	// nodePrepareJobDirLink refuses a job dir that is a link, or no longer the
	// directory prepare checked, before a git command that writes (hk 6402).
	// At every N: one refused spawn instead of two sharing a directory.
	nodePrepareJobDirLink = "job_dir_link"
)

// worktree.remove outcomes mirror the receipt reasons mergewake
// internal/reap reports today, verbatim.
const (
	nodeRemoveRemoved           = "removed"
	nodeRemoveWorktreeGone      = "worktree-gone"
	nodeRemoveWorktreeChanged   = "worktree-changed"
	nodeRemoveUnregistered      = "unregistered"
	nodeRemoveLocked            = "locked"
	nodeRemoveDetached          = "detached"
	nodeRemoveNotDetached       = "not_detached"
	nodeRemoveStatusCheckFailed = "status-check-failed"
	nodeRemoveIgnoredFiles      = "ignored-files"
	nodeRemovePaneInUse         = "pane-in-use"
	nodeRemovePaneScanFailed    = "pane-scan-failed"
	nodeRemoveUnmerged          = "unmerged-or-unpushed"
	nodeRemoveOutsideWorkRoot   = "outside-work-root"
	// The age checks apply to untouched_s. A snapshot also checks processes.
	nodeRemoveTooRecent             = "too-recent"
	nodeRemoveTouchedUnknown        = "touched-unknown"
	nodeRemoveProcessInUse          = "process-in-use"
	nodeRemoveProcessScanIncomplete = nodeEvidenceProcessScanIncomplete

	nodeQuotaRefreshed = "refreshed"
)

var (
	errNodeGitOpBusy      = errors.New("git-op lock held")
	errNodeGitOpCancelled = errors.New("git-op lock wait cancelled")
)

var (
	nodeReviewerDirPattern = regexp.MustCompile(`^mwr-[a-z0-9._-]+$`)
	nodeShaPattern         = regexp.MustCompile(`^[0-9a-fA-F]{40}$`)
	nodeQuotaPoolPattern   = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	nodeGlobClass          = regexp.MustCompile(`\[[^\]]*\]`)
)

type nodeWorktreePrepareArgs struct {
	Origin      string   `json:"origin"`
	Mode        string   `json:"mode"`
	Branch      string   `json:"branch"`
	Sha         string   `json:"sha"`
	Fetch       string   `json:"fetch"`
	Dir         string   `json:"dir"`
	VerifyReuse bool     `json:"verify_reuse,omitempty"`
	Exclude     []string `json:"exclude,omitempty"`
	Include     []string `json:"include,omitempty"`
}

type nodeWorktreeRemoveArgs struct {
	Cwd         string   `json:"cwd"`
	ExpectHead  string   `json:"expect_head"`
	Detached    bool     `json:"detached"`
	Base        string   `json:"base"`
	Regenerable []string `json:"regenerable"`
	Disposable  []string `json:"disposable,omitempty"`
	// A nil Expendable was not sent; an empty one was.
	Expendable []string             `json:"expendable,omitempty"`
	UntouchedS *int64               `json:"untouched_s,omitempty"`
	Snapshot   *nodeRemoveSnapshot  `json:"snapshot,omitempty"`
	Leftovers  *nodeRemoveLeftovers `json:"leftovers,omitempty"`
}

type nodeQuotaRefreshArgs struct {
	Pool string `json:"pool"`
}

// Results stay close to worktree.inspect: the inspected worktree rides along
// whenever there is one worth reporting.
type nodeWorktreePrepareResult struct {
	Outcome       string        `json:"outcome"`
	Worktree      *nodeWorktree `json:"worktree"`
	RetryAfterS   int           `json:"retry_after_s,omitempty"`
	FastForwarded bool          `json:"fast_forwarded,omitempty"`
	Reason        string        `json:"reason,omitempty"`
	// CheckoutMode is "sparse" when this prepare applied the request's pattern
	// list, "full" when the whole tree is on disk, and "branch" for a
	// successor checkout, whose local branch tracks origin/<branch> (hk 5098,
	// hk 5118). Empty for the branch mode a -c spawn uses, which never asks
	// for a sparse checkout.
	CheckoutMode string `json:"checkout_mode,omitempty"`
	// detail says which git command a git-failed prepare stopped at and what
	// git said. The spawn answer carries it (runSpawnTarget); the
	// worktree.prepare answer does not.
	detail string
}

type nodeWorktreeRemoveResult struct {
	Outcome           string        `json:"outcome"`
	Worktree          *nodeWorktree `json:"worktree"`
	Files             []string      `json:"files,omitempty"`
	Disposable        []string      `json:"disposable,omitempty"`
	RetryAfterS       int           `json:"retry_after_s,omitempty"`
	Snapshot          string        `json:"snapshot,omitempty"`
	reason            string
	Reason            string              `json:"reason,omitempty"`
	Saved             []nodeSavedPath     `json:"saved,omitempty"`
	SavedTotal        int                 `json:"saved_total,omitempty"`
	SavedDocument     string              `json:"saved_document,omitempty"`
	LeftoversDocument string              `json:"leftovers_document,omitempty"`
	Patch             *nodeLeftoversPatch `json:"patch,omitempty"`
	Job               string              `json:"job,omitempty"`
	KeptRef           string              `json:"kept_ref,omitempty"`
	KeptCommits       int                 `json:"kept_commits,omitempty"`
	// Changed and changed_total answer only a request with expendable or
	// leftovers; an empty changed list is still sent.
	FilesTotal   *int     `json:"files_total,omitempty"`
	Changed      []string `json:"changed,omitzero"`
	ChangedTotal *int     `json:"changed_total,omitempty"`
	hold         *nodeWorktreeHold
}

type nodeQuotaRefreshResult struct {
	Outcome string `json:"outcome"`
}

// validNodeRefName is the git ref grammar worktree ops accept
// (spawnargs.ValidRefName): no control bytes, "..", "@{", whitespace or git's
// magic chars, no segment leading with '.' or ending ".lock".
func validNodeRefName(name string) bool { return spawnargs.ValidRefName(name) }

// validNodeFetchRef is the closed set of fetch shapes: a branch head or a
// pull-request head.
func validNodeFetchRef(fetch string) bool { return spawnargs.ValidFetchRef(fetch) }

func validNodeGlob(glob string) bool {
	if glob == "" || len(glob) > 128 || textbound.HasControlByte(glob) {
		return false
	}
	// A pattern made only of wildcards ("*", "**", "*/?") would approve any
	// ignored file for deletion; it must name something literal.
	// Character classes ("[a-z]/") are wildcards too.
	return strings.Trim(nodeGlobClass.ReplaceAllString(glob, ""), "*?/") != ""
}

func validNodeDisposableEntry(entry string) bool {
	if entry == "" || len(entry) > 255 || textbound.HasControlByte(entry) {
		return false
	}
	if strings.Contains(entry, "/") || strings.ContainsAny(entry, "*?[") || entry == "." || entry == ".." {
		return false
	}
	return true
}

func validNodeDisposableList(entries []string) bool {
	if len(entries) > 16 {
		return false
	}
	for _, entry := range entries {
		if !validNodeDisposableEntry(entry) {
			return false
		}
	}
	return true
}

// nodeOriginRepo normalizes a caller-supplied origin to "owner/repo" for the
// clone identity check (spawnargs.OriginRepo). Any userinfo refuses the value.
func nodeOriginRepo(raw string) (string, bool) { return spawnargs.OriginRepo(raw) }

// nodeCloneRemoteRepo reads owner/repo from a clone's own origin, which may
// carry the scp-style user@host: form (spawnargs.CloneRemoteRepo).
func nodeCloneRemoteRepo(raw string) (string, bool) { return spawnargs.CloneRemoteRepo(raw) }

// nodeCloneRepoMatch reports whether a clone's origin remote and a requested
// origin name the same repository: both parse to owner/repo and compare
// case-insensitively. It is the rule prepareTarget's clone-identity check
// applies before it reuses a clone (hk 11237).
func nodeCloneRepoMatch(remote, origin string) bool {
	remoteRepo, remoteOK := nodeCloneRemoteRepo(remote)
	ownerRepo, originOK := nodeOriginRepo(origin)
	return remoteOK && originOK && strings.EqualFold(remoteRepo, ownerRepo)
}

// nodeWorkRoot reads only `work_root` from the node's spawn.json. The file
// carries spawn's other keys too, so this decodes loosely instead of going
// through loadHubSpawnConfig — a node with spawn disabled still has one.
func (client *HubClient) nodeWorkRoot() (string, error) {
	if client.spawnConfigPath == "" {
		return "", errors.New("work root unset")
	}
	info, err := os.Lstat(client.spawnConfigPath)
	if errors.Is(err, os.ErrNotExist) && client.spawnConfigDefault {
		// No spawn.json at the default path: the node runs on defaults.
		if config, defaults, resolveErr := client.resolveHubSpawnConfig(); resolveErr == nil && defaults {
			return config.WorkRoot, nil
		}
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() > 64<<10 {
		return "", errors.New("work root unset")
	}
	contents, err := os.ReadFile(client.spawnConfigPath)
	if err != nil {
		return "", errors.New("work root unset")
	}
	var config struct {
		WorkRoot string `json:"work_root"`
	}
	if json.Unmarshal(contents, &config) != nil || !filepath.IsAbs(config.WorkRoot) || len(config.WorkRoot) > nodeCommandMaxPathBytes {
		return "", errors.New("work root unset")
	}
	return filepath.Clean(config.WorkRoot), nil
}

func (client *HubClient) nodeGitOpWait() time.Duration {
	if client.nodeGitLockWait > 0 {
		return client.nodeGitLockWait
	}
	return nodeGitOpLockWait
}

// acquireNodeGitOpLock polls the per-clone lock until it is taken, the wait
// budget runs out, or the caller's context ends. A wait that runs out — the
// node's own budget or the run deadline — reports busy, so a retry is legal;
// a cancelled caller reports errNodeGitOpCancelled, since nobody is left to
// retry, and never takes the lock.
func acquireNodeGitOpLock(ctx context.Context, path string, wait time.Duration) (func(), error) {
	deadline := time.Now().Add(wait)
	for {
		if errors.Is(ctx.Err(), context.Canceled) {
			return nil, errNodeGitOpCancelled
		}
		release, err := tryNodeGitOpLock(path)
		if err == nil {
			return release, nil
		}
		if !errors.Is(err, errNodeGitOpBusy) {
			return nil, err
		}
		if !time.Now().Before(deadline) {
			return nil, errNodeGitOpBusy
		}
		timer := time.NewTimer(nodeGitOpLockPoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, errNodeGitOpCancelled
			}
			return nil, errNodeGitOpBusy
		case <-timer.C:
		}
	}
}

func nodeGitOpRetryAfter(wait time.Duration) int {
	return int((wait + time.Second - time.Nanosecond) / time.Second)
}

// nodeGitVersionOK enforces the git >= 2.31 floor worktree.inspect already
// documents: prepare and remove refuse old git the same way rather than
// parsing worktree output they can't trust.
func nodeGitVersionOK(ctx context.Context, git relayCommandRunner) (bool, error) {
	return nodeGitVersionAtLeast(ctx, git, 2, 31)
}

// nodeGitVersionAtLeast reports whether git meets a version floor. The
// sparse-checkout floor is its own: `sparse-checkout set --no-cone` became
// git's default mode in 2.37, and the node advertises checkout_sparse_v1 only
// there (hk 5098).
func nodeGitVersionAtLeast(ctx context.Context, git relayCommandRunner, wantMajor, wantMinor int) (bool, error) {
	out, err := git(ctx, "--version")
	if err != nil {
		return false, err
	}
	fields := strings.Fields(string(out))
	if len(fields) < 3 || fields[0] != "git" || fields[1] != "version" {
		return false, nil
	}
	parts := strings.Split(fields[2], ".")
	if len(parts) < 2 {
		return false, nil
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return false, nil
	}
	return major > wantMajor || (major == wantMajor && minor >= wantMinor), nil
}

type nodeWorktreeEntry struct {
	Path       string
	Branch     string
	Detached   bool
	Locked     bool
	LockReason string
}

// nodeListWorktrees parses `git worktree list --porcelain` for the clone.
func nodeListWorktrees(ctx context.Context, git relayCommandRunner, main string) ([]nodeWorktreeEntry, error) {
	out, err := git(ctx, "-C", main, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, err
	}
	var entries []nodeWorktreeEntry
	var cur *nodeWorktreeEntry
	flush := func() {
		if cur != nil {
			entries = append(entries, *cur)
			cur = nil
		}
	}
	for _, line := range strings.Split(string(out), "\n") {
		switch {
		case strings.HasPrefix(line, "worktree "):
			flush()
			cur = &nodeWorktreeEntry{Path: strings.TrimPrefix(line, "worktree ")}
		case cur == nil:
		case strings.HasPrefix(line, "branch "):
			cur.Branch = strings.TrimPrefix(strings.TrimPrefix(line, "branch "), "refs/heads/")
		case line == "detached":
			cur.Detached = true
		case strings.HasPrefix(line, "locked"):
			cur.Locked = true
			cur.LockReason = strings.TrimSpace(strings.TrimPrefix(line, "locked"))
		}
	}
	flush()
	return entries, nil
}

type nodeWorktreeAddIntent struct {
	Path   string         `json:"path"`
	Mode   string         `json:"mode"`
	Branch string         `json:"branch"`
	Sha    string         `json:"sha"`
	Add    nodeAddProcess `json:"add"`
}

// nodeWorktreeAddIntentPath names the intent file of one worktree path. Each
// path has its own file, so an add for one worktree never replaces, or clears,
// the intent an interrupted add for another worktree still needs to replay.
func nodeGitCommonDir(ctx context.Context, git relayCommandRunner, clone string) (string, error) {
	out, err := git(ctx, "-C", clone, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", err
	}
	common := strings.TrimSpace(string(out))
	if common == "" {
		return "", errors.New("git common dir is empty")
	}
	if !filepath.IsAbs(common) {
		common = filepath.Join(clone, common)
	}
	return common, nil
}

func nodeWorktreeAddIntentPath(ctx context.Context, git relayCommandRunner, clone, dir string) (string, error) {
	common, err := nodeGitCommonDir(ctx, git, clone)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(filepath.Clean(dir)))
	return filepath.Join(common, "panewire-worktree-add-intent-"+hex.EncodeToString(sum[:])+".json"), nil
}

// nodeWriteWorktreeAddIntent resolves dir's intent file and writes it. The
// per-path file keeps an add for one worktree from replacing, or clearing, the
// intent an interrupted add for another worktree still needs to replay.
func nodeWriteWorktreeAddIntent(ctx context.Context, git relayCommandRunner, clone, dir string, intent nodeWorktreeAddIntent) (string, error) {
	name, err := nodeWorktreeAddIntentPath(ctx, git, clone, dir)
	if err != nil {
		return "", err
	}
	return name, nodeWriteWorktreeAddIntentFile(name, intent)
}

// nodeWriteWorktreeAddIntentFile replaces one intent file atomically.
func nodeWriteWorktreeAddIntentFile(name string, intent nodeWorktreeAddIntent) error {
	contents, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	return durable.ReplaceFileAtomically(name, ".panewire-worktree-add-intent-*", contents, 0o600)
}

func nodeReadWorktreeAddIntent(ctx context.Context, git relayCommandRunner, clone, dir string) (nodeWorktreeAddIntent, error) {
	name, err := nodeWorktreeAddIntentPath(ctx, git, clone, dir)
	if err != nil {
		return nodeWorktreeAddIntent{}, err
	}
	contents, err := os.ReadFile(name)
	if err != nil {
		return nodeWorktreeAddIntent{}, err
	}
	var intent nodeWorktreeAddIntent
	if err := json.Unmarshal(contents, &intent); err != nil {
		return nodeWorktreeAddIntent{}, err
	}
	return intent, nil
}

func nodeClearWorktreeAddIntent(name string) {
	if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("node worktree add intent cleanup failed", "err", err)
	}
}

func nodeGitProcessWasSignaled(err error) bool {
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ProcessState == nil {
		return false
	}
	status, ok := exitErr.ProcessState.Sys().(interface{ Signaled() bool })
	return ok && status.Signaled()
}

// nodeWorktreeAddIntentMatches reports whether recorded describes this add. The
// identity is evidence about the recorded add, not something the caller asks for,
// so it is not part of the comparison.
func nodeWorktreeAddIntentMatches(recorded nodeWorktreeAddIntent, dir string, expected nodeWorktreeAddIntent) bool {
	return recorded.Path == filepath.Clean(dir) &&
		recorded.Mode == expected.Mode &&
		recorded.Branch == expected.Branch &&
		recorded.Sha == expected.Sha
}

// nodeReclaimInterruptedAdd removes the worktree an earlier add left locked
// initializing, and only that: the recorded intent must describe this add, must
// name the process group that ran it, and that group must be gone. The lock says
// an add is in flight, not that it is ours or that it is dead, so it never
// authorizes a forced remove on its own (lead-verify F3, hk 4589).
func nodeReclaimInterruptedAdd(ctx context.Context, git relayCommandRunner, clone, dir string, entries []nodeWorktreeEntry, expected nodeWorktreeAddIntent) bool {
	intent, err := nodeReadWorktreeAddIntent(ctx, git, clone, dir)
	if err != nil || !nodeWorktreeAddIntentMatches(intent, dir, expected) {
		return false
	}
	if intent.Add.Group <= 0 {
		// A record from before intents carried the add's process group cannot
		// prove that add is gone, so it is never reclaimed automatically.
		fields := []any{"path", dir}
		if name, err := nodeWorktreeAddIntentPath(ctx, git, clone, dir); err == nil {
			fields = append(fields, "intent", name)
		}
		slog.Warn("node worktree add intent records no add process group; the locked worktree needs manual cleanup", fields...)
		return false
	}
	if !nodeAddProcessExited(intent.Add) {
		slog.Info("node worktree add child still runs; left its worktree locked", "path", dir, "group", intent.Add.Group)
		return false
	}
	for _, entry := range entries {
		if !nodeSamePath(entry.Path, dir) || !entry.Locked || entry.LockReason != "initializing" {
			continue
		}
		if _, err := git(ctx, "-C", clone, "worktree", "remove", "--force", "--force", dir); err != nil {
			slog.Warn("node worktree interrupted add reclaim failed", "path", dir, "err", err)
			return false
		}
		if path, err := nodeWorktreeAddIntentPath(ctx, git, clone, dir); err == nil {
			nodeClearWorktreeAddIntent(path)
		}
		return true
	}
	return false
}

// nodeAddWorktree records the intended path and the identity of the git child
// that runs the add, so a later prepare can reclaim this exact interrupted add
// after a node restart, and nothing else.
func nodeAddWorktree(ctx context.Context, git relayCommandRunner, add nodeAddRunner, clone, dir string, intent nodeWorktreeAddIntent, args ...string) error {
	intent.Path = filepath.Clean(dir)
	intent.Add = nodeAddProcess{}
	intentPath, err := nodeWriteWorktreeAddIntent(ctx, git, clone, dir, intent)
	if err != nil {
		return err
	}
	// The child's identity reaches the intent while the child is alive: a restart
	// may only reclaim a path whose add child has exited, never the live add the
	// CodeRabbit Major on #493 describes.
	record := func(proc nodeAddProcess) error {
		intent.Add = proc
		return nodeWriteWorktreeAddIntentFile(intentPath, intent)
	}
	addErr := add(ctx, record, args...)
	if addErr == nil {
		nodeClearWorktreeAddIntent(intentPath)
		return nil
	}
	if !nodeGitProcessWasSignaled(addErr) {
		nodeClearWorktreeAddIntent(intentPath)
		return addErr
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entries, err := nodeListWorktrees(cleanupCtx, git, clone)
	if err != nil {
		slog.Warn("node worktree interrupted add cleanup failed", "path", dir, "err", err)
		return addErr
	}
	var atDir *nodeWorktreeEntry
	for i := range entries {
		if nodeSamePath(entries[i].Path, dir) {
			atDir = &entries[i]
			break
		}
	}
	switch {
	case atDir == nil:
		// Git left nothing at this path (it rolled back, or never created it), so
		// no replay can reclaim this intent: clear it.
		nodeClearWorktreeAddIntent(intentPath)
	case atDir.Locked && atDir.LockReason == "initializing":
		// An initializing lock names no owner. Remove only the path this attempt's
		// recorded add child worked on, and only once that child has exited.
		if !nodeAddProcessExited(intent.Add) {
			return addErr
		}
		if _, err := git(cleanupCtx, "-C", clone, "worktree", "remove", "--force", "--force", dir); err != nil {
			slog.Warn("node worktree interrupted add cleanup failed", "path", dir, "err", err)
			return addErr
		}
		nodeClearWorktreeAddIntent(intentPath)
	}
	return addErr
}

// nodeCanonicalClonePath is the one name prepare and remove give a clone:
// its EvalSymlinks result. A clone that does not exist yet (prepare, before
// cloning) is named through its resolved parent, which is what EvalSymlinks
// returns once the directory exists. Any other resolution failure — a
// dangling symlink, an unreadable path — is an error, never a fallback name,
// so one clone can never be locked under two names.
func nodeCanonicalClonePath(clone string) (string, error) {
	clone = filepath.Clean(clone)
	if _, err := os.Lstat(clone); errors.Is(err, os.ErrNotExist) {
		parent, err := filepath.EvalSymlinks(filepath.Dir(clone))
		if err != nil {
			return "", err
		}
		return filepath.Join(parent, filepath.Base(clone)), nil
	} else if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(clone)
	if err != nil {
		return "", err
	}
	return filepath.Clean(resolved), nil
}

// nodeGitOpLockPath names the per-clone lock <canonical clone>.git-op.lock
// for every op, so prepare and remove on one clone always take one file even
// when the work root, or the clone itself, is a symlink.
func nodeGitOpLockPath(clone string) (string, error) {
	canonical, err := nodeCanonicalClonePath(clone)
	if err != nil {
		return "", err
	}
	return canonical + ".git-op.lock", nil
}

// nodeSamePath compares paths the way git prints them: symlinks resolved
// when the filesystem allows it, clean-join equality otherwise.
func nodeSamePath(a, b string) bool {
	return fleet.ResolvedPath(a) == fleet.ResolvedPath(b)
}

func nodePathWithin(root, path string) bool {
	rel, err := filepath.Rel(fleet.ResolvedPath(root), fleet.ResolvedPath(path))
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func nodeWorktreeWithinWorkRoot(workRoot string, worktree *nodeWorktree) bool {
	return nodePathWithin(workRoot, worktree.Path) && nodePathWithin(workRoot, worktree.Common)
}

func nodeWorktreeClean(ctx context.Context, git relayCommandRunner, path string) (bool, error) {
	out, err := git(ctx, "-C", path, "status", "--porcelain")
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(string(out)) == "", nil
}

// nodeWorktreeRemovalCleanliness checks worktree cleanliness allowing disposable files.
// An untracked file (porcelain "?? ") whose path is exactly one of those
// basenames at the worktree root does not count as dirty. Tracked changes,
// other untracked files, a disposable name in a subdirectory, and an untracked
// directory keep the worktree dirty. Returns whether the worktree is clean,
// and the list of present disposable root files eligible for deletion.
func nodeWorktreeRemovalCleanliness(ctx context.Context, git relayCommandRunner, dir string, disposable []string) (bool, []string, error) {
	out, err := git(ctx, "-C", dir, "status", "--no-show-stash", "--porcelain", "--untracked-files=normal", "-z")
	if err != nil {
		return false, nil, err
	}
	if len(out) == 0 {
		return true, nil, nil
	}
	var disposableFound []string
	entries := strings.Split(string(out), "\x00")
	for _, entry := range entries {
		if entry == "" {
			continue
		}
		if !strings.HasPrefix(entry, "?? ") {
			return false, nil, nil
		}
		name := strings.TrimPrefix(entry, "?? ")
		if !nodeDisposableFile(dir, name, disposable) {
			return false, nil, nil
		}
		disposableFound = append(disposableFound, name)
	}
	slices.Sort(disposableFound)
	return true, disposableFound, nil
}

func nodeEnsureHarnessStateExcludes(ctx context.Context, git relayCommandRunner, clone string) error {
	out, err := git(ctx, "-C", clone, "rev-parse", "--git-common-dir")
	if err != nil {
		return err
	}
	common := strings.TrimSpace(string(out))
	if !filepath.IsAbs(common) {
		common = filepath.Join(clone, common)
	}
	dir := filepath.Join(common, "info")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	name := filepath.Join(dir, "exclude")
	contents, err := os.ReadFile(name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	mode := os.FileMode(0644)
	if info, err := os.Stat(name); err == nil {
		mode = info.Mode().Perm()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	text := string(contents)
	updated := text
	for _, pattern := range strings.Split(strings.TrimSuffix(harnessstate.Excludes, "\n"), "\n") {
		found := false
		for _, line := range strings.Split(text, "\n") {
			if strings.TrimSuffix(line, "\r") == pattern {
				found = true
				break
			}
		}
		if !found {
			if updated != "" && !strings.HasSuffix(updated, "\n") {
				updated += "\n"
			}
			updated += pattern + "\n"
		}
	}
	if updated == text {
		return nil
	}
	return replaceFileAtomically(name, ".exclude-*", []byte(updated), mode)
}

// nodeWorktreeIgnored lists every ignored path in the worktree; callers
// must refuse on any the regenerable allowlist does not cover, so the list
// is never truncated.
func nodeWorktreeIgnored(ctx context.Context, git relayCommandRunner, path string) ([]string, error) {
	// -z prints raw paths (no core.quotePath C-quoting), NUL-terminated.
	out, err := git(ctx, "-C", path, "status", "--no-show-stash", "--porcelain", "--untracked-files=normal", "--ignored", "-z")
	if err != nil {
		return nil, err
	}
	var ignored []string
	for _, entry := range strings.Split(string(out), "\x00") {
		if name, ok := strings.CutPrefix(entry, "!! "); ok && name != "" {
			ignored = append(ignored, name)
		}
	}
	return ignored, nil
}

func nodeGitHead(ctx context.Context, git relayCommandRunner, dir string) (string, error) {
	out, err := git(ctx, "-C", dir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// nodeRegenerable reports whether an ignored path inside a worktree matches
// the caller's regenerable allowlist. Gitignore semantics: a glob with a
// leading or middle slash must match the whole path; a glob whose only slash
// is the trailing one ("name/") and a slash-free glob may match the last
// segment. A trailing slash alone never anchors, and the directory form
// approves only a wholly ignored directory entry (see docs/node-commands.md).
func nodeRegenerable(globs []string, name string) bool {
	// git reports a wholly ignored directory as one "dir/" entry; only a
	// directory pattern (one ending in "/") may approve deleting all of it.
	dirEntry := strings.HasSuffix(name, "/")
	p := strings.Trim(name, "/")
	base := p
	if i := strings.LastIndex(p, "/"); i >= 0 {
		base = p[i+1:]
	}
	for _, raw := range globs {
		// The slash test reads the glob without its trailing slash: "logs/"
		// is a last-segment directory pattern, "/build" and "a/b/" anchor.
		g := strings.Trim(raw, "/")
		// A trailing-slash pattern approves only a directory entry, and a
		// directory entry needs one.
		if g == "" || dirEntry != strings.HasSuffix(raw, "/") {
			continue
		}
		match := base
		if strings.Contains(strings.TrimSuffix(raw, "/"), "/") {
			match = p
		}
		if ok, _ := path.Match(g, match); ok {
			return true
		}
	}
	return false
}

// nodeBranchReleased mirrors mergewake's Pushed: merged into the base ref
// (remote-tracking first, then local) or fully pushed to an upstream.
func nodeBranchReleased(ctx context.Context, git relayCommandRunner, main, branch, base string) bool {
	// Merged means reachable from the remote base. A local ref proves
	// nothing (it can be the branch itself), and a base naming the branch
	// would make every branch look merged.
	if base != branch {
		if _, err := git(ctx, "-C", main, "merge-base", "--is-ancestor", branch, "origin/"+base); err == nil {
			return true
		}
	}
	// Pushed means origin has it: only the freshly fetched origin/<branch>
	// counts, never an upstream that is local or on another remote.
	out, err := git(ctx, "-C", main, "rev-list", "--count", "--left-right", branch+"...refs/remotes/origin/"+branch)
	return err == nil && strings.TrimSpace(strings.SplitN(string(out), "\t", 2)[0]) == "0"
}

// nodeWorktreePrepare is the wire entry (node.command worktree.prepare). It is
// handed only nodeWorktreePrepareArgs and builds its own target, so no caller
// JSON names a root: the root comes from this node's spawn.json (hk 6402).
func (client *HubClient) nodeWorktreePrepare(ctx context.Context, args nodeWorktreePrepareArgs) (any, string) {
	return client.prepareTarget(ctx, args, &spawnTarget{Dir: args.Dir})
}

// prepareTarget readies one checkout. target is the admission record of an
// in-process spawn (spawnTargetFor) or a bare Dir for the wire entry; its Root
// is filled here, before any git command that writes, and every path decision
// of this run is made against that pin instead of a fresh read of spawn.json.
//
// Before the first git write, prepare takes the clone's git-op lock and
// records the job directory identity under the pinned root.
func (client *HubClient) prepareTarget(ctx context.Context, args nodeWorktreePrepareArgs, target *spawnTarget) (any, string) {
	ownerRepo, ok := nodeOriginRepo(args.Origin)
	if !ok {
		return nil, "invalid_args"
	}
	// The hub validates the lists on submit too; the node validates what it is
	// handed, since a request can reach it from another build (hk 5098).
	if reason := spawnargs.SparseSpecRefusal(args.Mode, args.Exclude, args.Include); reason != "" {
		slog.Warn("node worktree prepare refused a sparse request", "reason", reason)
		return nil, "invalid_args"
	}
	pin := target.Root
	workRoot := pin.Real
	if pin == (rootPin{}) {
		var code string
		pin, code = client.prepareWorkRoot()
		if code != "" {
			return nil, code
		}
		workRoot = pin.Configured
		target.Root = pin
		if target.admission != nil {
			workRoot = pin.Real
		}
	}
	if target.recordRoot != nil && target.recordRoot(ctx, pin.Real) != nil {
		return nil, "journal_unavailable"
	}
	if target.admission != nil {
		target.admission.finishRootPin(pin)
	}
	tracker := newNodeGitTracker(client.nodeGitRunner())
	tracker.dir = args.Dir
	if ctx.Err() != nil {
		return tracker.decide(ctx, nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed})
	}
	res, code := client.nodeWorktreePrepareRun(ctx, tracker, ownerRepo, workRoot, pin, args)
	if code != "" {
		return nil, code
	}
	return tracker.decide(ctx, res)
}

func (client *HubClient) prepareWorkRoot() (rootPin, string) {
	workRoot, err := client.nodeWorkRoot()
	if err != nil {
		return rootPin{}, "work_root_unset"
	}
	if err := os.MkdirAll(workRoot, 0700); err != nil {
		return rootPin{}, "work_root_unset"
	}
	return pinWorkRoot(workRoot)
}

// pinWorkRoot pins the work root this prepare runs under. Configured is the
// cleaned path spawn.json named (it may be a link), Real is every link
// resolved, and Dev/Ino identify the real directory; a root that is not there
// after MkdirAll, or that cannot be resolved, refuses as work_root_unset.
//
// The pin lives on the target, so each prepare run compares its paths against
// one root from its first write to its last. Admission shares it across
// overlapping spawns (hk 6403).
func pinWorkRoot(configured string) (rootPin, string) {
	real, err := filepath.EvalSymlinks(configured)
	if err != nil {
		return rootPin{}, "work_root_unset"
	}
	info, err := os.Stat(real)
	if err != nil || !info.IsDir() {
		return rootPin{}, "work_root_unset"
	}
	pin := rootPin{Configured: configured, Real: filepath.Clean(real)}
	pin.Dev, pin.Ino = nodeFileIdentity(info)
	return pin, ""
}

// nodeFileIdentity is the device and inode of a stat result; linux and macOS
// both name them Dev and Ino.
func nodeFileIdentity(info os.FileInfo) (dev, ino uint64) {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		return uint64(stat.Dev), uint64(stat.Ino)
	}
	return 0, 0
}

// nodeJobDirID is what prepare recorded about the job dir before its first git
// write: absent, or the device and inode of a real directory.
type nodeJobDirID struct {
	present  bool
	dev, ino uint64
}

// nodeJobDirCheck Lstats the job dir before any git command that writes. An
// absent dir is fine (worktree add creates it) and a real directory is
// recorded; a link refuses with job_dir_link, because the git commands that
// follow would follow it into another job's worktree (hk 6402).
func nodeJobDirCheck(dir string) (nodeJobDirID, string) {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nodeJobDirID{}, ""
	}
	if err != nil {
		return nodeJobDirID{}, nodeOutcomeGitFailed
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nodeJobDirID{}, nodePrepareJobDirLink
	}
	dev, ino := nodeFileIdentity(info)
	return nodeJobDirID{present: true, dev: dev, ino: ino}, ""
}

// nodeJobDirStillHeld checks the identity recorded under the clone lock.
// Reuse paths use it to refuse a symlink, a vanished directory, or a different
// directory, including one that appeared after the check.
func nodeJobDirStillHeld(dir string, id nodeJobDirID) bool {
	if !id.present {
		return false
	}
	info, err := os.Lstat(dir)
	if err != nil || info.Mode()&os.ModeSymlink != 0 {
		return false
	}
	dev, ino := nodeFileIdentity(info)
	return dev == id.dev && ino == id.ino
}

func (client *HubClient) nodeWorktreePrepareRun(ctx context.Context, tracker *nodeGitTracker, ownerRepo, workRoot string, pin rootPin, args nodeWorktreePrepareArgs) (nodeWorktreePrepareResult, string) {
	git := tracker.git
	if ok, err := nodeGitVersionOK(ctx, git); err != nil {
		return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed}, ""
	} else if !ok {
		return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitTooOld}, ""
	}
	repo := ownerRepo[strings.IndexByte(ownerRepo, '/')+1:]
	if strings.EqualFold(repo, nodeWorktreeHoldDir) || strings.EqualFold(args.Dir, nodeWorktreeHoldDir) {
		return nodeWorktreePrepareResult{}, "invalid_args"
	}
	clone := filepath.Join(workRoot, repo)
	// The clone must be a direct child of the work root before anything is
	// created there.
	if filepath.Dir(clone) != filepath.Clean(workRoot) || filepath.Base(clone) != repo {
		return nodeWorktreePrepareResult{}, "invalid_args"
	}
	if strings.EqualFold(args.Dir, repo) {
		// The job worktree may never be the clone's own main worktree.
		return nodeWorktreePrepareResult{}, "invalid_args"
	}
	if _, err := os.Stat(clone); err == nil && !nodePathWithin(pin.Real, clone) {
		// Refuse before the lock path resolves beside a target outside the root.
		return nodeWorktreePrepareResult{Outcome: nodePrepareOriginMismatch}, ""
	}
	lockPath, err := nodeGitOpLockPath(clone)
	if err != nil {
		tracker.step = "lock"
		tracker.exit = 1
		tracker.stderr = err.Error()
		return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed}, ""
	}
	wait := client.nodeGitOpWait()
	lockStarted := time.Now()
	releaseWriter, err := acquireNodeCheckoutWriterLock(ctx, clone, wait)
	var release func()
	if err == nil {
		defer releaseWriter()
		release, err = acquireNodeGitOpLock(ctx, lockPath, wait)
	}
	addCheckoutStage(ctx, checkoutStageLockWait, time.Since(lockStarted))
	if err != nil {
		switch {
		case errors.Is(err, errNodeGitOpBusy):
			return nodeWorktreePrepareResult{Outcome: nodeOutcomeBusy, RetryAfterS: nodeGitOpRetryAfter(wait)}, ""
		case errors.Is(err, errNodeGitOpCancelled):
			tracker.step = "lock"
			return nodeWorktreePrepareResult{Outcome: nodeOutcomeCancelled}, ""
		}
		tracker.step = "lock"
		tracker.exit = 1
		tracker.stderr = err.Error()
		return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed}, ""
	}
	defer release()

	// A preceding prepare may have created the job dir under this lock.
	dir := filepath.Join(workRoot, args.Dir)
	jobDir, outcome := nodeJobDirCheck(filepath.Join(pin.Real, args.Dir))
	if outcome != "" {
		return nodeWorktreePrepareResult{Outcome: outcome}, ""
	}
	if client.nodePrepareJobDirChecked != nil {
		client.nodePrepareJobDirChecked(dir)
	}

	switch _, err := os.Stat(clone); {
	case err == nil && !nodePathWithin(pin.Real, clone):
		// A symlink at <work_root>/<repo> must not lead git outside the root.
		return nodeWorktreePrepareResult{Outcome: nodePrepareOriginMismatch}, ""
	case err == nil:
		// The clone's own origin is its identity: a same-named directory
		// tracking a different owner/repo (a fork sharing the name) is a
		// refusal, not a reuse.
		remote, err := git(ctx, "-C", clone, "remote", "get-url", "origin")
		if err != nil {
			return nodeWorktreePrepareResult{Outcome: nodePrepareOriginMismatch}, ""
		}
		if !nodeCloneRepoMatch(string(remote), args.Origin) {
			return nodeWorktreePrepareResult{Outcome: nodePrepareOriginMismatch}, ""
		}
	case errors.Is(err, os.ErrNotExist):
		if _, err := git(ctx, "clone", "--", args.Origin, clone); err != nil {
			return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed}, ""
		}
	default:
		tracker.step = "stat"
		tracker.exit = 1
		tracker.stderr = err.Error()
		return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed}, ""
	}
	if err := nodeEnsureHarnessStateExcludes(ctx, git, clone); err != nil {
		return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed}, ""
	}

	result := nodeWorktreePrepareResult{}
	switch args.Mode {
	case "branch":
		outcome = client.nodePrepareBranch(ctx, tracker, clone, dir, jobDir, args, &result)
	case "detached":
		outcome = client.nodePrepareDetached(ctx, tracker, clone, dir, jobDir, args, &result)
	case fleet.HubCheckoutSuccessor:
		outcome = client.nodePrepareSuccessor(ctx, tracker, clone, dir, jobDir, args, &result)
	}
	result.Outcome = outcome
	if outcome == nodePreparePrepared || outcome == nodePrepareReused {
		result.Worktree = nodeWorktreeInspect(ctx, git, dir).Worktree
		if result.Worktree == nil || result.Worktree.Head == "" {
			// A success the hub would reject as malformed is reported as
			// the failure it is; a retry answers reused.
			if tracker.step == "" || tracker.step == "prepare" {
				tracker.step = "inspect"
				tracker.subcmd = "inspect"
				tracker.exit = 1
				tracker.stderr = "worktree head missing"
			}
			return nodeWorktreePrepareResult{Outcome: nodeOutcomeGitFailed}, ""
		}
	}
	return result, ""
}

// nodeGitTracker remembers the last git command of one prepare. exit and
// stderr belong to subcmd and are empty once that command succeeded.
type nodeGitTracker struct {
	runner relayCommandRunner
	dir    string // the request's checkout directory
	step   string
	subcmd string
	exit   int
	stderr string
}

func newNodeGitTracker(runner relayCommandRunner) *nodeGitTracker {
	return &nodeGitTracker{
		runner: runner,
		step:   "prepare",
		subcmd: "prepare",
	}
}

func (tracker *nodeGitTracker) git(ctx context.Context, args ...string) ([]byte, error) {
	subcmd := nodeGitSubcommand(args)
	tracker.step = subcmd
	tracker.subcmd = subcmd
	started := time.Now()
	out, err := tracker.runner(ctx, args...)
	if subcmd == "fetch" {
		addCheckoutStage(ctx, checkoutStageFetch, time.Since(started))
	}
	tracker.exit, tracker.stderr = extractGitExitAndStderr(err)
	return out, err
}

// gitStdin runs one git command with stdin and records a failure the way git
// records every other step, so a sparse checkout failure names its subcommand.
func (tracker *nodeGitTracker) gitStdin(ctx context.Context, stdin nodeGitStdinRunner, input string, args ...string) ([]byte, error) {
	subcmd := nodeGitSubcommand(args)
	tracker.step = subcmd
	tracker.subcmd = subcmd
	out, err := stdin(ctx, input, args...)
	tracker.exit, tracker.stderr = extractGitExitAndStderr(err)
	return out, err
}

// add runs one worktree add through the node's add runner and records a failure
// the way git records every other step.
func (tracker *nodeGitTracker) add(ctx context.Context, add nodeAddRunner, clone, dir string, intent nodeWorktreeAddIntent, args ...string) error {
	tracker.step = "worktree"
	tracker.subcmd = "worktree"
	started := time.Now()
	err := nodeAddWorktree(ctx, tracker.runner, add, clone, dir, intent, args...)
	addCheckoutStage(ctx, checkoutStageWorktreeAdd, time.Since(started))
	tracker.exit, tracker.stderr = extractGitExitAndStderr(err)
	return err
}

func (tracker *nodeGitTracker) decide(ctx context.Context, result nodeWorktreePrepareResult) (nodeWorktreePrepareResult, string) {
	if result.Outcome == nodeOutcomeGitFailed {
		if ctx.Err() != nil {
			result.Outcome = nodeOutcomeCancelled
			logNodeCheckoutCancelled(ctx, tracker.step, tracker.subcmd)
		} else {
			logNodeCheckoutGitFailed(tracker.dir, tracker.step, tracker.subcmd, tracker.exit, tracker.stderr)
			result.detail = tracker.failureDetail()
		}
	} else if result.Outcome == nodeOutcomeCancelled {
		logNodeCheckoutCancelled(ctx, tracker.step, tracker.subcmd)
	}
	return result, ""
}

// nodeCheckoutDetailStderr bounds git's text in a refusal detail, so that the
// reason code and the command in front of it stay whole inside the
// SPAWN_FAILED reason (spawnRefusalLine cuts from the front).
const nodeCheckoutDetailStderr = 512

// failureDetail is the one line that tells the submitter which command failed,
// its exit status and git's own text, redacted and bounded.
func (tracker *nodeGitTracker) failureDetail() string {
	stderr := tracker.stderr
	if len(stderr) > nodeCheckoutDetailStderr {
		// A fetch prints its errors first and then one line per ref, which
		// would push the errors out of the bounded tail.
		stderr = firstNonempty(gitErrorLines(stderr), stderr)
	}
	said := utf8SuffixWithin(spawnRefusalText(nodeCheckoutBoundedStderr(stderr)), nodeCheckoutDetailStderr)
	switch {
	case tracker.step != tracker.subcmd:
		// A step of the node itself (lock, stat), not a git command.
		return tracker.step + ": " + said
	case said == "":
		return "git " + tracker.subcmd + ": the node could not use its answer"
	}
	return fmt.Sprintf("git %s exit %d: %s", tracker.subcmd, max(tracker.exit, 1), said)
}

// gitErrorLines keeps the lines of git's stderr that state an error.
func gitErrorLines(stderr string) string {
	var kept []string
	for line := range strings.Lines(stderr) {
		if strings.HasPrefix(line, "error: ") || strings.HasPrefix(line, "fatal: ") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}

func logNodeCheckoutGitFailed(dir, step, subcmd string, exit int, stderr string) {
	sub := subcmd
	if sub == "" {
		sub = step
	}
	if exit <= 0 {
		exit = 1
	}
	stderrTail := nodeCheckoutBoundedStderr(stderr)
	slog.Warn("node checkout git failed",
		"dir", dir,
		"step", step,
		"subcommand", sub,
		"exit", exit,
		"stderr", stderrTail,
	)
}

func logNodeCheckoutCancelled(ctx context.Context, step, subcmd string) {
	err := ctx.Err()
	if subcmd != "" && subcmd != step {
		slog.Info("node checkout cancelled",
			"step", step,
			"subcommand", subcmd,
			"err", err,
			"error", err,
		)
	} else {
		slog.Info("node checkout cancelled",
			"step", step,
			"err", err,
			"error", err,
		)
	}
}

func extractGitExitAndStderr(err error) (int, string) {
	if err == nil {
		return 0, ""
	}
	exitCode := 1
	stderr := ""
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		exitCode = exitErr.ExitCode()
		stderr = string(exitErr.Stderr)
	} else {
		type coder interface {
			ExitCode() int
		}
		if c, ok := err.(coder); ok {
			exitCode = c.ExitCode()
		}
		type stderrer interface {
			Stderr() []byte
		}
		if s, ok := err.(stderrer); ok {
			stderr = string(s.Stderr())
		} else {
			type stderrerStr interface {
				Stderr() string
			}
			if s, ok := err.(stderrerStr); ok {
				stderr = s.Stderr()
			}
		}
	}
	if exitCode == 1 {
		var code int
		if _, scanErr := fmt.Sscanf(err.Error(), "exit status %d", &code); scanErr == nil {
			exitCode = code
		}
	}
	if stderr == "" {
		stderr = err.Error()
	}
	return exitCode, stderr
}

var userinfoCredentialPattern = regexp.MustCompile(`(?i)[^/\s:@]+:[^/\s@]+@`)

func nodeCheckoutBoundedStderr(raw string) string {
	if raw == "" {
		return ""
	}
	redacted := fleetEventRedact(raw)
	redacted = userinfoCredentialPattern.ReplaceAllString(redacted, "[redacted]@")
	return utf8SuffixWithin(redacted, hubSpawnStderrTail)
}

func nodeGitSubcommand(args []string) string {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "-C" || arg == "-c" {
			i++
			continue
		}
		if strings.HasPrefix(arg, "-C") {
			continue
		}
		if arg == "--version" {
			return "version"
		}
		if strings.HasPrefix(arg, "-") {
			continue
		}
		return arg
	}
	if len(args) > 0 {
		return strings.TrimPrefix(args[0], "--")
	}
	return "git"
}

// nodePrepareFetchWaits are the waits between the runs of one prepare fetch
// that lost a race for a ref, so a fetch runs at most three times.
var nodePrepareFetchWaits = [...]time.Duration{time.Second, 2 * time.Second}

// gitLostRefRace reports whether a fetch's stderr says that a ref was not in
// the state the fetch had read. Git words it "cannot lock ref '<ref>': is at
// <a> but expected <b>"; git 2.51 to 2.53 update refs in a batch and say only
// "error: fetching ref <ref> failed: <reason>", where the reasons below are the
// ones another process's write causes.
func gitLostRefRace(stderr string) bool {
	if strings.Contains(stderr, "cannot lock ref") {
		return true
	}
	for line := range strings.Lines(stderr) {
		ref, reason, found := strings.Cut(strings.TrimSpace(line), " failed: ")
		if !found || !strings.HasPrefix(ref, "error: fetching ref ") {
			continue
		}
		switch reason {
		case "incorrect old value provided", "reference already exists", "reference does not exist":
			return true
		}
	}
	return false
}

// nodePrepareFetch runs one fetch of a prepare. Another git process fetching
// the same clone makes git refuse a ref whose value moved between the read and
// the write (gitLostRefRace); the other fetch has written the newer value by
// then, so the same fetch is run again. Every
// other failure ends at once. A lock file is never removed: its owner may be
// alive. Every node git call runs in the C locale, so the text is git's own.
func (client *HubClient) nodePrepareFetch(ctx context.Context, tracker *nodeGitTracker, clone string, args ...string) error {
	wait := client.nodeFetchWait
	if wait == nil {
		wait = ctxwait.Sleep
	}
	command := append([]string{"-C", clone, "fetch"}, args...)
	for run := 0; ; run++ {
		_, err := tracker.git(ctx, command...)
		if err == nil || run == len(nodePrepareFetchWaits) || !gitLostRefRace(tracker.stderr) {
			return err
		}
		if waitErr := wait(ctx, nodePrepareFetchWaits[run]); waitErr != nil {
			return waitErr
		}
	}
}

func (client *HubClient) nodePrepareBranch(ctx context.Context, tracker *nodeGitTracker, clone, dir string, jobDir nodeJobDirID, args nodeWorktreePrepareArgs, result *nodeWorktreePrepareResult) string {
	git := tracker.git
	if err := client.nodePrepareFetch(ctx, tracker, clone, "--prune", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
		return nodeOutcomeGitFailed
	}
	if args.Sha != "" {
		if _, err := git(ctx, "-C", clone, "cat-file", "-e", args.Sha+"^{commit}"); err != nil {
			return nodePrepareShaMissing
		}
	}
	entries, err := nodeListWorktrees(ctx, git, clone)
	if err != nil {
		return nodeOutcomeGitFailed
	}
	expected := strings.ToLower(args.Sha)
	originTip := ""
	if out, err := git(ctx, "-C", clone, "rev-parse", "--verify", "refs/remotes/origin/"+args.Branch+"^{commit}"); err == nil {
		originTip = strings.TrimSpace(string(out))
	}
	if expected == "" {
		if originTip == "" {
			// No sha and no origin branch: nothing names the tip to prepare.
			return nodePrepareBranchElsewhere
		}
		expected = strings.ToLower(originTip)
	}
	if args.VerifyReuse && !strings.EqualFold(originTip, expected) {
		if originTip == "" || expected == "" {
			return nodePrepareBranchElsewhere
		}
		if _, err := git(ctx, "-C", clone, "merge-base", "--is-ancestor", expected, originTip); err != nil {
			return nodePrepareBranchElsewhere
		}
	}
	var atDir *nodeWorktreeEntry
	for i := range entries {
		if nodeSamePath(entries[i].Path, dir) {
			atDir = &entries[i]
		} else if entries[i].Branch == args.Branch {
			return nodePrepareBranchElsewhere
		}
	}
	intent := nodeWorktreeAddIntent{Mode: "branch", Branch: args.Branch, Sha: args.Sha}
	if atDir != nil && atDir.Locked {
		if args.VerifyReuse {
			return nodeRemoveLocked
		}
		if !nodeReclaimInterruptedAdd(ctx, git, clone, dir, entries, intent) {
			return nodeRemoveLocked
		}
		atDir = nil
	}
	if atDir != nil {
		if atDir.Branch != args.Branch {
			return nodePrepareBranchElsewhere
		}
		clean, err := nodeWorktreeClean(ctx, git, dir)
		if err != nil {
			return nodeOutcomeGitFailed
		}
		if !clean {
			return nodeOutcomeDirty
		}
		// Reuse needs the same expected tip as the create path below: the
		// stated sha, else the freshly fetched origin/<branch>.
		head, err := nodeGitHead(ctx, git, dir)
		if err != nil {
			return nodeOutcomeGitFailed
		}
		if !strings.EqualFold(head, expected) {
			if args.VerifyReuse {
				return nodePrepareBranchElsewhere
			}
			relation, err := nodeCommitRelation(ctx, git, clone, head, expected)
			if err != nil {
				return nodeOutcomeGitFailed
			}
			if relation != "behind" {
				result.Reason = nodeBranchRelationReason(head, expected, relation)
				return nodePrepareBranchElsewhere
			}
			collision, err := nodeIgnoredCheckoutCollision(ctx, git, dir, head, expected)
			if err != nil {
				return nodeOutcomeGitFailed
			}
			if collision {
				return nodeOutcomeDirty
			}
			// The dir must still be the one checked before the first write: a
			// swap for a link would fast-forward another job's worktree.
			if !nodeJobDirStillHeld(dir, jobDir) {
				return nodePrepareJobDirLink
			}
			if _, err := git(ctx, "-C", dir, "merge", "--ff-only", "--no-overwrite-ignore", expected); err != nil {
				return nodeOutcomeGitFailed
			}
			result.FastForwarded = true
		}
		return nodePrepareReused
	}
	if args.VerifyReuse {
		return nodePrepareBranchElsewhere
	}
	if _, err := git(ctx, "-C", clone, "show-ref", "--verify", "--quiet", "refs/heads/"+args.Branch); err == nil {
		out, err := git(ctx, "-C", clone, "rev-parse", "--verify", "refs/heads/"+args.Branch+"^{commit}")
		if err != nil {
			return nodeOutcomeGitFailed
		}
		local := strings.TrimSpace(string(out))
		if !strings.EqualFold(local, expected) {
			relation, err := nodeCommitRelation(ctx, git, clone, local, expected)
			if err != nil {
				return nodeOutcomeGitFailed
			}
			if relation != "behind" {
				result.Reason = nodeBranchRelationReason(local, expected, relation)
				return nodePrepareBranchElsewhere
			}
			if _, err := git(ctx, "-C", clone, "update-ref", "refs/heads/"+args.Branch, expected, local); err != nil {
				return nodeOutcomeGitFailed
			}
			result.FastForwarded = true
		}
		if err := tracker.add(ctx, client.nodeAddRunner(), clone, dir, nodeWorktreeAddIntent{Mode: "branch", Branch: args.Branch, Sha: args.Sha}, "-C", clone, "worktree", "add", dir, args.Branch); err != nil {
			return nodeOutcomeGitFailed
		}
		return nodePreparePrepared
	}
	if originTip == "" || !strings.EqualFold(originTip, expected) {
		return nodePrepareBranchElsewhere
	}
	if err := tracker.add(ctx, client.nodeAddRunner(), clone, dir, nodeWorktreeAddIntent{Mode: "branch", Branch: args.Branch, Sha: args.Sha}, "-C", clone, "worktree", "add", "-b", args.Branch, dir, expected); err != nil {
		return nodeOutcomeGitFailed
	}
	if err := nodeSetSuccessorUpstream(ctx, git, dir, args.Branch); err != nil {
		return nodeOutcomeGitFailed
	}
	return nodePreparePrepared
}

// nodePrepareSuccessor prepares a spec spawn's checkout as a local branch (hk
// 5118): the ref is refs/heads/<branch> and sha is the last pushed commit, so a
// successor continues the branch with a plain `git push` instead of a detached
// HEAD. With fetch — a snapshot hand-over (hk 5324) — sha is the snapshot
// commit, fetched under refs/panewire/handover/, and the worktree starts
// there; when the branch exists on origin it still tracks it for a plain
// `git push`.
//
// The freshly fetched origin/<branch> must still be that commit — or, for a
// snapshot, an ancestor of it or absent entirely when the branch was never
// pushed. Someone pushed after the brief, and a successor must not start
// behind it:
// `successor_stale want=<sha> origin=<sha>`. The branch is never forced or
// stolen: a worktree of the clone that already holds it refuses with
// `branch_in_use worktree=<dir>`, unless it is a finished predecessor's clean
// checkout that yields by detaching its HEAD (nodeReleaseHeldBranch).
// A worktree at dir is reused only on that
// branch, clean, at the commit; a local branch behind it is fast-forwarded
// and one ahead or diverged is someone else's work.
func (client *HubClient) nodePrepareSuccessor(ctx context.Context, tracker *nodeGitTracker, clone, dir string, jobDir nodeJobDirID, args nodeWorktreePrepareArgs, result *nodeWorktreePrepareResult) string {
	git := tracker.git
	result.CheckoutMode = nodeCheckoutBranch
	if err := client.nodePrepareFetch(ctx, tracker, clone, "--prune", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
		return nodeOutcomeGitFailed
	}
	if args.Fetch != "" {
		// The snapshot commit sits under refs/panewire/handover/, which the
		// full fetch above does not carry.
		if err := client.nodePrepareFetch(ctx, tracker, clone, "origin", args.Fetch); err != nil {
			return nodeOutcomeGitFailed
		}
	}
	want := strings.ToLower(args.Sha)
	if args.Fetch != "" {
		if _, err := git(ctx, "-C", clone, "cat-file", "-e", want+"^{commit}"); err != nil {
			result.Reason = "sha=" + want
			return nodePrepareShaMissing
		}
	}
	originTip := ""
	if out, err := git(ctx, "-C", clone, "rev-parse", "--verify", "refs/remotes/origin/"+args.Branch+"^{commit}"); err == nil {
		originTip = strings.ToLower(strings.TrimSpace(string(out)))
	}
	stale := originTip != want
	if stale && args.Fetch != "" {
		// A snapshot commit carries the pushed tip as an ancestor — or the
		// branch was never pushed, and the snapshot is the whole line. A
		// push after the snapshot is still a stale successor.
		if originTip == "" {
			stale = false
		} else if _, err := git(ctx, "-C", clone, "merge-base", "--is-ancestor", originTip, want); err == nil {
			stale = false
		}
	}
	if stale {
		if originTip == "" {
			originTip = "none"
		}
		result.Reason = "want=" + want + " origin=" + originTip
		return nodePrepareSuccessorStale
	}
	entries, err := nodeListWorktrees(ctx, git, clone)
	if err != nil {
		return nodeOutcomeGitFailed
	}
	if held := nodeBranchHolder(entries, dir, args.Branch); held != nil {
		// Another worktree of this clone holds the branch. The node never
		// forces or steals it; only a finished predecessor's clean, pushed
		// checkout is released (hk 5870).
		if !client.nodeReleaseHeldBranch(ctx, git, clone, *held, originTip, args.Fetch == "") {
			result.Reason = "worktree=" + held.Path
			return nodePrepareBranchInUse
		}
		if entries, err = nodeListWorktrees(ctx, git, clone); err != nil {
			return nodeOutcomeGitFailed
		}
		if remaining := nodeBranchHolder(entries, dir, args.Branch); remaining != nil {
			result.Reason = "worktree=" + remaining.Path
			return nodePrepareBranchInUse
		}
	}
	var atDir *nodeWorktreeEntry
	for i := range entries {
		if nodeSamePath(entries[i].Path, dir) {
			atDir = &entries[i]
		}
	}
	intent := nodeWorktreeAddIntent{Mode: "branch", Branch: args.Branch, Sha: want}
	if atDir != nil && atDir.Locked {
		if !nodeReclaimInterruptedAdd(ctx, git, clone, dir, entries, intent) {
			return nodeRemoveLocked
		}
		atDir = nil
	}
	localTip := ""
	if atDir == nil {
		if out, err := git(ctx, "-C", clone, "rev-parse", "--verify", "refs/heads/"+args.Branch+"^{commit}"); err == nil {
			localTip = strings.ToLower(strings.TrimSpace(string(out)))
		}
		// The branch is aligned to the commit before any worktree is added:
		// one behind it is fast-forwarded, and one ahead or diverged is
		// someone else's work.
		if localTip != "" && localTip != want {
			relation, err := nodeCommitRelation(ctx, git, clone, localTip, want)
			if err != nil {
				return nodeOutcomeGitFailed
			}
			if relation != "behind" {
				result.Reason = nodeBranchRelationReason(localTip, want, relation)
				return nodePrepareBranchElsewhere
			}
			if _, err := git(ctx, "-C", clone, "update-ref", "refs/heads/"+args.Branch, want, localTip); err != nil {
				return nodeOutcomeGitFailed
			}
			result.FastForwarded = true
		}
	}
	if atDir != nil {
		if atDir.Branch != args.Branch {
			return nodePrepareBranchElsewhere
		}
		clean, err := nodeWorktreeClean(ctx, git, dir)
		if err != nil {
			return nodeOutcomeGitFailed
		}
		if !clean {
			return nodeOutcomeDirty
		}
		head, err := nodeGitHead(ctx, git, dir)
		if err != nil {
			return nodeOutcomeGitFailed
		}
		if !strings.EqualFold(head, want) {
			relation, err := nodeCommitRelation(ctx, git, clone, head, want)
			if err != nil {
				return nodeOutcomeGitFailed
			}
			if relation != "behind" {
				result.Reason = nodeBranchRelationReason(head, want, relation)
				return nodePrepareBranchElsewhere
			}
			collision, err := nodeIgnoredCheckoutCollision(ctx, git, dir, head, want)
			if err != nil {
				return nodeOutcomeGitFailed
			}
			if collision {
				return nodeOutcomeDirty
			}
			// The same dir check as the branch reuse merge (hk 6402).
			if !nodeJobDirStillHeld(dir, jobDir) {
				return nodePrepareJobDirLink
			}
			if _, err := git(ctx, "-C", dir, "merge", "--ff-only", "--no-overwrite-ignore", want); err != nil {
				return nodeOutcomeGitFailed
			}
			result.FastForwarded = true
		}
		if originTip != "" {
			if err := nodeSetSuccessorUpstream(ctx, git, dir, args.Branch); err != nil {
				return nodeOutcomeGitFailed
			}
		}
		return nodePrepareReused
	}
	add := []string{"-C", clone, "worktree", "add", dir, args.Branch}
	if localTip == "" {
		start := want
		if args.Fetch != "" {
			// A snapshot successor branches at the snapshot commit, not at
			// the pushed tip.
			start = want
		}
		add = []string{"-C", clone, "worktree", "add", "-b", args.Branch, dir, start}
	}
	if err := tracker.add(ctx, client.nodeAddRunner(), clone, dir, intent, add...); err != nil {
		return nodeOutcomeGitFailed
	}
	if originTip != "" {
		// A snapshot successor keeps tracking origin/<branch> for a plain
		// `git push`; when the branch is not on origin at all there is no
		// upstream to set.
		if err := nodeSetSuccessorUpstream(ctx, git, dir, args.Branch); err != nil {
			// The add itself succeeded, so the failed prepare leaves no
			// worktree.
			nodeDiscardPreparedWorktree(tracker.runner, clone, dir)
			return nodeOutcomeGitFailed
		}
	}
	return nodePreparePrepared
}

// nodeBranchHolder is the worktree other than dir that holds branch, or nil.
func nodeBranchHolder(entries []nodeWorktreeEntry, dir, branch string) *nodeWorktreeEntry {
	for i := range entries {
		if !nodeSamePath(entries[i].Path, dir) && entries[i].Branch == branch {
			return &entries[i]
		}
	}
	return nil
}

// nodeReleaseHeldBranch detaches an inactive linked worktree so a successor
// can check out its branch. Pinned successors may also release holders behind
// the pushed tip. See docs/node-commands.md for the eligibility rules.
func (client *HubClient) nodeReleaseHeldBranch(ctx context.Context, git relayCommandRunner, clone string, held nodeWorktreeEntry, originTip string, allowBehind bool) bool {
	if held.Locked || held.Detached || held.Branch == "" || originTip == "" || nodeSamePath(held.Path, clone) {
		return false
	}
	common, err := nodeGitCommonDir(ctx, git, clone)
	if err != nil {
		return false
	}
	admin, ok := nodeHolderAdminDir(ctx, git, held.Path, common)
	if !ok {
		return false
	}
	head, err := nodeGitHead(ctx, git, held.Path)
	if err != nil {
		return false
	}
	if !strings.EqualFold(head, originTip) {
		if !allowBehind {
			return false
		}
		if _, err := git(ctx, "-C", held.Path, "merge-base", "--is-ancestor", head, originTip); err != nil {
			return false
		}
	}
	// Status normally refreshes the index on disk as a side effect.
	status, err := git(ctx, "-C", held.Path, "--no-optional-locks", "status", "--porcelain", "--ignored")
	if err != nil || strings.TrimSpace(string(status)) != "" {
		return false
	}
	if inUse, err := client.nodePaneInUse(ctx, held.Path); err != nil || inUse {
		return false
	}
	if !nodeDetachRegisteredHolder(ctx, git, common, admin, held, head) {
		return false
	}
	slog.Info("node detached successor branch holder", "path", held.Path, "commit", head)
	return true
}

// nodeHolderAdminDir validates both ends of the linked-worktree registration.
func nodeHolderAdminDir(ctx context.Context, git relayCommandRunner, holder, common string) (string, bool) {
	top, err := git(ctx, "-C", holder, "rev-parse", "--show-toplevel")
	if err != nil || !nodeSamePath(strings.TrimSpace(string(top)), holder) {
		return "", false
	}
	gitDir, err := git(ctx, "-C", holder, "rev-parse", "--absolute-git-dir")
	admin := fleet.ResolvedPath(strings.TrimSpace(string(gitDir)))
	if err != nil || filepath.Dir(admin) != filepath.Join(fleet.ResolvedPath(common), "worktrees") {
		return "", false
	}
	backlink, err := os.ReadFile(filepath.Join(admin, "gitdir"))
	if err != nil {
		return "", false
	}
	target := strings.TrimSuffix(string(backlink), "\n")
	if !filepath.IsAbs(target) {
		target = filepath.Join(admin, target)
	}
	return admin, nodeSamePath(target, filepath.Join(holder, ".git"))
}

// Prepare locks the registered HEAD and branch before checking the symbolic
// target. The old object ID alone also matches other branches at that commit.
func nodeDetachRegisteredHolder(ctx context.Context, git relayCommandRunner, common, admin string, held nodeWorktreeEntry, head string) bool {
	branch := "refs/heads/" + held.Branch
	ref := "worktrees/" + filepath.Base(admin) + "/HEAD"
	// Git's line protocol treats whitespace as a separator.
	if strings.ContainsAny(ref, " \t\r\n") || !validNodeRefName(held.Branch) || !nodeShaPattern.MatchString(head) {
		return false
	}
	flushesReplies, err := nodeGitVersionAtLeast(ctx, git, 2, 34)
	if err != nil || ctx.Err() != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	// Give Git EOF on request cancellation so it can roll back its own
	// lockfiles. Signal it only if it fails to exit after EOF.
	childCtx, stopChild := context.WithCancel(context.WithoutCancel(ctx))
	defer stopChild()
	cmd := nodeGitCommand(childCtx, "--git-dir", common, "update-ref", "--stdin")
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = time.Second
	openOutput := os.Pipe
	if !flushesReplies {
		openOutput = nodeGitTransactionOutput
	}
	stdout, replies, err := openOutput()
	if err != nil {
		return false
	}
	defer stdout.Close()
	defer replies.Close()
	cmd.Stdout = replies
	deadline, _ := ctx.Deadline()
	if err := stdout.SetReadDeadline(deadline); err != nil {
		return false
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return false
	}
	defer stdin.Close()
	if err := cmd.Start(); err != nil {
		return false
	}
	_ = replies.Close()
	defer func() {
		_ = stdin.Close()
		watchdog := time.AfterFunc(2*time.Second, stopChild)
		defer watchdog.Stop()
		_ = cmd.Wait()
	}()
	defer context.AfterFunc(ctx, func() {
		_ = stdin.Close()
		_ = stdout.SetReadDeadline(time.Now())
	})()
	output := bufio.NewScanner(stdout)
	if _, err := fmt.Fprintf(stdin, "start\noption no-deref\nupdate %s %s %s\nverify %s %s\nprepare\n", ref, head, head, branch, head); err != nil {
		return false
	}
	if !output.Scan() || output.Text() != "start: ok" || !output.Scan() || output.Text() != "prepare: ok" {
		return false
	}
	current, err := git(ctx, "--git-dir", common, "symbolic-ref", "--quiet", ref)
	if err != nil || strings.TrimSpace(string(current)) != branch {
		return false
	}
	if currentAdmin, ok := nodeHolderAdminDir(ctx, git, held.Path, common); !ok || currentAdmin != admin {
		return false
	}
	if _, err := os.Lstat(filepath.Join(admin, "locked")); !errors.Is(err, fs.ErrNotExist) {
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	if _, err := fmt.Fprintln(stdin, "commit"); err != nil {
		return false
	}
	return output.Scan() && output.Text() == "commit: ok"
}

// Git 2.31 through 2.33 rely on stdio line buffering for update-ref
// acknowledgments. Attach only stdout to a terminal and keep stdin a pipe.
func nodeGitTransactionOutput() (*os.File, *os.File, error) {
	master, tty, err := pty.Open()
	if err != nil {
		return nil, nil, err
	}
	defer master.Close()
	// The Darwin PTY master is opened as a blocking descriptor. Wrap a
	// nonblocking duplicate so Close can interrupt a read on cancellation.
	fd, err := unix.FcntlInt(master.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		tty.Close()
		return nil, nil, err
	}
	if err := unix.SetNonblock(fd, true); err != nil {
		_ = unix.Close(fd)
		tty.Close()
		return nil, nil, err
	}
	return os.NewFile(uintptr(fd), master.Name()), tty, nil
}

// nodeSetSuccessorUpstream makes the successor's local branch track
// origin/<branch>, so a plain `git push` in the worktree pushes the branch it
// continues. `git worktree add -b` leaves no upstream, and a branch a failed
// earlier prepare left behind may have none either.
func nodeSetSuccessorUpstream(ctx context.Context, git relayCommandRunner, dir, branch string) error {
	// Git cannot infer an upstream for an explicitly fetched ref when the
	// clone's configured fetch refspec is single-branch. Record the branch's
	// normal upstream mapping without changing remote.origin.fetch.
	if _, err := git(ctx, "-C", dir, "config", "--local", "branch."+branch+".remote", "origin"); err != nil {
		return err
	}
	_, err := git(ctx, "-C", dir, "config", "--local", "branch."+branch+".merge", "refs/heads/"+branch)
	return err
}

func nodeIgnoredCheckoutCollision(ctx context.Context, git relayCommandRunner, dir, head, expected string) (bool, error) {
	changed, err := git(ctx, "-C", dir, "diff", "--name-only", "-z", head, expected, "--")
	if err != nil {
		return false, err
	}
	ignored, err := git(ctx, "-C", dir, "ls-files", "--others", "--ignored", "--exclude-standard", "-z")
	if err != nil {
		return false, err
	}
	for _, path := range strings.Split(string(changed), "\x00") {
		if path == "" {
			continue
		}
		for _, local := range strings.Split(string(ignored), "\x00") {
			if local != "" && (path == local || strings.HasPrefix(path, local+"/") || strings.HasPrefix(local, path+"/")) {
				return true, nil
			}
		}
	}
	return false, nil
}

func nodeCommitRelation(ctx context.Context, git relayCommandRunner, clone, local, expected string) (string, error) {
	ancestor := func(a, b string) (bool, error) {
		_, err := git(ctx, "-C", clone, "merge-base", "--is-ancestor", a, b)
		if err == nil {
			return true, nil
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return false, nil
		}
		return false, err
	}
	behind, err := ancestor(local, expected)
	if err != nil {
		return "", err
	}
	if behind {
		return "behind", nil
	}
	ahead, err := ancestor(expected, local)
	if err != nil {
		return "", err
	}
	if ahead {
		return "ahead", nil
	}
	return "diverged", nil
}

func nodeBranchRelationReason(local, expected, relation string) string {
	return fmt.Sprintf("local=%s expected=%s relation=%s", utf8PrefixWithin(local, 7), utf8PrefixWithin(expected, 7), relation)
}

// nodePrepareDetached fetches the caller's closed ref, requires the commit
// to exist to be FETCH_HEAD or an ancestor of it (a ref that contains
// the sha, see docs/node-commands.md), and reuses only a clean worktree
// detached at exactly that sha. The worktree is always detached at args.Sha.
//
// A request that carries the sparse lists is added with --no-checkout, then
// gets the node's own pattern list (`sparse-checkout set --no-cone --stdin`)
// and `checkout --detach`; an existing worktree has the list re-applied, so a
// reuse says "sparse" only when the files really are. A git older than the
// sparse floor, a node that never advertised the capability, prepares the full
// checkout instead and says "full" (hk 5098).
func (client *HubClient) nodePrepareDetached(ctx context.Context, tracker *nodeGitTracker, clone, dir string, jobDir nodeJobDirID, args nodeWorktreePrepareArgs, result *nodeWorktreePrepareResult) string {
	git := tracker.git
	result.CheckoutMode = nodeCheckoutFull
	if err := client.nodePrepareFetch(ctx, tracker, clone, "origin", args.Fetch); err != nil {
		return nodeOutcomeGitFailed
	}
	fetched, err := git(ctx, "-C", clone, "rev-parse", "--verify", "FETCH_HEAD^{commit}")
	if err != nil {
		return nodePrepareShaMissing
	}
	if _, err := git(ctx, "-C", clone, "cat-file", "-e", args.Sha+"^{commit}"); err != nil {
		return nodePrepareShaMissing
	}
	if !strings.EqualFold(strings.TrimSpace(string(fetched)), args.Sha) {
		if _, err := git(ctx, "-C", clone, "merge-base", "--is-ancestor", args.Sha, "FETCH_HEAD"); err != nil {
			return nodePrepareShaMissing
		}
	}
	sparse := len(args.Exclude) != 0 || len(args.Include) != 0
	if sparse {
		if ok, err := nodeGitVersionAtLeast(ctx, git, checkoutSparseGitMajor, checkoutSparseGitMinor); err != nil || !ok {
			// The full checkout is a superset: never wrong, only larger.
			sparse = false
		}
	}
	entries, err := nodeListWorktrees(ctx, git, clone)
	if err != nil {
		return nodeOutcomeGitFailed
	}
	var atDir *nodeWorktreeEntry
	for i := range entries {
		if nodeSamePath(entries[i].Path, dir) {
			atDir = &entries[i]
		}
	}
	intent := nodeWorktreeAddIntent{Mode: "detached", Sha: args.Sha}
	if atDir != nil && atDir.Locked {
		if !nodeReclaimInterruptedAdd(ctx, git, clone, dir, entries, intent) {
			return nodeRemoveLocked
		}
		atDir = nil
	}
	if atDir != nil {
		head, err := nodeGitHead(ctx, git, dir)
		if err != nil {
			return nodeOutcomeGitFailed
		}
		if !atDir.Detached || !strings.EqualFold(head, args.Sha) {
			return nodePrepareBranchElsewhere
		}
		clean, err := nodeWorktreeClean(ctx, git, dir)
		if err != nil {
			return nodeOutcomeGitFailed
		}
		if !clean {
			return nodeOutcomeDirty
		}
		if !nodeJobDirStillHeld(dir, jobDir) {
			return nodePrepareJobDirLink
		}
		if sparse {
			if err := nodeApplySparseCheckout(ctx, tracker, client.nodeGitStdinRunner(), dir, args); err != nil {
				return nodeOutcomeGitFailed
			}
			result.CheckoutMode = nodeCheckoutSparse
		} else if err := nodeDisableSparseCheckout(ctx, tracker, dir, args.Sha); err != nil {
			// A worktree this job prepared sparse earlier stays sparse until
			// it is turned off; reusing it as "full" would report paths that
			// are not on disk.
			return nodeOutcomeGitFailed
		}
		if !nodeJobDirStillHeld(dir, jobDir) {
			return nodePrepareJobDirLink
		}
		return nodePrepareReused
	}
	add := []string{"-C", clone, "worktree", "add", "--detach", dir, args.Sha}
	if sparse {
		// The tree is filled after the pattern list exists, so no excluded
		// path is ever written and removed again.
		add = []string{"-C", clone, "worktree", "add", "--no-checkout", "--detach", dir, args.Sha}
	}
	if err := tracker.add(ctx, client.nodeAddRunner(), clone, dir, intent, add...); err != nil {
		return nodeOutcomeGitFailed
	}
	if sparse {
		if err := nodeApplySparseCheckout(ctx, tracker, client.nodeGitStdinRunner(), dir, args); err != nil {
			// The add itself succeeded, so the interrupted-add path is over:
			// remove the half-made worktree the same forced way it does.
			nodeDiscardPreparedWorktree(tracker.runner, clone, dir)
			return nodeOutcomeGitFailed
		}
		result.CheckoutMode = nodeCheckoutSparse
	}
	return nodePreparePrepared
}

// nodeDisableSparseCheckout restores the whole tree of a reused worktree that
// carries sparse patterns from an earlier prepare, so a non-sparse reuse is
// really full. A worktree that is not sparse is left alone: `sparse-checkout
// list` then fails, which is the proof there is nothing to undo (hk 5098
// review).
func nodeDisableSparseCheckout(ctx context.Context, tracker *nodeGitTracker, dir, sha string) error {
	listed, err := tracker.git(ctx, "-C", dir, "sparse-checkout", "list")
	if err != nil || strings.TrimSpace(string(listed)) == "" {
		return nil
	}
	if _, err := tracker.git(ctx, "-C", dir, "sparse-checkout", "disable"); err != nil {
		return err
	}
	_, err = tracker.git(ctx, "-C", dir, "checkout", "--detach", sha)
	return err
}

// nodeCheckoutSparse, nodeCheckoutFull and nodeCheckoutBranch are the
// checkout_mode values the spawn answer and the job record carry (hk 5098, hk
// 5118).
const (
	nodeCheckoutSparse = "sparse"
	nodeCheckoutFull   = "full"
	nodeCheckoutBranch = "branch"
)

// nodeApplySparseCheckout writes the node's own pattern list into dir and
// checks the pinned commit out over it. The list goes on stdin: it is never
// part of a command line or a shell, so a path with a space, a quote or a
// metacharacter is carried exactly as the spec named it.
func nodeApplySparseCheckout(ctx context.Context, tracker *nodeGitTracker, stdin nodeGitStdinRunner, dir string, args nodeWorktreePrepareArgs) error {
	patterns := strings.Join(spawnargs.SparsePatterns(args.Exclude, args.Include), "\n") + "\n"
	if _, err := tracker.gitStdin(ctx, stdin, patterns, "-C", dir, "sparse-checkout", "set", "--no-cone", "--stdin"); err != nil {
		return err
	}
	_, err := tracker.git(ctx, "-C", dir, "checkout", "--detach", args.Sha)
	return err
}

// nodeDiscardPreparedWorktree removes a worktree this prepare added when a
// later step fails (run outside the tracker, which keeps that step's error),
// through the same forced removal the interrupted-add
// cleanup uses, so a failed spawn leaves no worktree behind (hk 5098).
func nodeDiscardPreparedWorktree(git relayCommandRunner, clone, dir string) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := git(cleanupCtx, "-C", clone, "worktree", "remove", "--force", "--force", dir); err != nil {
		slog.Warn("node worktree sparse cleanup failed", "path", dir, "err", err)
	}
}

func (client *HubClient) nodeWorktreeRemove(ctx context.Context, args nodeWorktreeRemoveArgs) (answer any, code string) {
	startedAt := client.nowUTC()
	var leftoversJob string
	var leftoversKept nodeKeptCommits
	var leftoversCtx context.Context
	if leftovers := args.Leftovers; leftovers != nil {
		var cancel context.CancelFunc
		leftoversCtx, cancel = context.WithTimeout(ctx, client.leftoversRunBudget())
		defer cancel()
		ctx = leftoversCtx
		defer func() {
			result, _ := answer.(nodeWorktreeRemoveResult)
			// Past the bound, a refusal that left the folder in place is the
			// bound's doing. A folder that could not be restored says so.
			if code == "" && result.Outcome != nodeRemoveRemoved && leftoversCtx.Err() != nil {
				if _, err := os.Stat(args.Cwd); err == nil {
					if result.Outcome != nodeRemoveLeftoversUnsaved {
						result = nodeLeftoversUnsaved("save_failed", leftoversJob)
					}
					result.Reason = "save_failed"
					answer = result
				}
			}
			if ref, commits := leftoversKept.answer(); ref != "" && result.Outcome == nodeRemoveLeftoversUnsaved {
				result.KeptRef, result.KeptCommits = ref, commits
				// The two fields take room the file list may have filled.
				files := result.Files
				result.Files = nil
				result.Files = nodeBoundRemovePaths(result, files)
				answer = result
			}
			leftovers.log(result, code, leftoversJob, leftoversKept)
		}()
	}
	if snapshot := args.Snapshot; snapshot != nil {
		defer func() {
			result, _ := answer.(nodeWorktreeRemoveResult)
			snapshot.log(result, code)
		}()
	}
	git := client.nodeGitRunner()
	if args.UntouchedS != nil || args.Leftovers != nil {
		git = nodeGitWithoutOptionalLocks(git)
	}
	if ok, err := nodeGitVersionOK(ctx, git); err != nil {
		return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}, ""
	} else if !ok {
		return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitTooOld}, ""
	}
	workRoot, err := client.nodeWorkRoot()
	if err != nil {
		return nil, "work_root_unset"
	}
	worktree := nodeWorktreeInspect(ctx, git, args.Cwd).Worktree
	if worktree == nil {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeGone}, ""
	}
	if !nodeWorktreeWithinWorkRoot(workRoot, worktree) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveOutsideWorkRoot}, ""
	}
	if !strings.EqualFold(worktree.Head, args.ExpectHead) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}, ""
	}
	main := filepath.Dir(worktree.Common)
	lockPath, err := nodeGitOpLockPath(main)
	if err != nil {
		return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}, ""
	}
	wait := client.nodeGitOpWait()
	release, err := acquireNodeGitOpLock(ctx, lockPath, wait)
	if err != nil {
		switch {
		case errors.Is(err, errNodeGitOpBusy):
			return nodeWorktreeRemoveResult{Outcome: nodeOutcomeBusy, RetryAfterS: nodeGitOpRetryAfter(wait)}, ""
		case errors.Is(err, errNodeGitOpCancelled):
			return nodeWorktreeRemoveResult{Outcome: nodeOutcomeCancelled}, ""
		}
		return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}, ""
	}
	defer release()

	// The inspection above is stale by the time the lock is held; re-resolve
	// before any check that trusts it.
	worktree = nodeWorktreeInspect(ctx, git, args.Cwd).Worktree
	if worktree == nil {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeGone}, ""
	}
	if !nodeWorktreeWithinWorkRoot(workRoot, worktree) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveOutsideWorkRoot}, ""
	}
	if !strings.EqualFold(worktree.Head, args.ExpectHead) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}, ""
	}
	currentMain := filepath.Dir(worktree.Common)
	if !nodeSamePath(main, currentMain) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}, ""
	}
	main = currentMain
	entries, err := nodeListWorktrees(ctx, git, main)
	if err != nil {
		return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}, ""
	}
	var entry *nodeWorktreeEntry
	for i := range entries {
		if nodeSamePath(entries[i].Path, worktree.Path) {
			entry = &entries[i]
		}
	}
	switch {
	case entry == nil:
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveUnregistered}, ""
	case entry.Locked:
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveLocked}, ""
	case args.Detached && (entry.Branch != "" || !entry.Detached):
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveNotDetached}, ""
	case !args.Detached && entry.Branch == "":
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveDetached}, ""
	case args.Detached && args.UntouchedS == nil && (!nodeSamePath(filepath.Dir(worktree.Path), workRoot) || !nodeReviewerDirPattern.MatchString(filepath.Base(worktree.Path))):
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveOutsideWorkRoot}, ""
	}
	if args.UntouchedS != nil {
		if outcome := client.nodeWorktreeUntouchedRefusal(ctx, git, workRoot, worktree.Path, *args.UntouchedS); outcome != "" {
			return nodeWorktreeRemoveResult{Outcome: outcome}, ""
		}
	}
	if args.Leftovers != nil {
		leftoversJob = nodeLeftoversJob(client.jobsInboxRoot, worktree.Path, startedAt)
	}
	if args.Snapshot != nil {
		if outcome := client.nodeWorktreeProcessRefusal(ctx, worktree.Path); outcome != "" {
			return nodeWorktreeRemoveResult{Outcome: outcome}, ""
		}
		if !args.Snapshot.proven(ctx, git, worktree.Path, worktree.Head) {
			return nodeWorktreeRemoveResult{Outcome: nodeRemoveSnapshotUnavailable}, ""
		}
	}
	var checkout *os.File
	if args.Snapshot != nil || args.Leftovers != nil {
		checkout, err = pinNodeSnapshotCheckout(workRoot, worktree.Path)
		if err != nil {
			return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}, ""
		}
		defer checkout.Close()
		if !nodeSnapshotCheckoutMatches(checkout, worktree.Path) {
			return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}, ""
		}
	}
	var first nodeWorktreeCleanliness
	var refusal nodeWorktreeRemoveResult
	if args.Leftovers == nil {
		first, refusal = nodeWorktreeRemovalLook(ctx, git, worktree.Path, args, false)
		first.checkout = checkout
		if refusal.Outcome != "" {
			return refusal, ""
		}
	} else {
		first.checkout = checkout
	}
	// With keep_commits, origin itself is asked what GitHub does not have, just
	// before the save, and no local ref can answer for it.
	keepCommits := args.Leftovers != nil && args.Leftovers.KeepCommits != nil
	if !args.Detached && args.Snapshot == nil {
		// origin/* refs are a cache: refresh them before they prove "merged" or
		// "pushed", and fail closed when the remote cannot be read.
		if _, err := git(ctx, "-C", main, "fetch", "--prune", "--no-tags", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
			if keepCommits {
				return nodeLeftoversUnsaved("commits_unsaved", leftoversJob), ""
			}
			// Inconclusive, not a proven "unmerged": nothing is removed either way.
			return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}, ""
		}
		if !keepCommits && !nodeBranchReleased(ctx, git, main, entry.Branch, args.Base) {
			return nodeWorktreeRemoveResult{Outcome: nodeRemoveUnmerged}, ""
		}
	}
	// Ignored files, then live panes, are read last, right before removal,
	// so the window for a new file or a new pane is as short as possible.
	if refusal := nodeWorktreeRemovalIgnored(ctx, git, worktree.Path, args.Regenerable); refusal.Outcome != "" {
		return refusal, ""
	}
	// The pane list is a stale snapshot the moment it is read, so the usage
	// check re-reads it immediately before the removal itself.
	inUse, err := client.nodePaneInUse(ctx, worktree.Path)
	if err != nil {
		return nodeWorktreeRemoveResult{Outcome: nodeRemovePaneScanFailed}, ""
	}
	if inUse {
		return nodeWorktreeRemoveResult{Outcome: nodeRemovePaneInUse}, ""
	}
	var key string
	if args.Leftovers != nil {
		if outcome := client.nodeWorktreeProcessRefusal(nodePinnedScanContext(ctx, checkout), worktree.Path); outcome != "" {
			return nodeWorktreeRemoveResult{Outcome: outcome}, ""
		}
		if !nodeSnapshotCheckoutMatches(checkout, worktree.Path) {
			return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}, ""
		}
		first.leftovers, refusal = client.nodeSaveLeftovers(ctx, checkout, worktree.Path, entry.Branch, worktree.Head, leftoversJob, *args.Leftovers, &leftoversKept)
		if refusal.Outcome != "" {
			return refusal, ""
		}
		defer first.leftovers.objects.remove()
	} else if len(first.local) > 0 {
		if !nodeSnapshotCheckoutMatches(checkout, worktree.Path) {
			return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}, ""
		}
		// The index can hide tracked edits. Prove the tree before disclosing
		// any local bytes and check it again in holding for later changes.
		current, refusal := nodeWorktreeRemovalLook(ctx, git, worktree.Path, args, true)
		if refusal.Outcome != "" {
			return refusal, ""
		}
		if refusal := nodeWorktreeRemovalIgnored(ctx, git, worktree.Path, args.Regenerable); refusal.Outcome != "" {
			return refusal, ""
		}
		// A pane scan can span a change to the checkout or Git's excludes.
		// Never publish from an enumeration the fresh look no longer confirms.
		if !slices.Equal(first.local, current.local) {
			var changed []string
			for _, name := range slices.Concat(first.local, current.local) {
				_, before := slices.BinarySearch(first.local, name)
				_, now := slices.BinarySearch(current.local, name)
				if before != now {
					changed = append(changed, name)
				}
			}
			return nodeUnsaved("changed_after_save", changed...), ""
		}
		// Git removes a checkout in place only without local files, and the
		// node deletes none to make it agree: say so before any is sent.
		switch inPlace, err := client.nodeWorktreeNeedsInPlace(ctx, git, workRoot, worktree.Path, checkout); {
		case err != nil:
			return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}, ""
		case inPlace:
			return nodeUnsaved("in_place", current.local...), ""
		}
		saveCtx, cancel := client.nodeDeadline(ctx, client.snapshotSaveBudget())
		first.saved, key, refusal = client.nodeSaveLocalFiles(saveCtx, checkout, *args.Snapshot, current.local)
		cancel()
		if refusal.Outcome != "" {
			return refusal, ""
		}
	}
	result := client.nodeWorktreeRemoveGuarded(ctx, git, workRoot, worktree, entry.Branch, args, first)
	if args.Snapshot != nil && result.Outcome == nodeRemoveRemoved {
		result.Snapshot = args.Snapshot.Commit
		if len(first.saved) > 0 {
			result.reportSaved(first.saved, key)
		}
	}
	if args.Leftovers != nil && result.Outcome == nodeRemoveRemoved {
		result.LeftoversDocument = first.leftovers.document
		result.Patch = first.leftovers.patch
		result.Job = leftoversJob
		result.KeptRef, result.KeptCommits = leftoversKept.answer()
		nodeReportChanged(&result, first.leftovers.changed)
	}
	return result, ""
}

// nodePaneInUse reports whether any live pane — agent or plain shell — sits
// inside path, read fresh from `herdr pane list` in every session the node can
// reach (nodePaneSessions, hk 5883). Only a session herdr reports as
// session_not_found counts as having no panes (hk 6187, narrowed in hk 6214).
// Every other failure, server_not_running included, counts as in use: the answer
// is true with an error naming that session. Both callers refuse on the error,
// and worktree.remove does not pass it on, so the warning logged here is where
// the session name is recorded.
func (client *HubClient) nodePaneInUse(ctx context.Context, path string) (bool, error) {
	sessions, err := client.nodePaneSessions()
	if err != nil {
		return true, fmt.Errorf("pane scan: job pane bindings: %w", err)
	}
	for _, session := range sessions {
		var panes []nodeHerdrRow
		if _, err := herdrpanes.List(ctx, client.nodeHerdrRunnerForSession(session), func(out []byte) (err error) {
			panes, err = nodeHerdrRows(out, "panes")
			return err
		}); err != nil {
			if herdrpanes.SessionNotFound(nil, err) {
				continue
			}
			slog.Warn("pane scan: herdr session unreadable, holder kept", "session", session, "err", err)
			return true, fmt.Errorf("herdr session %q: %w", session, err)
		}
		for _, pane := range panes {
			if nodePathWithin(path, pane.Cwd) {
				return true, nil
			}
		}
	}
	return false, nil
}

// nodePaneSessions lists the herdr sessions a pane scan reads: the spawn session
// first, then each other session a job pane binding under the inbox root records.
// Bindings of ended jobs are kept whatever their age: a job ending does not close
// its pane, so an ended job's session can still hold a live pane (hk 6214). A
// session that is gone is skipped at read time by nodePaneInUse instead. A missing
// jobs directory means no job has bound a pane; any other failure to read the
// bindings is returned, so the caller fails closed.
func (client *HubClient) nodePaneSessions() ([]string, error) {
	spawn := client.herdrSessionFor("", "")
	sessions := []string{spawn}
	if client == nil || client.jobsInboxRoot == "" {
		return sessions, nil
	}
	seen := map[string]bool{spawn: true}
	err := hubIndexFor(client.jobsInboxRoot).visitJobs(nil, true, func(job *hubIndexedJob) bool {
		for _, binding := range job.bindings {
			if !seen[binding.session] {
				seen[binding.session] = true
				sessions = append(sessions, binding.session)
			}
		}
		return true
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	return sessions, nil
}

// nodeQuotaRefresh is a closed call: the pools this host measures natively are
// measured in this process, every other pool runs exactly `pacelever refresh
// <pool>` (a pool in shadow also logs the node's own measurement beside it);
// no other argv is reachable from the wire.
func (client *HubClient) nodeQuotaRefresh(ctx context.Context, args nodeQuotaRefreshArgs) (any, string) {
	ctx, cancel := context.WithTimeout(ctx, fleetQuotaTimeout)
	defer cancel()
	if !isNativeQuotaPool(args.Pool) {
		client.warnMessage("quota.refresh: " + args.Pool + " 풀에는 native 측정 소스가 없습니다")
		return nil, "refresh_failed"
	}
	source := client.nativeQuotaSource(args.Pool)
	marked := client.loginScreenMarked(args.Pool)
	started := client.nowUTC()
	readings, measuredHere, err := source.RefreshAccounts(ctx)
	if err != nil {
		return nil, "refresh_failed"
	}
	if measuredHere {
		client.noteOwnQuotaMeasurement(args.Pool, started)
	}
	if marked && !measuredHere && source.measurableHere(ctx) {
		probed := client.nowUTC()
		switch source.probeLogin(ctx) {
		case loginProbeLoginPresent:
			client.noteOwnQuotaMeasurement(args.Pool, probed)
		case loginProbeLoginMissing:
			return nil, "refresh_failed"
		}
	}
	if readings[0].Key == "" {
		client.noteQuotaUnknown(args.Pool)
	} else {
		client.noteQuotaAccount(args.Pool, readings[0].Key)
	}
	return nodeQuotaRefreshResult{Outcome: nodeQuotaRefreshed}, ""
}
