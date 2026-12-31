package panewire

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/panewire/internal/cmdoutput"
	"github.com/mgh3326/panewire/internal/durable"
	"github.com/mgh3326/panewire/internal/fleet"
	"golang.org/x/sys/unix"
)

const (
	nodeWorktreeHoldDir        = ".panewire-removing"
	nodeWorktreeHoldChecking   = ".checking"
	nodeWorktreeHoldKeep       = ".keep"
	nodeWorktreeHoldOwner      = ".owner"
	nodeWorktreeHoldVersion    = "panewire worktree removal v1\n"
	nodeWorktreeApprovalPrefix = ".approved-"
	nodeWorktreeRemoveBudget   = 30 * time.Second
	// The approval record's temporary file is the longest name written in the
	// holding directory: durable adds "." and "-" plus 16 hex characters.
	nodeWorktreeTempNameExtra = len(".") + len("-") + 16
)

// A final name is safe to delete after a restart. In this process it is
// pending until the reply so another command's sweep cannot delete it early.
type nodeWorktreeHold struct {
	workRoot string
	name     string
}

var (
	nodeWorktreeSweepMu    sync.Mutex
	nodeWorktreeHoldInitMu sync.Mutex
	nodeWorktreePendingMu  sync.Mutex
	nodeWorktreePending    = map[string]bool{}
)

func nodeWorktreeRemovalIgnored(ctx context.Context, git relayCommandRunner, dir string, regenerable []string) nodeWorktreeRemoveResult {
	ignored, err := nodeWorktreeIgnored(ctx, git, dir)
	if err != nil {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveStatusCheckFailed}
	}
	var unsafe []string
	for _, name := range ignored {
		if !nodeRegenerable(regenerable, name) {
			unsafe = append(unsafe, name)
		}
	}
	if len(unsafe) > 0 {
		// Every path is checked. Only the reported list is bounded.
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveIgnoredFiles, Files: unsafe[:min(len(unsafe), 64)]}
	}
	return nodeWorktreeRemoveResult{}
}

func (client *HubClient) removeBudget() time.Duration {
	if client.nodeWorktreeRemoveTimeout > 0 {
		return client.nodeWorktreeRemoveTimeout
	}
	return nodeWorktreeRemoveBudget
}

func (client *HubClient) nodeWorktreeRemoveGuarded(ctx context.Context, git relayCommandRunner, workRoot string, tree *nodeWorktree, branch string, args nodeWorktreeRemoveArgs, first nodeWorktreeCleanliness) nodeWorktreeRemoveResult {
	failed := nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}
	workRoot = fleet.ResolvedPath(workRoot)
	root, err := os.OpenRoot(workRoot)
	if err != nil {
		slog.Error("worktree.remove: open work root failed", "path", workRoot)
		return failed
	}
	defer root.Close()
	holds, holdDir, err := openNodeWorktreeHolds(root, true)
	if err != nil {
		slog.Error("worktree.remove: open owned holding directory failed", "path", workRoot)
		return failed
	}
	defer holdDir.Close()
	defer holds.Close()

	submodules, err := nodeWorktreeHasSubmodules(ctx, git, tree.Path)
	if err != nil {
		slog.Error("worktree.remove: check submodules failed", "path", tree.Path)
		return failed
	}
	// Repeat any requested process scan immediately before the move or
	// in-place removal.
	processRefusal := func() string {
		if args.UntouchedS == nil && args.Snapshot == nil && args.Leftovers == nil {
			return ""
		}
		if args.Leftovers != nil {
			// Saving takes long enough for a new pane to open.
			switch inUse, err := client.nodePaneInUse(ctx, tree.Path); {
			case err != nil:
				return nodeRemovePaneScanFailed
			case inUse:
				return nodeRemovePaneInUse
			}
		}
		return client.nodeWorktreeProcessRefusal(nodePinnedScanContext(ctx, first.checkout), tree.Path)
	}
	// Git removes a checkout in place only when it is clean, and the node does
	// not force it, so there an expendable change still answers dirty.
	inPlace := func() nodeWorktreeRemoveResult {
		if args.Snapshot != nil {
			// An EXDEV move may have raced a new file. Check at the actual
			// deletion boundary, including files Git would silently discard.
			current, refusal := nodeWorktreeRemovalLook(ctx, git, tree.Path, args, false)
			if refusal.Outcome != "" {
				return refusal
			}
			if refusal := nodeWorktreeRemovalIgnored(ctx, git, tree.Path, args.Regenerable); refusal.Outcome != "" {
				return refusal
			}
			if refusal := nodeCheckSaved(tree.Path, current.local, first); refusal.Outcome != "" {
				return refusal
			}
			// Saved files stay where they are, so git would refuse.
			if len(first.saved) > 0 {
				return nodeUnsaved("in_place", current.local...)
			}
			if len(current.expended) > 0 || !nodeEvidenceIndexComparable(ctx, git, tree.Path) {
				return nodeWorktreeDirtyResult(args, current.expended)
			}
		} else if args.Leftovers != nil {
			if refusal := nodeWorktreeLeftoversLook(ctx, tree.Path, args, first); refusal.Outcome != "" {
				return refusal
			}
			if refusal := nodeWorktreeRemovalIgnored(ctx, git, tree.Path, args.Regenerable); refusal.Outcome != "" {
				return refusal
			}
			// Git removes in place only a clean checkout, and the node does
			// not force it: saved edits stay where they are.
			if len(first.leftovers.changed) > 0 {
				return nodeLeftoversUnsaved("save_failed", first.leftovers.job, first.leftovers.changed...)
			}
			// The rebuild took long enough for a pane or a process to enter.
			if outcome := processRefusal(); outcome != "" {
				return nodeWorktreeRemoveResult{Outcome: outcome}
			}
			if ctx.Err() != nil {
				return nodeLeftoversUnsaved("save_failed", first.leftovers.job)
			}
		} else if len(first.expended) > 0 {
			return nodeWorktreeDirtyResult(args, first.expended)
		}
		result := nodeWorktreeRemoveInPlace(ctx, git, tree, branch, args.Detached, first.disposable)
		nodeReportChanged(&result, first.changed)
		return result
	}
	if submodules {
		if outcome := processRefusal(); outcome != "" {
			return nodeWorktreeRemoveResult{Outcome: outcome}
		}
		return inPlace()
	}

	admin, gitdir, err := openNodeWorktreeRemovalAdmin(ctx, git, tree)
	if err != nil {
		slog.Error("worktree.remove: validate registration failed", "path", tree.Path)
		return failed
	}
	defer admin.Close()

	original := filepath.Join(fleet.ResolvedPath(filepath.Dir(tree.Path)), filepath.Base(tree.Path))
	rel, err := filepath.Rel(workRoot, original)
	if err != nil || !filepath.IsLocal(rel) || rel == "." ||
		rel == nodeWorktreeHoldDir || strings.HasPrefix(rel, nodeWorktreeHoldDir+string(filepath.Separator)) {
		slog.Error("worktree.remove: resolve rename source failed", "path", tree.Path)
		return failed
	}
	parent, err := root.Open(filepath.Dir(rel))
	if err != nil {
		slog.Error("worktree.remove: open rename source parent failed", "path", tree.Path)
		return failed
	}
	defer parent.Close()
	// Leave room for the random component and the longest name built on it.
	suffix := "-" + rand.Text()
	originalName := filepath.Base(rel)
	name := utf8PrefixWithin(originalName, 255-len(suffix)-len(nodeWorktreeApprovalPrefix)-nodeWorktreeTempNameExtra) + suffix
	checking := name + nodeWorktreeHoldChecking
	rename := client.nodeWorktreeHoldRename
	if rename == nil {
		rename = unix.Renameat
	}
	originalFD, holdFD := int(parent.Fd()), int(holdDir.Fd())
	var originalStat unix.Stat_t
	if err := unix.Fstatat(originalFD, originalName, &originalStat, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
		originalStat.Mode&unix.S_IFMT != unix.S_IFDIR {
		slog.Error("worktree.remove: rename source is not a directory", "path", tree.Path)
		return failed
	}
	if outcome := processRefusal(); outcome != "" {
		return nodeWorktreeRemoveResult{Outcome: outcome}
	}
	if ctx.Err() != nil {
		if args.Leftovers != nil {
			return nodeLeftoversUnsaved("save_failed", first.leftovers.job, first.leftovers.changed...)
		}
		slog.Error("worktree.remove: cancelled before rename", "path", tree.Path)
		return failed
	}
	if err := rename(originalFD, originalName, holdFD, checking); err != nil {
		if errors.Is(err, unix.EXDEV) {
			return inPlace()
		}
		slog.Error("worktree.remove: rename into holding directory failed", "path", tree.Path)
		return failed
	}

	budget := client.removeBudget()
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	heldPath := filepath.Join(workRoot, nodeWorktreeHoldDir, checking)
	statusGit := git
	if client.nodeGit == nil {
		statusGit = nodeWorktreeStrictStatus
		if args.UntouchedS != nil || args.Leftovers != nil {
			statusGit = nodeGitWithoutOptionalLocks(statusGit)
		}
	}
	// With leftovers the command's own bound holds until the last check: past it
	// the folder goes back. The drop then has a budget of its own, so a long
	// check takes none of it.
	checkCtx := finishCtx
	if args.Leftovers != nil {
		checkCtx = ctx
	}
	held, refusal := nodeWorktreeCheckHeld(checkCtx, statusGit, holdDir, checking, heldPath, admin.Name(), args, first)
	if refusal.Outcome == "" && args.Snapshot != nil {
		refusal = nodeCheckSaved(heldPath, held.local, first)
	}
	if refusal.Outcome == "" && args.Leftovers != nil && ctx.Err() != nil {
		refusal = nodeLeftoversUnsaved("save_failed", first.leftovers.job, first.leftovers.changed...)
	}
	if refusal.Outcome == "" {
		// Approve while the registration is still intact, so a failed write
		// can be undone. The sweep deletes only the final name, which does not
		// exist until the registration is gone.
		if err := approveNodeWorktreeHold(holds, holdDir, checking, name); err != nil {
			slog.Error("worktree.remove: approve held checkout failed", "path", heldPath)
			refusal = failed
		} else {
			// Git resolves removal by pathname. Redirect only this registration
			// to a private, vacant path so a replacement at the original name
			// is never a target of Git's deletion.
			private := filepath.Join(workRoot, nodeWorktreeHoldDir, ".registration"+suffix)
			dropCtx := finishCtx
			if args.Leftovers != nil {
				var cancelDrop context.CancelFunc
				dropCtx, cancelDrop = context.WithTimeout(context.WithoutCancel(ctx), budget)
				defer cancelDrop()
			}
			result := nodeWorktreeDropHeldRegistration(dropCtx, git, tree, branch, args.Detached, held.disposable, admin, gitdir, private)
			if result.Outcome == nodeRemoveRemoved {
				nodeWorktreePendingMu.Lock()
				err := rename(holdFD, checking, holdFD, name)
				if err == nil {
					nodeWorktreePending[name] = true
				}
				nodeWorktreePendingMu.Unlock()
				if err != nil {
					slog.Error("worktree.remove: finalize held checkout failed", "path", heldPath)
					return failed
				}
				result.hold = &nodeWorktreeHold{workRoot: workRoot, name: name}
				nodeReportChanged(&result, held.changed)
				return result
			}
			refusal = result
		}
	}

	// The checkout is not to be deleted, so withdraw any approval. A failed
	// write may still have published the record.
	if err := holds.Remove(nodeWorktreeApprovalPrefix + name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Error("worktree.remove: clear held approval failed", "path", heldPath)
	}
	// An occupied original name belongs to another operation. Preserve both.
	if err := unix.Fstatat(originalFD, originalName, &originalStat, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, fs.ErrNotExist) &&
		nodeWorktreeAdminMatches(admin, gitdir) {
		if err := rename(holdFD, checking, originalFD, originalName); err == nil {
			return refusal
		}
	}
	if err := rename(holdFD, checking, holdFD, name+nodeWorktreeHoldKeep); err == nil {
		heldPath = filepath.Join(workRoot, nodeWorktreeHoldDir, name+nodeWorktreeHoldKeep)
	}
	// If even the .keep rename failed, .checking is also protected.
	slog.Error("worktree.remove: restore held worktree failed", "path", heldPath)
	return failed
}

// nodeWorktreeNeedsInPlace reports whether the checkout can only be removed in
// place: it has submodules, or the holding directory is on another device,
// where a rename cannot take it.
func (client *HubClient) nodeWorktreeNeedsInPlace(ctx context.Context, git relayCommandRunner, workRoot, path string, checkout *os.File) (bool, error) {
	submodules, err := nodeWorktreeHasSubmodules(ctx, git, path)
	if err != nil || submodules {
		return submodules, err
	}
	root, err := os.OpenRoot(fleet.ResolvedPath(workRoot))
	if err != nil {
		return false, err
	}
	defer root.Close()
	holds, holdDir, err := openNodeWorktreeHolds(root, true)
	if err != nil {
		slog.Error("worktree.remove: open owned holding directory failed", "path", workRoot)
		return false, err
	}
	defer holdDir.Close()
	defer holds.Close()
	sameDevice := client.nodeWorktreeSameDevice
	if sameDevice == nil {
		sameDevice = nodeSameDevice
	}
	same, err := sameDevice(checkout, holdDir)
	return !same, err
}

func nodeSameDevice(a, b *os.File) (bool, error) {
	var first, second unix.Stat_t
	if err := unix.Fstat(int(a.Fd()), &first); err != nil {
		return false, err
	}
	if err := unix.Fstat(int(b.Fd()), &second); err != nil {
		return false, err
	}
	return first.Dev == second.Dev, nil
}

func openNodeWorktreeHolds(root *os.Root, create bool) (*os.Root, *os.File, error) {
	if create {
		nodeWorktreeHoldInitMu.Lock()
		defer nodeWorktreeHoldInitMu.Unlock()
	}
	if create {
		if err := root.Mkdir(nodeWorktreeHoldDir, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, nil, err
		}
	}
	parent, err := root.Open(".")
	if err != nil {
		return nil, nil, err
	}
	defer parent.Close()
	dir, err := openNodeWorktreeDirectoryAt(parent, nodeWorktreeHoldDir)
	if err != nil {
		return nil, nil, err
	}
	hold, err := root.OpenRoot(nodeWorktreeHoldDir)
	if err != nil {
		dir.Close()
		return nil, nil, err
	}
	if err := verifyNodeWorktreeHoldDir(hold, dir, create); err != nil {
		hold.Close()
		dir.Close()
		return nil, nil, err
	}
	return hold, dir, nil
}

func verifyNodeWorktreeHoldDir(hold *os.Root, dir *os.File, claim bool) error {
	opened, err := dir.Stat()
	if err != nil {
		return err
	}
	rooted, err := hold.Stat(".")
	if err != nil {
		return err
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &stat); err != nil {
		return err
	}
	if !os.SameFile(opened, rooted) || opened.Mode().Perm() != 0700 || stat.Uid != uint32(os.Geteuid()) {
		return fs.ErrPermission
	}
	owner, err := readNodeWorktreeHoldRecord(dir, nodeWorktreeHoldOwner)
	if claim && errors.Is(err, fs.ErrNotExist) {
		return claimNodeWorktreeHoldDir(hold, dir)
	}
	if err != nil || string(owner) != nodeWorktreeHoldVersion {
		return fmt.Errorf("unowned holding directory: %w", fs.ErrPermission)
	}
	return nil
}

// claimNodeWorktreeHoldDir writes the owner record into a directory that has
// none: one just created, or one left by a node that stopped before the record
// was in place. It may hold nothing but that write's temporary files.
func claimNodeWorktreeHoldDir(hold *os.Root, dir *os.File) error {
	leftovers, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, name := range leftovers {
		suffix, ok := strings.CutPrefix(name, "."+nodeWorktreeHoldOwner+"-")
		var info unix.Stat_t
		if !ok || len(suffix) != 16 || strings.Trim(suffix, "0123456789abcdef") != "" ||
			unix.Fstatat(int(dir.Fd()), name, &info, unix.AT_SYMLINK_NOFOLLOW) != nil ||
			info.Mode&unix.S_IFMT != unix.S_IFREG {
			return fmt.Errorf("unowned holding directory: %w", fs.ErrPermission)
		}
	}
	if err := durable.ReplaceFileAtomicallyInRootSynced(hold, nodeWorktreeHoldOwner, []byte(nodeWorktreeHoldVersion), 0600); err != nil {
		return err
	}
	durable.SyncDirectoryBestEffort(filepath.Dir(hold.Name()))
	// The sweep would otherwise report each leftover on every run.
	for _, name := range leftovers {
		if err := hold.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			slog.Warn("worktree.remove: clear owner leftover failed", "path", filepath.Join(hold.Name(), name))
		}
	}
	return nil
}

func readNodeWorktreeHoldRecord(dir *os.File, name string) ([]byte, error) {
	fd, err := unix.Openat(int(dir.Fd()), name,
		unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	record := os.NewFile(uintptr(fd), name)
	defer record.Close()
	info, err := record.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > 128 {
		return nil, fs.ErrInvalid
	}
	return io.ReadAll(io.LimitReader(record, 129))
}

// nodeWorktreeHoldIdentity is the inode of the held directory at name. The
// entry must be on the holding directory's device. Device numbers can change
// across a reboot, so they are compared live and never recorded.
func nodeWorktreeHoldIdentity(dir *os.File, name string) ([]byte, error) {
	var holding, info unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &holding); err != nil {
		return nil, err
	}
	if err := unix.Fstatat(int(dir.Fd()), name, &info, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, err
	}
	if info.Mode&unix.S_IFMT != unix.S_IFDIR || info.Dev != holding.Dev {
		return nil, fs.ErrInvalid
	}
	return fmt.Appendf(nil, "%d\n", info.Ino), nil
}

func approveNodeWorktreeHold(hold *os.Root, dir *os.File, checking, name string) error {
	identity, err := nodeWorktreeHoldIdentity(dir, checking)
	if err != nil {
		return err
	}
	return durable.ReplaceFileAtomicallyInRootSynced(hold, nodeWorktreeApprovalPrefix+name, identity, 0600)
}

func openNodeWorktreeDirectoryAt(parent *os.File, name string) (*os.File, error) {
	return openNodeDirectoryAt(parent, name, filepath.Join(parent.Name(), name))
}

// label is only the name for diagnostics. The lookup is always relative to
// parent and refuses a symlink in the single component supplied by the caller.
func openNodeDirectoryAt(parent *os.File, name, label string) (*os.File, error) {
	fd, err := unix.Openat(int(parent.Fd()), name,
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), label), nil
}

func nodeWorktreeHasSubmodules(ctx context.Context, git relayCommandRunner, dir string) (bool, error) {
	out, err := git(ctx, "-C", dir, "ls-files", "--stage", "-z")
	if err != nil {
		return false, err
	}
	for record := range bytes.SplitSeq(out, []byte{0}) {
		if bytes.HasPrefix(record, []byte("160000 ")) {
			return true, nil
		}
	}
	out, err = git(ctx, "-C", dir, "rev-parse", "--path-format=absolute", "--git-path", "modules")
	if err != nil {
		return false, err
	}
	modules := strings.TrimSuffix(string(out), "\n")
	entries, err := os.ReadDir(modules)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return len(entries) > 0, err
}

func nodeWorktreeStrictStatus(ctx context.Context, args ...string) ([]byte, error) {
	output, warnings, err := cmdoutput.Run(nodeGitCommand(ctx, args...))
	if err == nil && len(warnings) != 0 {
		err = errors.New("held status emitted diagnostics")
	}
	return output, err
}

func nodeWorktreeCheckHeld(ctx context.Context, git relayCommandRunner, dir *os.File, name, path, admin string, args nodeWorktreeRemoveArgs, first nodeWorktreeCleanliness) (nodeWorktreeCleanliness, nodeWorktreeRemoveResult) {
	var none nodeWorktreeCleanliness
	if err := nodeWorktreeCheckReadable(ctx, dir, name); err != nil {
		slog.Error("worktree.remove: held checkout traversal failed", "path", path)
		return none, nodeWorktreeRemoveResult{Outcome: nodeRemoveStatusCheckFailed}
	}
	status := func(ctx context.Context, argv ...string) ([]byte, error) {
		return git(ctx, append([]string{"--git-dir=" + admin, "--work-tree=" + path}, argv...)...)
	}
	if args.Snapshot != nil || args.Leftovers != nil {
		ctx = context.WithValue(ctx, heldSnapshotAdminKey(path), admin)
	}
	var held nodeWorktreeCleanliness
	var refusal nodeWorktreeRemoveResult
	if args.Leftovers != nil {
		refusal = nodeWorktreeLeftoversLook(ctx, path, args, first)
	} else {
		held, refusal = nodeWorktreeRemovalLook(ctx, status, path, args, true)
	}
	if refusal.Outcome != "" {
		return none, refusal
	}
	refusal = nodeWorktreeRemovalIgnored(ctx, status, path, args.Regenerable)
	if refusal.Outcome == nodeRemoveStatusCheckFailed {
		slog.Error("worktree.remove: read held ignored files failed", "path", path)
	}
	return held, refusal
}

func nodeWorktreeCheckReadable(ctx context.Context, parent *os.File, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, err := openNodeWorktreeDirectoryAt(parent, name)
	if err != nil {
		return err
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	// Reading and searching must be possible even if this process has root's
	// permission override or Git considers the subtree ignored.
	if mode := info.Mode().Perm(); mode&0444 == 0 || mode&0111 == 0 {
		return fs.ErrPermission
	}
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			if err := nodeWorktreeCheckReadable(ctx, dir, entry.Name()); err != nil {
				return err
			}
		}
	}
	return nil
}

func openNodeWorktreeRemovalAdmin(ctx context.Context, git relayCommandRunner, tree *nodeWorktree) (*os.Root, []byte, error) {
	out, err := git(ctx, "-C", tree.Path, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return nil, nil, err
	}
	adminPath := strings.TrimSuffix(string(out), "\n")
	if !filepath.IsAbs(adminPath) || filepath.Dir(adminPath) != filepath.Join(tree.Common, "worktrees") ||
		fleet.ResolvedPath(adminPath) != adminPath {
		return nil, nil, fs.ErrInvalid
	}
	admin, err := os.OpenRoot(adminPath)
	if err != nil {
		return nil, nil, err
	}
	gitdir, err := admin.ReadFile("gitdir")
	if err == nil {
		gitfile := strings.TrimSuffix(string(gitdir), "\n")
		if !filepath.IsAbs(gitfile) {
			gitfile = filepath.Join(adminPath, gitfile)
		}
		if nodeSamePath(gitfile, filepath.Join(tree.Path, ".git")) {
			return admin, gitdir, nil
		}
	}
	admin.Close()
	return nil, nil, fs.ErrInvalid
}

func nodeWorktreeAdminMatches(admin *os.Root, gitdir []byte) bool {
	opened, err := admin.Stat(".")
	if err != nil {
		return false
	}
	live, err := os.Lstat(admin.Name())
	if err != nil || !os.SameFile(opened, live) {
		return false
	}
	current, err := admin.ReadFile("gitdir")
	return err == nil && bytes.Equal(current, gitdir)
}

// Any result but removed leaves the held copy to be recovered.
func nodeWorktreeDropHeldRegistration(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, branch string, detached bool, disposable []string, admin *os.Root, gitdir []byte, private string) nodeWorktreeRemoveResult {
	failed := nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}
	if !nodeWorktreeAdminMatches(admin, gitdir) {
		slog.Error("worktree.remove: held registration changed", "path", tree.Path)
		return failed
	}
	if _, err := admin.Lstat("locked"); !errors.Is(err, fs.ErrNotExist) {
		slog.Error("worktree.remove: held registration is locked or unreadable", "path", tree.Path)
		return failed
	}
	info, err := admin.Lstat("gitdir")
	if err != nil || !info.Mode().IsRegular() {
		slog.Error("worktree.remove: registration path is not a regular file", "path", tree.Path)
		return failed
	}
	if _, err := os.Lstat(private); !errors.Is(err, fs.ErrNotExist) {
		slog.Error("worktree.remove: private registration path is occupied", "path", tree.Path)
		return failed
	}
	redirect := []byte(filepath.Join(private, ".git") + "\n")
	if err := durable.ReplaceFileAtomicallyInRoot(admin, "gitdir", redirect, info.Mode().Perm()); err != nil {
		slog.Error("worktree.remove: redirect registration failed", "path", tree.Path)
		return failed
	}
	result, removeErr := nodeWorktreeDropRegistration(ctx, git, tree, private, branch, detached, disposable)
	if removeErr == nil {
		return result
	}
	if !nodeWorktreeAdminMatches(admin, redirect) {
		slog.Error("worktree.remove: redirected registration changed", "path", tree.Path)
		return failed
	}
	if err := durable.ReplaceFileAtomicallyInRoot(admin, "gitdir", gitdir, info.Mode().Perm()); err != nil {
		slog.Error("worktree.remove: restore registration failed", "path", tree.Path)
	}
	return failed
}

func nodeWorktreeRemoveInPlace(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, branch string, detached bool, disposable []string) nodeWorktreeRemoveResult {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), nodeWorktreeRemoveBudget)
	defer cancel()
	for _, name := range disposable {
		if err := os.Remove(filepath.Join(tree.Path, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			slog.Error("worktree.remove: delete in-place disposable failed", "path", tree.Path)
			return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}
		}
	}
	result, _ := nodeWorktreeDropRegistration(ctx, git, tree, tree.Path, branch, detached, disposable)
	return result
}

func nodeWorktreeDropRegistration(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, target, branch string, detached bool, disposable []string) (nodeWorktreeRemoveResult, error) {
	main := filepath.Dir(tree.Common)
	if _, err := git(ctx, "-C", main, "worktree", "remove", target); err != nil {
		slog.Error("worktree.remove: git worktree remove failed", "path", tree.Path)
		return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}, err
	}
	if !detached {
		// -d preserves Git's own merge guard.
		if _, err := git(ctx, "-C", main, "branch", "-d", branch); err != nil {
			slog.Warn("worktree.remove: branch delete failed", "branch", branch)
		}
	}
	return nodeWorktreeRemoveResult{Outcome: nodeRemoveRemoved, Worktree: tree, Disposable: disposable}, nil
}

func (hold *nodeWorktreeHold) finish(ctx context.Context) {
	nodeWorktreePendingMu.Lock()
	delete(nodeWorktreePending, hold.name)
	nodeWorktreePendingMu.Unlock()
	nodeWorktreeSweepHolds(ctx, hold.workRoot, (*os.Root).RemoveAll)
}

func (client *HubClient) sweepNodeWorktreeHolds(ctx context.Context) {
	if workRoot, err := client.nodeWorkRoot(); err == nil {
		nodeWorktreeSweepHolds(ctx, workRoot, (*os.Root).RemoveAll)
	}
}

func nodeWorktreeSweepHolds(ctx context.Context, workRoot string, remove func(*os.Root, string) error) {
	nodeWorktreeSweepMu.Lock()
	defer nodeWorktreeSweepMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	root, err := os.OpenRoot(workRoot)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Error("worktree.remove: sweep open work root failed", "path", workRoot)
		}
		return
	}
	defer root.Close()
	hold, dir, err := openNodeWorktreeHolds(root, false)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Error("worktree.remove: sweep open owned holding directory failed", "path", workRoot)
		}
		return
	}
	defer dir.Close()
	defer hold.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		slog.Error("worktree.remove: sweep list holding directory failed", "path", dir.Name())
		return
	}
	for _, name := range names {
		if ctx.Err() != nil {
			return
		}
		if name == nodeWorktreeHoldOwner || strings.HasPrefix(name, nodeWorktreeApprovalPrefix) {
			continue
		}
		path := filepath.Join(hold.Name(), name)
		if strings.HasSuffix(name, nodeWorktreeHoldKeep) || strings.HasSuffix(name, nodeWorktreeHoldChecking) {
			slog.Warn("worktree.remove: sweep retained held entry", "path", path)
			continue
		}
		nodeWorktreePendingMu.Lock()
		pending := nodeWorktreePending[name]
		nodeWorktreePendingMu.Unlock()
		if pending {
			continue
		}
		approval := nodeWorktreeApprovalPrefix + name
		record, recordErr := readNodeWorktreeHoldRecord(dir, approval)
		identity, identityErr := nodeWorktreeHoldIdentity(dir, name)
		// Older records read "dev:ino". Only the inode counts.
		if _, inode, older := bytes.Cut(record, []byte(":")); older {
			record = inode
		}
		if recordErr != nil || identityErr != nil || !bytes.Equal(record, identity) {
			slog.Warn("worktree.remove: sweep retained unapproved entry", "path", path)
			continue
		}
		err := remove(hold, name)
		if errors.Is(err, fs.ErrPermission) {
			if err = nodeWorktreeMakeHoldWritable(dir, name); err == nil {
				err = remove(hold, name)
			}
		}
		if err != nil {
			slog.Error("worktree.remove: sweep delete failed", "path", path)
		} else if err := hold.Remove(approval); err != nil && !errors.Is(err, fs.ErrNotExist) {
			slog.Error("worktree.remove: sweep clear approval failed", "path", path)
		}
	}
}

func nodeWorktreeMakeHoldWritable(parent *os.File, name string) error {
	parentFD := int(parent.Fd())
	var info unix.Stat_t
	if err := unix.Fstatat(parentFD, name, &info, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if info.Mode&unix.S_IFMT != unix.S_IFDIR {
		return nil
	}
	mode := uint32(info.Mode) & 07777
	dir, err := openNodeWorktreeDirectoryAt(parent, name)
	if errors.Is(err, fs.ErrPermission) && mode&0700 != 0700 {
		// An unreadable directory cannot be opened for descriptor chmod.
		// Keep the fallback relative to the parent and forbid symlink targets.
		if err := chmodNodeWorktreeUnreadable(parentFD, name, mode|0700); err != nil {
			return err
		}
		mode |= 0700
		dir, err = openNodeWorktreeDirectoryAt(parent, name)
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	if mode&0700 != 0700 {
		if err := unix.Fchmod(int(dir.Fd()), mode|0700); err != nil {
			return err
		}
	}
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			if err := nodeWorktreeMakeHoldWritable(dir, entry.Name()); err != nil {
				return err
			}
		}
	}
	return nil
}
