package panewire

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	nodeWorktreeHoldDir      = ".panewire-removing"
	nodeWorktreeHoldChecking = ".checking"
	nodeWorktreeHoldKeep     = ".keep"
	nodeWorktreeRemoveBudget = 30 * time.Second
)

// A final name is safe to delete after a restart. In this process it is
// pending until the reply so another command's sweep cannot delete it early.
type nodeWorktreeHold struct {
	workRoot string
	name     string
}

var (
	nodeWorktreeSweepMu   sync.Mutex
	nodeWorktreePendingMu sync.Mutex
	nodeWorktreePending   = map[string]bool{}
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

func (client *HubClient) nodeWorktreeRemoveGuarded(ctx context.Context, git relayCommandRunner, workRoot string, tree *nodeWorktree, branch string, args nodeWorktreeRemoveArgs, disposable []string) nodeWorktreeRemoveResult {
	failed := nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}
	workRoot = nodeResolvedPath(workRoot)
	root, err := os.OpenRoot(workRoot)
	if err != nil {
		slog.Error("worktree.remove: open work root failed", "path", workRoot)
		return failed
	}
	defer root.Close()
	if err := root.Mkdir(nodeWorktreeHoldDir, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		slog.Error("worktree.remove: create holding directory failed", "path", workRoot)
		return failed
	}
	holdDir, err := openNodeWorktreeHoldDir(root)
	if err != nil {
		slog.Error("worktree.remove: open holding directory failed", "path", workRoot)
		return failed
	}
	defer holdDir.Close()

	submodules, err := nodeWorktreeHasSubmodules(ctx, git, tree.Path)
	if err != nil {
		slog.Error("worktree.remove: check submodules failed", "path", tree.Path)
		return failed
	}
	if submodules {
		return nodeWorktreeRemoveInPlace(ctx, git, tree, branch, args.Detached, disposable)
	}

	original := filepath.Join(nodeResolvedPath(filepath.Dir(tree.Path)), filepath.Base(tree.Path))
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
	// Leave room for the random component and the longest state suffix.
	suffix := "-" + rand.Text()
	originalName := filepath.Base(rel)
	name := utf8PrefixWithin(originalName, 255-len(suffix)-len(nodeWorktreeHoldChecking)) + suffix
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
	if ctx.Err() != nil {
		slog.Error("worktree.remove: cancelled before rename", "path", tree.Path)
		return failed
	}
	if err := rename(originalFD, originalName, holdFD, checking); err != nil {
		if errors.Is(err, unix.EXDEV) {
			return nodeWorktreeRemoveInPlace(ctx, git, tree, branch, args.Detached, disposable)
		}
		slog.Error("worktree.remove: rename into holding directory failed", "path", tree.Path)
		return failed
	}

	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), nodeWorktreeRemoveBudget)
	defer cancel()
	heldPath := filepath.Join(workRoot, nodeWorktreeHoldDir, checking)
	disposable, refusal := nodeWorktreeCheckHeld(finishCtx, git, heldPath, args)
	if refusal.Outcome == "" {
		nodeWorktreePendingMu.Lock()
		err := rename(holdFD, checking, holdFD, name)
		if err == nil {
			nodeWorktreePending[name] = true
		}
		nodeWorktreePendingMu.Unlock()
		if err == nil {
			result := nodeWorktreeDropRegistration(finishCtx, git, tree, branch, args.Detached, disposable)
			result.hold = &nodeWorktreeHold{workRoot: workRoot, name: name}
			return result
		}
		slog.Error("worktree.remove: finalize held name failed", "path", heldPath)
		refusal = failed
	}

	// An occupied original name belongs to another operation. Preserve both.
	if err := unix.Fstatat(originalFD, originalName, &originalStat, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, fs.ErrNotExist) {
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

func openNodeWorktreeHoldDir(root *os.Root) (*os.File, error) {
	parent, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	// os.Root.OpenFile may resolve an in-root symlink. Use the directory
	// descriptor directly so the holding name itself must be a directory.
	return openNodeWorktreeDirectoryAt(parent, nodeWorktreeHoldDir)
}

func openNodeWorktreeDirectoryAt(parent *os.File, name string) (*os.File, error) {
	fd, err := unix.Openat(int(parent.Fd()), name,
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), filepath.Join(parent.Name(), name)), nil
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

func nodeWorktreeCheckHeld(ctx context.Context, git relayCommandRunner, path string, args nodeWorktreeRemoveArgs) ([]string, nodeWorktreeRemoveResult) {
	clean, disposable, err := nodeWorktreeRemovalCleanliness(ctx, git, path, args.Disposable)
	if err != nil {
		slog.Error("worktree.remove: read held status failed", "path", path)
		return nil, nodeWorktreeRemoveResult{Outcome: nodeRemoveStatusCheckFailed}
	}
	if !clean {
		return nil, nodeWorktreeRemoveResult{Outcome: nodeOutcomeDirty}
	}
	refusal := nodeWorktreeRemovalIgnored(ctx, git, path, args.Regenerable)
	if refusal.Outcome == nodeRemoveStatusCheckFailed {
		slog.Error("worktree.remove: read held ignored files failed", "path", path)
	}
	return disposable, refusal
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
	return nodeWorktreeDropRegistration(ctx, git, tree, branch, detached, disposable)
}

func nodeWorktreeDropRegistration(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, branch string, detached bool, disposable []string) nodeWorktreeRemoveResult {
	main := filepath.Dir(tree.Common)
	if _, err := git(ctx, "-C", main, "worktree", "remove", tree.Path); err != nil {
		slog.Error("worktree.remove: git worktree remove failed", "path", tree.Path)
		return nodeWorktreeRemoveResult{Outcome: nodeOutcomeGitFailed}
	}
	if !detached {
		// -d preserves Git's own merge guard.
		if _, err := git(ctx, "-C", main, "branch", "-d", branch); err != nil {
			slog.Warn("worktree.remove: branch delete failed", "branch", branch)
		}
	}
	return nodeWorktreeRemoveResult{Outcome: nodeRemoveRemoved, Worktree: tree, Disposable: disposable}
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
	dir, err := openNodeWorktreeHoldDir(root)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Error("worktree.remove: sweep open holding directory failed", "path", workRoot)
		}
		return
	}
	defer dir.Close()
	hold, err := root.OpenRoot(nodeWorktreeHoldDir)
	if err != nil {
		slog.Error("worktree.remove: sweep root holding directory failed", "path", dir.Name())
		return
	}
	defer hold.Close()
	opened, openErr := dir.Stat()
	rooted, rootErr := hold.Stat(".")
	if openErr != nil || rootErr != nil || !os.SameFile(opened, rooted) {
		slog.Error("worktree.remove: sweep holding directory changed", "path", dir.Name())
		return
	}
	names, err := dir.Readdirnames(-1)
	if err != nil {
		slog.Error("worktree.remove: sweep list holding directory failed", "path", dir.Name())
		return
	}
	for _, name := range names {
		if ctx.Err() != nil {
			return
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
		if err := remove(hold, name); errors.Is(err, fs.ErrPermission) {
			if err := nodeWorktreeMakeHoldWritable(dir, name); err != nil || remove(hold, name) != nil {
				slog.Error("worktree.remove: sweep retry failed", "path", path)
			}
		} else if err != nil {
			slog.Error("worktree.remove: sweep delete failed", "path", path)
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
		if err := unix.Fchmodat(parentFD, name, mode|0700, unix.AT_SYMLINK_NOFOLLOW); err != nil {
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
