package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"golang.org/x/sys/unix"
)

// worktree.remove `leftovers` (docs/node-commands.md): save a merged checkout's
// uncommitted edits and new files as one binary patch on hk, prove the
// read-back patch rebuilds the worktree's tree, then remove the checkout.
const (
	nodeRemoveLeftoversUnsaved = "leftovers-unsaved"
	nodeLeftoversMaxPatchBytes = 48 << 20
	nodeLeftoversHubWait       = 95 * time.Second
	nodeLeftoversRunTimeout    = 90 * time.Second
	nodeLeftoversSaveTimeout   = 40 * time.Second
)

func (c *HubClient) leftoversRunBudget() time.Duration {
	if c != nil && c.nodeLeftoversRunTimeout > 0 {
		return c.nodeLeftoversRunTimeout
	}
	return nodeLeftoversRunTimeout
}

func (c *HubClient) leftoversSaveBudget() time.Duration {
	if c != nil && c.nodeLeftoversSaveTimeout > 0 {
		return c.nodeLeftoversSaveTimeout
	}
	return nodeLeftoversSaveTimeout
}

type nodeRemoveLeftovers struct {
	Task int64 `json:"task"`
	Pull int64 `json:"pull"`
}

func (l nodeRemoveLeftovers) valid() bool {
	return l.Task > 0 && l.Pull > 0
}

type nodeLeftoversPatch struct {
	SHA256     string `json:"sha256"`
	Attachment string `json:"attachment"`
	Size       int64  `json:"size"`
}

type nodeLeftoversDocument struct {
	Version int                 `json:"v"`
	Task    int64               `json:"task"`
	Pull    int64               `json:"pull"`
	Commit  string              `json:"commit"`
	Branch  string              `json:"branch"`
	Tree    string              `json:"tree"`
	Patch   *nodeLeftoversPatch `json:"patch,omitempty"`
	Changed []string            `json:"changed"`
	Job     string              `json:"job,omitempty"`
}

type nodeLeftoversSaved struct {
	document string
	patch    *nodeLeftoversPatch
	tree     string
	changed  []string // sorted, never nil
}

type leftoversRefusal struct {
	reason string
	paths  []string
}

func (r leftoversRefusal) Error() string { return "leftovers refused: " + r.reason }

var errLeftoversTooLarge = errors.New("leftovers patch exceeds limit")

// log writes a bounded INFO line with no file contents and no file paths (so
// no path with a credential name can ever reach the log).
func (l nodeRemoveLeftovers) log(result nodeWorktreeRemoveResult, code, job string) {
	outcome := result.Outcome
	if code != "" {
		outcome = code
	}
	attrs := []any{"task", l.Task, "pull", l.Pull, "outcome", outcome}
	if job != "" {
		attrs = append(attrs, "job", job)
	}
	switch {
	case result.Reason != "":
		attrs = append(attrs, "reason", result.Reason)
	case result.LeftoversDocument != "":
		attrs = append(attrs, "leftovers_document", result.LeftoversDocument)
		if result.ChangedTotal != nil {
			attrs = append(attrs, "changed_total", *result.ChangedTotal)
		}
		if result.Patch != nil {
			attrs = append(attrs, "patch_sha256", result.Patch.SHA256, "patch_size", result.Patch.Size)
		}
	case outcome != nodeRemoveRemoved:
		attrs = append(attrs, "reason", outcome)
	}
	if result.FilesTotal != nil {
		attrs = append(attrs, "files_total", *result.FilesTotal)
	}
	slog.Info("worktree.remove leftovers", attrs...)
}

func nodeLeftoversUnsaved(reason string, paths ...string) nodeWorktreeRemoveResult {
	return nodeLeftoversUnsavedWithJob(reason, "", paths...)
}

func nodeLeftoversUnsavedWithJob(reason, job string, paths ...string) nodeWorktreeRemoveResult {
	var bounded []string
	if len(paths) > 0 {
		bounded = nodeBoundUnsavedPaths(slices.Clone(paths))
	}
	total := len(bounded)
	result := nodeWorktreeRemoveResult{
		Outcome:    nodeRemoveLeftoversUnsaved,
		Reason:     reason,
		FilesTotal: &total,
		Job:        job,
	}
	if len(bounded) > 0 {
		result.Files = nodeBoundRemovePaths(result, bounded)
	}
	return result
}

func validNodeLeftoversReason(reason string) bool {
	switch reason {
	case "unmerged", "submodule", "filtered", "staged_differs", "credential_name",
		"not_regular", "unreadable", "too_large", "secret_like_content",
		"save_failed", "patch_mismatch", "changed_after_save":
		return true
	}
	return false
}

func validNodeLeftoversReasonNeedsFiles(reason string) bool {
	switch reason {
	case "unmerged", "submodule", "filtered", "staged_differs", "credential_name", "not_regular", "unreadable":
		return true
	}
	return false
}

func validNodeLeftoversSave(result nodeWorktreeRemoveResult) bool {
	if result.Job != "" && !validNodeJobName(result.Job) {
		return false
	}
	if result.Outcome == nodeRemoveLeftoversUnsaved {
		if !validNodeLeftoversReason(result.Reason) ||
			result.LeftoversDocument != "" || result.Patch != nil ||
			result.Snapshot != "" || result.Saved != nil || result.SavedDocument != "" || result.SavedTotal != 0 ||
			result.FilesTotal == nil || *result.FilesTotal < len(result.Files) || *result.FilesTotal < 0 {
			return false
		}
		if validNodeLeftoversReasonNeedsFiles(result.Reason) && len(result.Files) == 0 {
			return false
		}
		if !slices.IsSorted(result.Files) {
			return false
		}
		for i, path := range result.Files {
			if path == "" || i > 0 && path == result.Files[i-1] {
				return false
			}
		}
		return true
	}
	if result.LeftoversDocument == "" {
		return result.Patch == nil && result.Job == ""
	}
	if result.Outcome != nodeRemoveRemoved || result.Reason != "" ||
		result.Snapshot != "" || result.Saved != nil || result.SavedDocument != "" || result.SavedTotal != 0 ||
		result.Disposable != nil || result.Changed == nil || result.ChangedTotal == nil {
		return false
	}
	key := strings.Split(result.LeftoversDocument, "/")
	if len(key) != 4 || key[0] != "worktree-leftovers" || key[2] != "sha256" || !releaseDigestPattern.MatchString(key[3]) {
		return false
	}
	if task, err := strconv.ParseInt(key[1], 10, 64); err != nil || task <= 0 || strconv.FormatInt(task, 10) != key[1] {
		return false
	}
	if result.Patch != nil {
		if !releaseDigestPattern.MatchString(result.Patch.SHA256) ||
			result.Patch.Attachment != result.Patch.SHA256 ||
			result.Patch.Size <= 0 || result.Patch.Size > nodeLeftoversMaxPatchBytes ||
			*result.ChangedTotal == 0 {
			return false
		}
	} else if *result.ChangedTotal != 0 || len(result.Changed) != 0 {
		return false
	}
	previous := ""
	for _, entry := range result.Changed {
		if entry == "" || entry <= previous || nodeCredentialName(filepath.Base(entry)) {
			return false
		}
		previous = entry
	}
	return true
}

// nodeLeftoversJob returns the newest job in the node's own ledger whose
// job.spawned cwd is checkout and that started strictly before before.
// Any read error or absence returns "". It never decides removal.
func nodeLeftoversJob(inboxRoot, checkout string, before time.Time) string {
	if inboxRoot == "" || checkout == "" {
		return ""
	}
	jobsDir := filepath.Join(inboxRoot, "jobs")
	entries, err := os.ReadDir(jobsDir)
	if err != nil {
		return ""
	}
	bestJob := ""
	var bestTime time.Time
	for _, entry := range entries {
		jobID := entry.Name()
		if !entry.IsDir() || !validNodeJobName(jobID) {
			continue
		}
		eventsDir := filepath.Join(jobsDir, jobID, "events")
		eventEntries, err := os.ReadDir(eventsDir)
		if err != nil {
			continue
		}
		for _, eventEntry := range eventEntries {
			name := eventEntry.Name()
			if eventEntry.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, "-job.spawned.json") {
				continue
			}
			body, err := readBoundedFile(filepath.Join(eventsDir, name), hubIndexMaxEventBytes)
			if err != nil {
				continue
			}
			var ev struct {
				CreatedAt string `json:"created_at"`
				CWD       string `json:"cwd"`
				Payload   struct {
					CWD string `json:"cwd"`
				} `json:"payload"`
			}
			if json.Unmarshal(body, &ev) != nil {
				continue
			}
			cwd := firstNonempty(ev.Payload.CWD, ev.CWD)
			if cwd == "" || !nodeSamePath(cwd, checkout) {
				continue
			}
			var started time.Time
			if ev.CreatedAt != "" {
				if parsed, err := time.Parse(time.RFC3339Nano, ev.CreatedAt); err == nil {
					started = parsed
				}
			}
			if started.IsZero() {
				if info, err := eventEntry.Info(); err == nil {
					started = info.ModTime()
				}
			}
			if started.IsZero() || !started.Before(before) {
				continue
			}
			if bestJob == "" || started.After(bestTime) || (started.Equal(bestTime) && jobID > bestJob) {
				bestJob = jobID
				bestTime = started
			}
		}
	}
	return bestJob
}

func readBoundedFile(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("file exceeds limit")
	}
	return data, nil
}

// nodeLeftoversBoundedWriter caps stdout at limit bytes so an oversized patch
// terminates git diff before consuming memory.
type nodeLeftoversBoundedWriter struct {
	buf      bytes.Buffer
	limit    int64
	overflow bool
}

func (w *nodeLeftoversBoundedWriter) Write(p []byte) (int, error) {
	if int64(w.buf.Len())+int64(len(p)) > w.limit {
		w.overflow = true
		return 0, errLeftoversTooLarge
	}
	return w.buf.Write(p)
}

func nodeLeftoversGitOptions(ctx context.Context, top string) []string {
	options := []string{"--no-optional-locks", "-C", top, "--literal-pathspecs", "-c", "core.fsmonitor=false"}
	if admin, ok := ctx.Value(heldSnapshotAdminKey(top)).(string); ok {
		options = append(options, "--git-dir="+admin, "--work-tree="+top)
	}
	return options
}

func nodeLeftoversGitStdin(ctx context.Context, top string, env []string, stdin io.Reader, args ...string) (string, error) {
	cmd := nodeGitCommand(ctx, append(nodeLeftoversGitOptions(ctx, top), args...)...)
	cmd.Env = append(cmd.Env, "GIT_TERMINAL_PROMPT=0")
	cmd.Env = append(cmd.Env, env...)
	if stdin != nil {
		cmd.Stdin = stdin
	}
	out, err := cmd.Output()
	return string(out), err
}

func nodeLeftoversDiffPatch(ctx context.Context, top, head, tree string) ([]byte, error) {
	diffCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	args := append(nodeLeftoversGitOptions(diffCtx, top),
		"-c", "diff.noprefix=false",
		"-c", "diff.mnemonicPrefix=false",
		"-c", "diff.ignoreSubmodules=none",
		"--no-replace-objects",
		"diff", "--binary", "--full-index", "--no-renames", "--no-ext-diff", "--no-textconv",
		head, tree,
	)
	cmd := nodeGitCommand(diffCtx, args...)
	cmd.Env = append(cmd.Env, "GIT_TERMINAL_PROMPT=0")
	writer := &nodeLeftoversBoundedWriter{limit: nodeLeftoversMaxPatchBytes}
	cmd.Stdout = writer
	err := cmd.Run()
	if writer.overflow {
		return nil, errLeftoversTooLarge
	}
	if err != nil {
		return nil, err
	}
	return writer.buf.Bytes(), nil
}

// nodeLeftoversApplyPatch applies patch bytes to a fresh temporary index at
// head and returns the resulting tree object id. Never touches the real index.
func nodeLeftoversApplyPatch(ctx context.Context, top, scratch, head string, patch []byte) (string, error) {
	indexPath, cleanup, err := nodeLeftoversTempIndex(scratch)
	if err != nil {
		return "", err
	}
	defer cleanup()
	env := []string{"GIT_INDEX_FILE=" + indexPath}
	if _, err := nodeLeftoversGitStdin(ctx, top, env, nil, "read-tree", head); err != nil {
		return "", err
	}
	if _, err := nodeLeftoversGitStdin(ctx, top, env, bytes.NewReader(patch),
		"-c", "core.autocrlf=false",
		"apply", "--cached", "--binary", "--whitespace=nowarn", "-"); err != nil {
		return "", err
	}
	tree, err := nodeLeftoversGitStdin(ctx, top, env, nil, "write-tree")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(tree), nil
}

func nodeLeftoversTempIndex(scratch string) (string, func(), error) {
	f, err := os.CreateTemp(scratch, ".leftovers-index-*")
	if err != nil {
		return "", nil, err
	}
	name := f.Name()
	if err := f.Close(); err != nil {
		os.Remove(name)
		return "", nil, err
	}
	// git creates the index itself; an empty file is not a valid index.
	if err := os.Remove(name); err != nil {
		return "", nil, err
	}
	return name, func() { _ = os.Remove(name) }, nil
}

func nodeLeftoversReadSymlink(parent *os.File, base string) ([]byte, error) {
	size := 256
	for {
		buf := make([]byte, size)
		n, err := unix.Readlinkat(int(parent.Fd()), base, buf)
		if err != nil {
			return nil, err
		}
		if n < len(buf) {
			return buf[:n], nil
		}
		if size >= 1<<20 {
			return nil, errors.New("symlink target too long")
		}
		size *= 2
	}
}

type nodeLeftoversEntry struct {
	path    string
	mode    string
	symlink bool
	target  []byte
}

// nodeLeftoversCheckNewPath validates a new (untracked or intent-to-add) path
// descending from the pinned checkout descriptor without following symlinks in
// any parent directory. Returns ok=false only for a missing intent-to-add path.
func nodeLeftoversCheckNewPath(root *os.File, name string, isITA bool) (entry nodeLeftoversEntry, ok bool, reason string) {
	if strings.HasSuffix(name, "/") || !filepath.IsLocal(name) || filepath.Clean(name) != name {
		return entry, false, "not_regular"
	}
	parent, err := openNodeWorktreeDirectoryAt(root, ".")
	if err != nil {
		return entry, false, "unreadable"
	}
	parent, err = nodeDescendCheckout(parent, filepath.Dir(name))
	if err != nil {
		if isITA && errors.Is(err, os.ErrNotExist) {
			return entry, false, ""
		}
		return entry, false, "unreadable"
	}
	defer parent.Close()
	base := filepath.Base(name)
	var stat unix.Stat_t
	if err := unix.Fstatat(int(parent.Fd()), base, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if isITA && errors.Is(err, unix.ENOENT) {
			return entry, false, ""
		}
		return entry, false, "unreadable"
	}
	switch stat.Mode & unix.S_IFMT {
	case unix.S_IFLNK:
		target, err := nodeLeftoversReadSymlink(parent, base)
		if err != nil {
			return entry, false, "unreadable"
		}
		return nodeLeftoversEntry{path: name, mode: "120000", symlink: true, target: target}, true, ""
	case unix.S_IFREG:
		fd, err := unix.Openat(int(parent.Fd()), base, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if err != nil {
			return entry, false, "unreadable"
		}
		f := os.NewFile(uintptr(fd), name)
		info, err := f.Stat()
		f.Close()
		if err != nil || !info.Mode().IsRegular() {
			return entry, false, "not_regular"
		}
		if info.Mode().Perm()&0444 == 0 {
			return entry, false, "unreadable"
		}
		mode := "100644"
		if info.Mode().Perm()&0100 != 0 {
			mode = "100755"
		}
		return nodeLeftoversEntry{path: name, mode: mode}, true, ""
	default:
		return entry, false, "not_regular"
	}
}

// nodeLeftoversCheckReadableTracked verifies that an existing changed tracked
// file or symlink can be read without following symlinks in parent components.
// A deleted tracked path returns "".
func nodeLeftoversCheckReadableTracked(root *os.File, name string) string {
	if !filepath.IsLocal(name) || filepath.Clean(name) != name {
		return ""
	}
	parent, err := openNodeWorktreeDirectoryAt(root, ".")
	if err != nil {
		return "unreadable"
	}
	parent, err = nodeDescendCheckout(parent, filepath.Dir(name))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ""
		}
		return "unreadable"
	}
	defer parent.Close()
	base := filepath.Base(name)
	var stat unix.Stat_t
	if err := unix.Fstatat(int(parent.Fd()), base, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return ""
		}
		return "unreadable"
	}
	switch stat.Mode & unix.S_IFMT {
	case unix.S_IFLNK:
		if _, err := nodeLeftoversReadSymlink(parent, base); err != nil {
			return "unreadable"
		}
	case unix.S_IFREG:
		fd, err := unix.Openat(int(parent.Fd()), base, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if err != nil {
			return "unreadable"
		}
		f := os.NewFile(uintptr(fd), name)
		info, err := f.Stat()
		f.Close()
		if err != nil || info.Mode().Perm()&0444 == 0 {
			return "unreadable"
		}
	}
	return ""
}

func nodeLeftoversCheckFilter(ctx context.Context, top string, paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	var stdin strings.Builder
	for _, p := range paths {
		stdin.WriteString(p)
		stdin.WriteByte(0)
	}
	out, err := handoverSnapshotGit(ctx, top, nil, stdin.String(), "check-attr", "-z", "--stdin", "filter")
	if err != nil {
		return nil, err
	}
	parts := strings.Split(out, "\x00")
	var filtered []string
	for i := 0; i+2 < len(parts); i += 3 {
		path, attr, value := parts[i], parts[i+1], parts[i+2]
		if path != "" && attr == "filter" && value != "unspecified" && value != "unset" {
			filtered = append(filtered, path)
		}
	}
	return filtered, nil
}

func nodeLeftoversCheckUnmerged(ctx context.Context, top string) ([]string, error) {
	out, err := handoverSnapshotGit(ctx, top, nil, "", "ls-files", "--stage", "-z")
	if err != nil {
		return nil, err
	}
	var unmerged []string
	for _, item := range handoverNULs(out) {
		meta, path, found := strings.Cut(item, "\t")
		fields := strings.Fields(meta)
		if found && len(fields) == 3 && fields[2] != "0" {
			unmerged = append(unmerged, path)
		}
	}
	return unmerged, nil
}

func nodeLeftoversCheckSubmodules(ctx context.Context, top string, changes []nodeWorktreeChange) ([]string, error) {
	var paths []string
	for _, change := range changes {
		if change.alwaysDirty {
			if change.untracked && strings.HasSuffix(change.path, "/") {
				paths = append(paths, strings.TrimSuffix(change.path, "/"))
			}
		}
	}
	// Check porcelain=v2 status for changed tracked submodules (field 2 starts with 'S').
	raw, err := handoverSnapshotGit(ctx, top, nil, "", "status", "--porcelain=v2", "-z", "--untracked-files=all", "--ignore-submodules=none")
	if err != nil {
		return nil, err
	}
	records := strings.Split(raw, "\x00")
	for i := 0; i < len(records); i++ {
		record := records[i]
		if record == "" {
			continue
		}
		if name, found := strings.CutPrefix(record, "? "); found {
			if strings.HasSuffix(name, "/") {
				paths = append(paths, strings.TrimSuffix(name, "/"))
			}
			continue
		}
		count := map[byte]int{'1': 9, '2': 10, 'u': 11}[record[0]]
		if count == 0 {
			continue
		}
		fields := strings.SplitN(record, " ", count)
		if len(fields) != count {
			continue
		}
		if record[0] != 'u' && strings.HasPrefix(fields[2], "S") {
			paths = append(paths, fields[count-1])
		}
		if record[0] == '2' {
			if i++; i < len(records) && records[i] != "" && strings.HasPrefix(fields[2], "S") {
				paths = append(paths, records[i])
			}
		}
	}
	// Staged gitlinks (mode 160000).
	cachedRaw, err := handoverSnapshotGit(ctx, top, nil, "", "diff", "--cached", "--raw", "-z", "--no-renames")
	if err != nil {
		return nil, err
	}
	items := handoverNULs(cachedRaw)
	for i := 0; i+1 < len(items); i += 2 {
		fields := strings.Fields(items[i])
		if len(fields) >= 2 && (strings.TrimPrefix(fields[0], ":") == "160000" || fields[1] == "160000") {
			paths = append(paths, items[i+1])
		}
	}
	// Submodule status and nested dirtiness.
	status, err := handoverSnapshotGit(ctx, top, nil, "", "submodule", "status", "--recursive")
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(status, "\n") {
		if strings.HasPrefix(line, "+") || strings.HasPrefix(line, "U") {
			fields := strings.Fields(line[1:])
			if len(fields) >= 2 {
				paths = append(paths, fields[1])
			}
		}
	}
	dirs, err := handoverSnapshotGit(ctx, top, nil, "", "submodule", "foreach", "--quiet", "--recursive", `printf '%s\0' "$PWD"`)
	if err != nil {
		return nil, err
	}
	topResolved := fleet.ResolvedPath(top)
	for _, dir := range handoverNULs(dirs) {
		state, err := handoverSnapshotGit(ctx, dir, nil, "", "status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none")
		if err != nil {
			return nil, err
		}
		flags, err := handoverSnapshotGit(ctx, dir, nil, "", "ls-files", "-v", "-z")
		if err != nil {
			return nil, err
		}
		dirty := state != ""
		for _, item := range handoverNULs(flags) {
			if len(item) > 0 && (item[0] >= 'a' && item[0] <= 'z' || item[0] == 'S') {
				dirty = true
				break
			}
		}
		if dirty {
			rel, err := filepath.Rel(topResolved, fleet.ResolvedPath(dir))
			if err == nil && filepath.IsLocal(rel) && rel != "." {
				paths = append(paths, filepath.ToSlash(rel))
			} else {
				paths = append(paths, dir)
			}
		}
	}
	if len(paths) > 0 {
		slices.Sort(paths)
		return slices.Compact(paths), nil
	}
	return nil, nil
}

func nodeLeftoversStagedDiffers(ctx context.Context, top, head, worktreeTree string) ([]string, error) {
	headOut, err := handoverSnapshotGit(ctx, top, nil, "", "diff", "--cached", "--name-only", "-z", "--no-renames", "--ita-invisible-in-index", head)
	if err != nil {
		return nil, err
	}
	workOut, err := handoverSnapshotGit(ctx, top, nil, "", "diff", "--cached", "--name-only", "-z", "--no-renames", "--ita-invisible-in-index", worktreeTree)
	if err != nil {
		return nil, err
	}
	inHead := map[string]bool{}
	for _, p := range handoverNULs(headOut) {
		inHead[p] = true
	}
	var both []string
	for _, p := range handoverNULs(workOut) {
		if inHead[p] {
			both = append(both, p)
		}
	}
	return both, nil
}

func nodeLeftoversDiffTreePaths(ctx context.Context, top, treeA, treeB string) ([]string, error) {
	out, err := handoverSnapshotGit(ctx, top, nil, "", "diff-tree", "--name-only", "-r", "-z", treeA, treeB)
	if err != nil {
		return nil, err
	}
	return handoverNULs(out), nil
}

func nodeLeftoversAddNewEntries(ctx context.Context, top, scratch string, root *os.File, baseTree string, entries []nodeLeftoversEntry) (string, error) {
	if len(entries) == 0 {
		return baseTree, nil
	}
	indexPath, cleanup, err := nodeLeftoversTempIndex(scratch)
	if err != nil {
		return "", err
	}
	defer cleanup()
	env := []string{"GIT_INDEX_FILE=" + indexPath}
	if _, err := nodeLeftoversGitStdin(ctx, top, env, nil, "read-tree", baseTree); err != nil {
		return "", err
	}
	var indexInfo strings.Builder
	for _, entry := range entries {
		var oid string
		if entry.symlink {
			out, err := nodeLeftoversGitStdin(ctx, top, nil, bytes.NewReader(entry.target), "hash-object", "-w", "--stdin")
			if err != nil {
				return "", err
			}
			oid = strings.TrimSpace(out)
		} else {
			parent, err := openNodeWorktreeDirectoryAt(root, ".")
			if err != nil {
				return "", leftoversRefusal{reason: "unreadable", paths: []string{entry.path}}
			}
			parent, err = nodeDescendCheckout(parent, filepath.Dir(entry.path))
			if err != nil {
				return "", leftoversRefusal{reason: "unreadable", paths: []string{entry.path}}
			}
			fd, err := unix.Openat(int(parent.Fd()), filepath.Base(entry.path), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
			parent.Close()
			if err != nil {
				return "", leftoversRefusal{reason: "unreadable", paths: []string{entry.path}}
			}
			f := os.NewFile(uintptr(fd), entry.path)
			out, err := nodeLeftoversGitStdin(ctx, top, nil, f, "hash-object", "-w", "--stdin")
			f.Close()
			if err != nil {
				return "", err
			}
			oid = strings.TrimSpace(out)
		}
		if !nodeShaPattern.MatchString(oid) {
			return "", fmt.Errorf("invalid blob object id")
		}
		fmt.Fprintf(&indexInfo, "%s %s\t%s\x00", entry.mode, oid, entry.path)
	}
	if _, err := nodeLeftoversGitStdin(ctx, top, env, strings.NewReader(indexInfo.String()), "update-index", "-z", "--index-info"); err != nil {
		return "", err
	}
	tree, err := nodeLeftoversGitStdin(ctx, top, env, nil, "write-tree")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(tree), nil
}

// nodeLeftoversBuildTree validates rule 4 before building the worktree tree
// (with new files included) using temporary indexes only. When hashObjects is
// true, new files are hashed and written to the object store for patch/tree
// comparison; otherwise rule 4 refusals stop before any upload.
func nodeLeftoversBuildTree(ctx context.Context, root *os.File, top, scratch, head string, checkRule4 bool) (tree string, changed []string, err error) {
	head = strings.ToLower(head)
	// 1. unmerged paths (with exact filenames).
	unmerged, err := nodeLeftoversCheckUnmerged(ctx, top)
	if err != nil {
		return "", nil, err
	}
	if len(unmerged) > 0 {
		return "", nil, leftoversRefusal{reason: "unmerged", paths: unmerged}
	}
	// 2. status records (for submodules, nested repos, and changed paths).
	statusGit := func(ctx context.Context, args ...string) ([]byte, error) {
		out, err := handoverSnapshotGit(ctx, top, nil, "", args[2:]...)
		return []byte(out), err
	}
	changes, err := nodeWorktreeChanges(ctx, statusGit, top)
	if err != nil {
		return "", nil, err
	}
	submodules, err := nodeLeftoversCheckSubmodules(ctx, top, changes)
	if err != nil {
		return "", nil, err
	}
	if len(submodules) > 0 {
		return "", nil, leftoversRefusal{reason: "submodule", paths: submodules}
	}
	othersOut, err := handoverSnapshotGit(ctx, top, nil, "", "ls-files", "-z", "--others", "--exclude-standard")
	if err != nil {
		return "", nil, err
	}
	otherSet := map[string]bool{}
	for _, p := range handoverNULs(othersOut) {
		otherSet[p] = true
	}
	local, err := handoverSnapshotLocalOnly(ctx, top)
	if err != nil {
		return "", nil, err
	}
	localSet := map[string]bool{}
	for _, p := range local {
		localSet[p] = true
	}
	// Collect initial changed + new paths.
	allPaths := make([]string, 0, len(changes)+len(local))
	for _, c := range changes {
		allPaths = append(allPaths, c.path)
	}
	allPaths = append(allPaths, local...)
	slices.Sort(allPaths)
	allPaths = slices.Compact(allPaths)

	// 3. credential_name (before reading any content or calling hk).
	if checkRule4 {
		var creds []string
		for _, p := range allPaths {
			if nodeCredentialName(filepath.Base(p)) {
				creds = append(creds, p)
			}
		}
		if len(creds) > 0 {
			return "", nil, leftoversRefusal{reason: "credential_name", paths: creds}
		}
	}

	// 4. filter attribute on known changed/new paths BEFORE building the tree
	// so no clean filter is invoked.
	if checkRule4 {
		filtered, err := nodeLeftoversCheckFilter(ctx, top, allPaths)
		if err != nil {
			return "", nil, err
		}
		if len(filtered) > 0 {
			return "", nil, leftoversRefusal{reason: "filtered", paths: filtered}
		}
	}

	// 5. Validate new paths (not_regular / unreadable) and tracked paths (unreadable).
	var newEntries []nodeLeftoversEntry
	var notRegular []string
	var unreadable []string
	// git ls-files and git status silently skip FIFOs, sockets, and devices.
	specials, err := nodeLeftoversFindNonRegular(ctx, root, top)
	if err != nil {
		return "", nil, err
	}
	notRegular = append(notRegular, specials...)
	for _, name := range local {
		entry, ok, reason := nodeLeftoversCheckNewPath(root, name, !otherSet[name])
		switch reason {
		case "not_regular":
			notRegular = append(notRegular, name)
		case "unreadable":
			unreadable = append(unreadable, name)
		case "":
			if ok {
				newEntries = append(newEntries, entry)
			}
		}
	}
	for _, p := range allPaths {
		if localSet[p] {
			continue
		}
		if nodeLeftoversCheckReadableTracked(root, p) == "unreadable" {
			unreadable = append(unreadable, p)
		}
	}
	if len(notRegular) > 0 {
		return "", nil, leftoversRefusal{reason: "not_regular", paths: notRegular}
	}
	if len(unreadable) > 0 {
		return "", nil, leftoversRefusal{reason: "unreadable", paths: unreadable}
	}

	// 6. Build tracked tree via the hand-over snapshot builder (temporary index only).
	baseTree, err := handoverSnapshotTree(ctx, top, scratch, head)
	if err != nil {
		var refusal handoverRefusal
		if errors.As(err, &refusal) {
			switch refusal.reason {
			case handoverRefusedUnmerged:
				return "", nil, leftoversRefusal{reason: "unmerged", paths: unmerged}
			case handoverRefusedSubmodule, handoverRefusedGitlink:
				return "", nil, leftoversRefusal{reason: "submodule", paths: submodules}
			case handoverRefusedChanged:
				return "", nil, leftoversRefusal{reason: "changed_after_save"}
			}
		}
		return "", nil, err
	}

	// 7. Add new files (regular and symlink) on top of baseTree in a fresh temp index.
	tree, err = nodeLeftoversAddNewEntries(ctx, top, scratch, root, baseTree, newEntries)
	if err != nil {
		return "", nil, err
	}

	// 8. Merge any hidden tracked differences (e.g. assume-unchanged) into changed.
	diffPaths, err := nodeLeftoversDiffTreePaths(ctx, top, head, tree)
	if err != nil {
		return "", nil, err
	}
	seen := map[string]bool{}
	for _, p := range allPaths {
		seen[p] = true
	}
	var extra []string
	for _, p := range diffPaths {
		if !seen[p] {
			extra = append(extra, p)
		}
	}
	if len(extra) > 0 {
		if checkRule4 {
			var creds []string
			for _, p := range extra {
				if nodeCredentialName(filepath.Base(p)) {
					creds = append(creds, p)
				}
			}
			if len(creds) > 0 {
				return "", nil, leftoversRefusal{reason: "credential_name", paths: creds}
			}
			filtered, err := nodeLeftoversCheckFilter(ctx, top, extra)
			if err != nil {
				return "", nil, err
			}
			if len(filtered) > 0 {
				return "", nil, leftoversRefusal{reason: "filtered", paths: filtered}
			}
		}
		var extraUnreadable []string
		for _, p := range extra {
			if nodeLeftoversCheckReadableTracked(root, p) == "unreadable" {
				extraUnreadable = append(extraUnreadable, p)
			}
		}
		if len(extraUnreadable) > 0 {
			return "", nil, leftoversRefusal{reason: "unreadable", paths: extraUnreadable}
		}
		allPaths = append(allPaths, extra...)
		slices.Sort(allPaths)
		allPaths = slices.Compact(allPaths)
	}

	// 9. staged_differs: staged content differs from both HEAD and worktree.
	if checkRule4 {
		staged, err := nodeLeftoversStagedDiffers(ctx, top, head, tree)
		if err != nil {
			return "", nil, err
		}
		if len(staged) > 0 {
			return "", nil, leftoversRefusal{reason: "staged_differs", paths: staged}
		}
	}

	if allPaths == nil {
		allPaths = []string{}
	}
	return tree, allPaths, nil
}

func nodeLeftoversHeadTree(ctx context.Context, top, head string) (string, error) {
	out, err := handoverSnapshotGit(ctx, top, nil, "", "rev-parse", "--verify", head+"^{tree}")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// nodeLeftoversFindNonRegular walks the pinned checkout without following
// symlinks and returns non-ignored paths that are neither regular files,
// symlinks, nor directories (e.g. FIFOs, sockets, devices), which git status
// and git ls-files omit.
func nodeLeftoversFindNonRegular(ctx context.Context, root *os.File, top string) ([]string, error) {
	ignoredSet := func(paths []string) (map[string]bool, error) {
		ignored := map[string]bool{}
		if len(paths) == 0 {
			return ignored, nil
		}
		var stdin strings.Builder
		for _, p := range paths {
			stdin.WriteString(p)
			stdin.WriteByte(0)
		}
		opts := []string{"--no-optional-locks", "-C", top, "-c", "core.fsmonitor=false"}
		if admin, ok := ctx.Value(heldSnapshotAdminKey(top)).(string); ok {
			opts = append(opts, "--git-dir="+admin, "--work-tree="+top)
		}
		cmd := nodeGitCommand(ctx, append(opts, "check-ignore", "-z", "--stdin")...)
		cmd.Env = append(cmd.Env, "GIT_TERMINAL_PROMPT=0")
		cmd.Stdin = strings.NewReader(stdin.String())
		out, err := cmd.Output()
		if err != nil {
			// Exit code 1 means none of the paths are ignored.
			var exitErr interface{ ExitCode() int }
			if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
				return ignored, nil
			}
			return nil, err
		}
		for _, p := range handoverNULs(string(out)) {
			ignored[p] = true
		}
		return ignored, nil
	}
	var specials []string
	var walk func(parent *os.File, relDir string) error
	walk = func(parent *os.File, relDir string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		entries, err := parent.ReadDir(-1)
		if err != nil {
			return nil
		}
		var subdirs []string
		var candidates []string
		for _, entry := range entries {
			name := entry.Name()
			if name == ".git" {
				continue
			}
			rel := name
			if relDir != "" {
				rel = relDir + "/" + name
			}
			var stat unix.Stat_t
			if err := unix.Fstatat(int(parent.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				continue
			}
			switch stat.Mode & unix.S_IFMT {
			case unix.S_IFDIR:
				subdirs = append(subdirs, name)
			case unix.S_IFREG, unix.S_IFLNK:
			default:
				candidates = append(candidates, rel)
			}
		}
		if len(candidates) > 0 {
			ignored, err := ignoredSet(candidates)
			if err != nil {
				return err
			}
			for _, rel := range candidates {
				if !ignored[rel] {
					specials = append(specials, rel)
				}
			}
		}
		if len(subdirs) > 0 {
			dirKeys := make([]string, len(subdirs))
			for i, name := range subdirs {
				if relDir == "" {
					dirKeys[i] = name + "/"
				} else {
					dirKeys[i] = relDir + "/" + name + "/"
				}
			}
			ignored, err := ignoredSet(dirKeys)
			if err != nil {
				return err
			}
			for i, name := range subdirs {
				if ignored[dirKeys[i]] {
					continue
				}
				child, err := openNodeWorktreeDirectoryAt(parent, name)
				if err != nil {
					continue
				}
				// Skip nested repositories/submodules (handled by submodule check).
				var gitStat unix.Stat_t
				isRepo := unix.Fstatat(int(child.Fd()), ".git", &gitStat, unix.AT_SYMLINK_NOFOLLOW) == nil
				if !isRepo {
					err = walk(child, strings.TrimSuffix(dirKeys[i], "/"))
				}
				child.Close()
				if err != nil {
					return err
				}
			}
		}
		return nil
	}
	topDir, err := openNodeWorktreeDirectoryAt(root, ".")
	if err != nil {
		return nil, err
	}
	defer topDir.Close()
	if err := walk(topDir, ""); err != nil {
		return nil, err
	}
	return specials, nil
}

func (c *HubClient) nodeSaveLeftovers(ctx context.Context, root *os.File, top, branch, head, job string, leftovers nodeRemoveLeftovers) (nodeLeftoversSaved, nodeWorktreeRemoveResult) {
	head = strings.ToLower(head)
	scratch, err := os.MkdirTemp("", "panewire-leftovers-*")
	if err != nil {
		return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("save_failed", job)
	}
	defer os.RemoveAll(scratch)

	tree, changed, err := nodeLeftoversBuildTree(ctx, root, top, scratch, head, true)
	if err != nil {
		var refusal leftoversRefusal
		if errors.As(err, &refusal) {
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob(refusal.reason, job, refusal.paths...)
		}
		return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("save_failed", job)
	}

	patch, err := nodeLeftoversDiffPatch(ctx, top, head, tree)
	if err != nil {
		if errors.Is(err, errLeftoversTooLarge) {
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("too_large", job, changed...)
		}
		return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("save_failed", job, changed...)
	}

	if !nodeSnapshotCheckoutMatches(root, top) {
		return nodeLeftoversSaved{}, nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}
	}

	env, err := c.nodeHandoffkeepEnv()
	if err != nil {
		return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob(nodeHKSaveErrorReason(err), job, changed...)
	}
	evidence, err := fleet.NewTaskEvidence(env.URL, env.Token, env.CFID, env.CFSecret)
	if err != nil {
		return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob(nodeHKSaveErrorReason(err), job, changed...)
	}

	saveCtx, cancel := context.WithTimeout(ctx, c.leftoversSaveBudget())
	defer cancel()

	var patchMeta *nodeLeftoversPatch
	if len(patch) > 0 {
		patchSHA := releaseArtifactBodyDigest(patch)
		patchSize := int64(len(patch))
		if err := evidence.PutTaskAttachment(saveCtx, leftovers.Task, "leftovers.patch", "text/plain", patch, patchSHA); err != nil {
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob(nodeHKSaveErrorReason(err), job, changed...)
		}
		readBack, err := evidence.FetchAttachment(saveCtx, patchSHA, patchSize)
		if err != nil {
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("save_failed", job, changed...)
		}
		appliedTree, err := nodeLeftoversApplyPatch(saveCtx, top, scratch, head, readBack)
		if err != nil {
			if saveCtx.Err() != nil {
				return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("save_failed", job, changed...)
			}
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("patch_mismatch", job, changed...)
		}
		if appliedTree != tree {
			diffPaths, _ := nodeLeftoversDiffTreePaths(saveCtx, top, appliedTree, tree)
			if len(diffPaths) == 0 {
				diffPaths = changed
			}
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("patch_mismatch", job, diffPaths...)
		}
		patchMeta = &nodeLeftoversPatch{SHA256: patchSHA, Attachment: patchSHA, Size: patchSize}
	} else {
		headTree, err := nodeLeftoversHeadTree(saveCtx, top, head)
		if err != nil {
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("save_failed", job, changed...)
		}
		if tree != headTree {
			diffPaths, _ := nodeLeftoversDiffTreePaths(saveCtx, top, headTree, tree)
			if len(diffPaths) == 0 {
				diffPaths = changed
			}
			return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("patch_mismatch", job, diffPaths...)
		}
		changed = []string{}
	}

	doc := nodeLeftoversDocument{
		Version: 1,
		Task:    leftovers.Task,
		Pull:    leftovers.Pull,
		Commit:  head,
		Branch:  branch,
		Tree:    tree,
		Patch:   patchMeta,
		Changed: changed,
		Job:     job,
	}
	body, err := json.Marshal(doc)
	if err != nil {
		return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob("save_failed", job, changed...)
	}
	key := fmt.Sprintf("worktree-leftovers/%d/sha256/%s", leftovers.Task, digest(string(body)))
	if err := evidence.StoreTaskEvidence(saveCtx, key, job, leftovers.Task, string(body)); err != nil || saveCtx.Err() != nil {
		return nodeLeftoversSaved{}, nodeLeftoversUnsavedWithJob(nodeHKSaveErrorReason(err), job, changed...)
	}
	return nodeLeftoversSaved{document: key, patch: patchMeta, tree: tree, changed: changed}, nodeWorktreeRemoveResult{}
}

func nodeWorktreeLeftoversLook(ctx context.Context, dir string, args nodeWorktreeRemoveArgs, first nodeWorktreeCleanliness) (nodeWorktreeCleanliness, nodeWorktreeRemoveResult) {
	var found nodeWorktreeCleanliness
	if first.checkout == nil || !nodeSnapshotCheckoutMatches(first.checkout, dir) {
		return found, nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}
	}
	scratch, err := os.MkdirTemp("", "panewire-leftovers-held-*")
	if err != nil {
		return found, nodeLeftoversUnsavedWithJob("save_failed", first.leftoversJob)
	}
	defer os.RemoveAll(scratch)
	tree, changed, err := nodeLeftoversBuildTree(ctx, first.checkout, dir, scratch, args.ExpectHead, false)
	if err != nil {
		if ctx.Err() != nil {
			return found, nodeLeftoversUnsavedWithJob("save_failed", first.leftoversJob, first.changed...)
		}
		var refusal leftoversRefusal
		if errors.As(err, &refusal) {
			return found, nodeLeftoversUnsavedWithJob("changed_after_save", first.leftoversJob, refusal.paths...)
		}
		return found, nodeLeftoversUnsavedWithJob("changed_after_save", first.leftoversJob, first.changed...)
	}
	found.leftoversTree = tree
	found.changed = changed
	found.clean = true
	return found, nodeWorktreeRemoveResult{}
}

func nodeCheckLeftoversSaved(ctx context.Context, dir string, current, first nodeWorktreeCleanliness) nodeWorktreeRemoveResult {
	if ctx.Err() != nil {
		return nodeLeftoversUnsavedWithJob("save_failed", first.leftoversJob, first.changed...)
	}
	if !nodeSnapshotCheckoutMatches(first.checkout, dir) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}
	}
	if current.leftoversTree != first.leftoversTree {
		diffPaths, _ := nodeLeftoversDiffTreePaths(ctx, dir, first.leftoversTree, current.leftoversTree)
		if len(diffPaths) == 0 {
			diffPaths = current.changed
		}
		return nodeLeftoversUnsavedWithJob("changed_after_save", first.leftoversJob, diffPaths...)
	}
	return nodeWorktreeRemoveResult{}
}
