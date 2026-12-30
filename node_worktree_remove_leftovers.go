package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/cmdoutput"
	"github.com/mgh3326/panewire/internal/fleet"
	"golang.org/x/sys/unix"
)

// worktree.remove `leftovers` (docs/node-commands.md): save a merged checkout's
// uncommitted edits and new files as one binary patch on hk, prove the
// read-back patch rebuilds the worktree's tree, then remove the checkout.
const (
	nodeRemoveLeftoversUnsaved = "leftovers-unsaved"
	nodeLeftoversMaxPatchBytes = 48 << 20
	// nodeLeftoversMaxFileBytes bounds the new and changed files together,
	// before any of them is hashed.
	nodeLeftoversMaxFileBytes = 512 << 20
	nodeLeftoversRunTimeout   = 90 * time.Second
	nodeLeftoversSaveTimeout  = 40 * time.Second
	// A removal that passes its last check at the run bound still has the drop
	// ahead of it, and the reply then has to reach the hub.
	nodeLeftoversHubWait = nodeLeftoversRunTimeout + nodeWorktreeRemoveBudget + 5*time.Second
)

// nodeLeftoversPreamble starts every patch. hk takes an attachment for text by
// its first bytes, where a hunk could otherwise put a file's control bytes or a
// NUL; git apply skips what precedes the first diff.
var nodeLeftoversPreamble = strings.Repeat("# panewire leftovers patch. git apply skips the text before the first diff.\n", 128)

func (c *HubClient) leftoversRunBudget() time.Duration {
	if c.nodeLeftoversRunTimeout > 0 {
		return c.nodeLeftoversRunTimeout
	}
	return nodeLeftoversRunTimeout
}

func (c *HubClient) leftoversSaveBudget() time.Duration {
	if c.nodeLeftoversSaveTimeout > 0 {
		return c.nodeLeftoversSaveTimeout
	}
	return nodeLeftoversSaveTimeout
}

type nodeRemoveLeftovers struct {
	Task int64 `json:"task"`
	Pull int64 `json:"pull"`
	// A nil KeepCommits keeps a checkout with commits GitHub does not have.
	KeepCommits *nodeRemoveKeepCommits `json:"keep_commits,omitempty"`
}

func (l nodeRemoveLeftovers) valid() bool {
	return l.Task > 0 && l.Pull > 0 && (l.KeepCommits == nil || l.KeepCommits.valid())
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
	// The name that holds commit on GitHub, when it was not there before.
	KeptRef     string `json:"kept_ref,omitempty"`
	KeptCommits int    `json:"kept_commits,omitempty"`
}

// nodeLeftoversObjects is the private object directory in which the tree of one
// removal is built, with the repository's objects as its alternate, so nothing
// is written into the repository.
type nodeLeftoversObjects struct {
	dir string
	env []string
}

// nodeLeftoversObjectsKey scopes the private store to one checkout's git
// commands, never to a submodule's, as heldSnapshotAdminKey does.
type nodeLeftoversObjectsKey string

func newNodeLeftoversObjects(ctx context.Context, top string) (*nodeLeftoversObjects, error) {
	out, err := handoverSnapshotGit(ctx, top, nil, "", "rev-parse", "--path-format=absolute", "--git-path", "objects")
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "panewire-leftovers-objects-*")
	if err != nil {
		return nil, err
	}
	// Quoted, so that a ":" in the path does not split it.
	repository := strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(strings.TrimSuffix(out, "\n"))
	return &nodeLeftoversObjects{dir: dir, env: []string{
		"GIT_OBJECT_DIRECTORY=" + dir,
		`GIT_ALTERNATE_OBJECT_DIRECTORIES="` + repository + `"`,
	}}, nil
}

func (o *nodeLeftoversObjects) scope(ctx context.Context, top string) context.Context {
	return context.WithValue(ctx, nodeLeftoversObjectsKey(top), o.env)
}

func (o *nodeLeftoversObjects) remove() {
	if o != nil {
		os.RemoveAll(o.dir)
	}
}

// nodeLeftoversSaved is what hk holds for one checkout.
type nodeLeftoversSaved struct {
	objects  *nodeLeftoversObjects // where tree is, until the removal ends
	document string
	patch    *nodeLeftoversPatch
	tree     string
	changed  []string // sorted, never nil
	job      string
}

type leftoversRefusal struct {
	reason string
	paths  []string
}

func (r leftoversRefusal) Error() string { return "leftovers refused: " + r.reason }

// nodeLeftoversRefuse is the refusal for paths, or nil when there are none.
func nodeLeftoversRefuse(reason string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	return leftoversRefusal{reason: reason, paths: paths}
}

var errLeftoversTooLarge = errors.New("leftovers patch exceeds limit")

// log writes a bounded INFO line with no file contents and no file paths (so
// no path with a credential name can ever reach the log).
func (l nodeRemoveLeftovers) log(result nodeWorktreeRemoveResult, code, job string, kept nodeKeptCommits) {
	outcome := result.Outcome
	if code != "" {
		outcome = code
	}
	attrs := []any{"task", l.Task, "pull", l.Pull, "outcome", outcome}
	if job != "" {
		attrs = append(attrs, "job", job)
	}
	// Also beside an outcome whose reply does not name it.
	if ref, commits := kept.answer(); ref != "" {
		attrs = append(attrs, "kept_ref", ref, "kept_commits", commits)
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

func nodeLeftoversUnsaved(reason, job string, paths ...string) nodeWorktreeRemoveResult {
	paths = nodeBoundUnsavedPaths(slices.Clone(paths))
	total := len(paths)
	result := nodeWorktreeRemoveResult{Outcome: nodeRemoveLeftoversUnsaved, Reason: reason, FilesTotal: &total, Job: job}
	if total > 0 {
		result.Files = nodeBoundRemovePaths(result, paths)
	}
	return result
}

func validNodeLeftoversReason(reason string) bool {
	switch reason {
	case "unmerged", "submodule", "filtered", "staged_differs", "credential_name",
		"not_regular", "unreadable", "too_large", "secret_like_content",
		"save_failed", "patch_mismatch", "changed_after_save", "commits_unsaved":
		return true
	}
	return false
}

func validNodeLeftoversSave(result nodeWorktreeRemoveResult) bool {
	if result.Job != "" && !validNodeJobName(result.Job) {
		return false
	}
	if (result.KeptRef == "") != (result.KeptCommits == 0) || result.KeptCommits < 0 ||
		result.KeptRef != "" && (!validNodeKeptRef(result.KeptRef) ||
			result.Outcome != nodeRemoveLeftoversUnsaved && result.LeftoversDocument == "") {
		return false
	}
	if result.Outcome == nodeRemoveLeftoversUnsaved {
		if !validNodeLeftoversReason(result.Reason) ||
			result.LeftoversDocument != "" || result.Patch != nil ||
			result.Snapshot != "" || result.Saved != nil || result.SavedDocument != "" || result.SavedTotal != 0 ||
			result.FilesTotal == nil || *result.FilesTotal < len(result.Files) {
			return false
		}
		for i, path := range result.Files {
			if path == "" || i > 0 && path <= result.Files[i-1] {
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

// nodeLeftoversGit runs one git command in top as handoverSnapshotGit does,
// with stdin from a reader and all of the output.
func nodeLeftoversGit(ctx context.Context, top string, env []string, stdin io.Reader, args ...string) (string, error) {
	cmd := handoverSnapshotGitCommand(ctx, top, env, args...)
	cmd.Stdin = stdin
	out, _, err := cmdoutput.Run(cmd)
	return string(out), err
}

// nodeLeftoversDiff is the one patch from head to tree. The flags after the
// contract's keep the caller's git configuration from changing its shape. The
// paths of nodeLeftoversTextPaths are written with --text after all others.
func nodeLeftoversDiff(ctx context.Context, top, scratch, head, tree string) ([]byte, error) {
	text, err := nodeLeftoversTextPaths(ctx, top, head, tree)
	if err != nil {
		return nil, err
	}
	// The two pathspec lists are exact complements, so no path is in both.
	var others, forced []string
	for _, name := range text {
		others = append(others, ":(top,exclude,literal)"+name)
		forced = append(forced, ":(top,literal)"+name)
	}
	patch := []byte(nodeLeftoversPreamble)
	part := func(paths []string, flags ...string) error {
		file := filepath.Join(scratch, "leftovers.patch")
		args := []string{"--no-literal-pathspecs", "--no-replace-objects",
			"diff", "--binary", "--full-index", "--no-renames", "--no-ext-diff", "--no-textconv",
			"--no-color", "--unified=3", "--src-prefix=a/", "--dst-prefix=b/", "--ignore-submodules=none",
			"--output=" + file}
		args = append(args, flags...)
		args = append(args, head, tree, "--")
		if _, err := nodeLeftoversGit(ctx, top, nil, nil, append(args, paths...)...); err != nil {
			return err
		}
		info, err := os.Stat(file)
		if err != nil {
			return err
		}
		if int64(len(patch))+info.Size() > nodeLeftoversMaxPatchBytes {
			return errLeftoversTooLarge
		}
		body, err := os.ReadFile(file)
		patch = append(patch, body...)
		return err
	}
	if err := part(others); err != nil {
		return nil, err
	}
	if len(forced) > 0 {
		if err := part(forced, "--text"); err != nil {
			return nil, err
		}
	}
	return patch, nil
}

// nodeLeftoversTextPaths lists the paths that git would write as binary hunks
// although neither version holds a NUL byte: only an attribute or a setting
// makes them binary. hk's secret guard reads text and cannot read a binary
// hunk, so these are written as text.
func nodeLeftoversTextPaths(ctx context.Context, top, head, tree string) ([]string, error) {
	out, err := nodeLeftoversGit(ctx, top, nil, nil, "--no-replace-objects",
		"diff", "--raw", "--numstat", "-z", "--full-index", "--no-renames",
		"--no-ext-diff", "--no-textconv", "--ignore-submodules=none", head, tree)
	if err != nil {
		return nil, err
	}
	return nodeLeftoversBinaryWithoutNUL(ctx, top, out)
}

// nodeLeftoversBinaryWithoutNUL reads `diff --raw --numstat -z` output for the
// paths of binary hunks with no NUL byte on either side.
func nodeLeftoversBinaryWithoutNUL(ctx context.Context, top, out string) ([]string, error) {
	// Raw records (":modes ids status", path) come first, then numstat records
	// ("added\tdeleted\tpath", with "-" for both counts of a binary hunk).
	blobs := map[string][]string{}
	var paths []string
	var err error
	items := handoverNULs(out)
	for i := 0; i < len(items); i++ {
		if fields := strings.Fields(items[i]); strings.HasPrefix(items[i], ":") && len(fields) == 5 && i+1 < len(items) {
			i++
			blobs[items[i]] = fields[2:4]
			continue
		}
		name, binary := strings.CutPrefix(items[i], "-\t-\t")
		if !binary {
			continue
		}
		hasNUL := false
		for _, oid := range blobs[name] {
			if hasNUL || strings.Trim(oid, "0") == "" { // that side has no file
				continue
			}
			if hasNUL, err = nodeLeftoversBlobHasNUL(ctx, top, oid); err != nil {
				return nil, err
			}
		}
		if !hasNUL {
			paths = append(paths, name)
		}
	}
	slices.Sort(paths)
	return slices.Compact(paths), nil
}

// nodeLeftoversBlobHasNUL streams the blob through a fixed buffer and stops at
// its first NUL; a blob of any size costs the node that buffer.
func nodeLeftoversBlobHasNUL(ctx context.Context, top, oid string) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := handoverSnapshotGitCommand(ctx, top, nil, "--no-replace-objects", "cat-file", "blob", oid)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return false, err
	}
	if err := cmd.Start(); err != nil {
		return false, err
	}
	// A helper of git that keeps the pipe open cannot keep the read going.
	defer context.AfterFunc(ctx, func() { out.Close() })()
	buf := make([]byte, 32<<10)
	for {
		n, readErr := out.Read(buf)
		if bytes.IndexByte(buf[:n], 0) >= 0 {
			cancel() // the rest is not wanted
			_ = cmd.Wait()
			return true, nil
		}
		if readErr == io.EOF {
			return false, cmd.Wait()
		}
		if readErr != nil {
			cancel()
			_ = cmd.Wait()
			return false, readErr
		}
	}
}

// nodeLeftoversProof applies patch in a repository of its own, with no
// alternates, that holds only the commit head, its trees and the blobs head has
// at the changed paths, and returns the resulting tree. git takes a binary
// postimage from the object store when it is there, so only without it does the
// patch have to rebuild the file, as in a fresh clone.
func nodeLeftoversProof(ctx context.Context, top, scratch, head string, changed []string, patch []byte) (string, error) {
	repository := func(stdin io.Reader, args ...string) (string, error) {
		return nodeLeftoversGit(ctx, top, nil, stdin, append([]string{"--no-replace-objects"}, args...)...)
	}
	listing, err := repository(nil, "ls-tree", "-r", "-t", "-z", "--full-tree", head)
	if err != nil {
		return "", err
	}
	root, err := repository(nil, "rev-parse", "--verify", head+"^{tree}")
	if err != nil {
		return "", err
	}
	wanted := map[string]bool{}
	for _, name := range changed {
		wanted[name] = true
	}
	objects := []string{head, strings.TrimSpace(root)}
	for _, item := range handoverNULs(listing) {
		meta, name, _ := strings.Cut(item, "\t")
		if fields := strings.Fields(meta); len(fields) == 3 && (fields[1] == "tree" || fields[1] == "blob" && wanted[name]) {
			objects = append(objects, fields[2])
		}
	}

	pack, err := os.Create(filepath.Join(scratch, "proof.pack"))
	if err != nil {
		return "", err
	}
	defer pack.Close()
	// The pack goes to a file, never through this process's memory.
	cmd := handoverSnapshotGitCommand(ctx, top, nil, "--no-replace-objects", "pack-objects", "--stdout", "-q")
	cmd.Stdin = strings.NewReader(strings.Join(objects, "\n") + "\n")
	cmd.Stdout = pack
	if err := cmd.Run(); err != nil {
		return "", err
	}
	if _, err := pack.Seek(0, io.SeekStart); err != nil {
		return "", err
	}

	proof := filepath.Join(scratch, "proof.git")
	git := func(stdin io.Reader, args ...string) (string, error) {
		cmd := nodeGitCommand(ctx, args...)
		cmd.Env = append(cmd.Env, "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1",
			"GIT_INDEX_FILE="+filepath.Join(scratch, "proof-index"))
		cmd.Stdin = stdin
		out, _, err := cmdoutput.Run(cmd)
		return string(out), err
	}
	if _, err := git(nil, "init", "-q", "--bare", "--template=", "--object-format=sha1", proof); err != nil {
		return "", err
	}
	in := func(stdin io.Reader, args ...string) (string, error) {
		return git(stdin, append([]string{"-C", proof, "--git-dir=" + proof}, args...)...)
	}
	if _, err := in(pack, "index-pack", "--stdin"); err != nil {
		return "", err
	}
	if _, err := in(nil, "read-tree", head); err != nil {
		return "", err
	}
	if _, err := in(bytes.NewReader(patch),
		"-c", "core.autocrlf=false", "apply", "--cached", "--binary", "--whitespace=nowarn", "-"); err != nil {
		return "", err
	}
	// The untouched files have no blob here.
	tree, err := in(nil, "write-tree", "--missing-ok")
	return strings.TrimSpace(tree), err
}

type nodeLeftoversEntry struct {
	path    string
	mode    string
	symlink bool
	target  []byte
	size    int64 // of a regular file
}

func nodeLeftoversReadSymlink(parent *os.File, base string) ([]byte, error) {
	for size := 256; size <= 1<<20; size *= 2 {
		buf := make([]byte, size)
		n, err := unix.Readlinkat(int(parent.Fd()), base, buf)
		if err != nil {
			return nil, err
		}
		if n < len(buf) {
			return buf[:n], nil
		}
	}
	return nil, errors.New("symlink target too long")
}

// nodeLeftoversStat looks at one changed path, descending from the pinned
// checkout without following symlinks in any parent directory. A path that is
// gone, or whose parent is no longer a directory, has present false and no
// reason.
func nodeLeftoversStat(root *os.File, name string) (entry nodeLeftoversEntry, present bool, reason string) {
	if strings.HasSuffix(name, "/") || !filepath.IsLocal(name) || filepath.Clean(name) != name {
		return entry, false, "not_regular"
	}
	gone := func(err error) string {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) {
			return ""
		}
		return "unreadable"
	}
	parent, err := openNodeWorktreeDirectoryAt(root, ".")
	if err != nil {
		return entry, false, "unreadable"
	}
	parent, err = nodeDescendCheckout(parent, filepath.Dir(name))
	if err != nil {
		return entry, false, gone(err)
	}
	defer parent.Close()
	base := filepath.Base(name)
	var stat unix.Stat_t
	if err := unix.Fstatat(int(parent.Fd()), base, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return entry, false, gone(err)
	}
	switch stat.Mode & unix.S_IFMT {
	case unix.S_IFLNK:
		target, err := nodeLeftoversReadSymlink(parent, base)
		if err != nil {
			return entry, false, "unreadable"
		}
		return nodeLeftoversEntry{path: name, mode: "120000", symlink: true, target: target}, true, ""
	case unix.S_IFREG:
		f, err := nodeLeftoversOpen(parent, base)
		if err != nil {
			return entry, false, "unreadable"
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil || info.Mode().Perm()&0444 == 0 {
			return entry, false, "unreadable"
		}
		if !info.Mode().IsRegular() {
			return entry, false, "not_regular"
		}
		mode := "100644"
		if info.Mode().Perm()&0100 != 0 {
			mode = "100755"
		}
		return nodeLeftoversEntry{path: name, mode: mode, size: info.Size()}, true, ""
	}
	return entry, false, "not_regular"
}

func nodeLeftoversOpen(parent *os.File, base string) (*os.File, error) {
	fd, err := unix.Openat(int(parent.Fd()), base, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), base), nil
}

// nodeLeftoversIgnored is the subset of paths that git's ignore rules exclude.
func nodeLeftoversIgnored(ctx context.Context, top string, paths []string) (map[string]bool, error) {
	ignored := map[string]bool{}
	if len(paths) == 0 {
		return ignored, nil
	}
	// check-ignore refuses literal pathspecs; "./" keeps a leading colon from
	// being read as pathspec magic.
	options := []string{"--no-optional-locks", "-C", top, "-c", "core.fsmonitor=false"}
	if admin, ok := ctx.Value(heldSnapshotAdminKey(top)).(string); ok {
		options = append(options, "--git-dir="+admin, "--work-tree="+top)
	}
	cmd := nodeGitCommand(ctx, append(options, "check-ignore", "-z", "--stdin")...)
	cmd.Stdin = strings.NewReader("./" + strings.Join(paths, "\x00./") + "\x00")
	out, _, err := cmdoutput.Run(cmd)
	var exit *exec.ExitError
	if err != nil && !(errors.As(err, &exit) && exit.ExitCode() == 1) { // 1: none is ignored
		return nil, err
	}
	for _, name := range handoverNULs(string(out)) {
		ignored[strings.TrimPrefix(name, "./")] = true
	}
	return ignored, nil
}

// nodeLeftoversScan walks the pinned checkout, past what git ignores, for what
// git status and ls-files silently leave out: special files, directories that
// cannot be read, repositories inside a tracked directory, and files in a
// submodule directory that holds no repository.
func nodeLeftoversScan(ctx context.Context, root *os.File, top string) (files, special, unreadable, nested []string, err error) {
	out, err := handoverSnapshotGit(ctx, top, nil, "", "ls-files", "--stage", "-z")
	if err != nil {
		return nil, nil, nil, nil, err
	}
	gitlinks := map[string]bool{}
	for _, item := range handoverNULs(out) {
		if meta, name, ok := strings.Cut(item, "\t"); ok && strings.HasPrefix(meta, "160000 ") {
			gitlinks[name] = true
		}
	}
	// One level of the tree at a time, so each level costs one check-ignore.
	for level := []string{"."}; len(level) > 0; {
		var dirs, others []string
		for _, rel := range level {
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, nil, err
			}
			entries, ok := nodeLeftoversReadDir(root, rel)
			if !ok {
				unreadable = append(unreadable, rel)
				continue
			}
			repository := rel != "." && slices.ContainsFunc(entries, func(e fs.DirEntry) bool { return e.Name() == ".git" })
			if repository || gitlinks[rel] {
				// A submodule's own repository is judged as a submodule.
				if repository != gitlinks[rel] && len(entries) > 0 {
					nested = append(nested, rel)
				}
				continue
			}
			for _, entry := range entries {
				name := filepath.Join(rel, entry.Name())
				switch {
				case entry.Name() == ".git":
				case entry.IsDir():
					dirs = append(dirs, name+"/")
				case entry.Type()&^fs.ModeSymlink != 0:
					others = append(others, name)
				default:
					files = append(files, name)
				}
			}
		}
		ignored, err := nodeLeftoversIgnored(ctx, top, slices.Concat(dirs, others))
		if err != nil {
			return nil, nil, nil, nil, err
		}
		for _, name := range others {
			if !ignored[name] {
				special = append(special, name)
			}
		}
		level = level[:0]
		for _, name := range dirs {
			if !ignored[name] {
				level = append(level, strings.TrimSuffix(name, "/"))
			}
		}
	}
	return files, special, unreadable, nested, nil
}

// nodeLeftoversUnrecorded lists the files that git does not ignore and that are
// not in tree. git drops some names from an index with exit status 0 (git~1, a
// .gitmodules symlink, look-alikes of .git) and never lists others (sub/.GIT),
// so two matching trees alone do not show that a file was saved.
func nodeLeftoversUnrecorded(ctx context.Context, root *os.File, top, tree string, files []string) ([]string, error) {
	out, err := nodeLeftoversGit(ctx, top, nil, nil, "ls-tree", "-r", "-z", "--name-only", "--full-tree", tree)
	if err != nil {
		return nil, err
	}
	recorded := map[string]bool{}
	for _, name := range handoverNULs(out) {
		recorded[name] = true
	}
	var missing []string
	for _, name := range files {
		if recorded[name] {
			delete(recorded, name)
		} else {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return nil, nil
	}
	ignored, err := nodeLeftoversIgnored(ctx, top, missing)
	if err != nil {
		return nil, err
	}
	// A file system that folds case or Unicode form lists a file under other
	// bytes than git records. Each recorded name accounts for one such file.
	type identity struct{ dev, ino uint64 }
	identify := func(name string) (identity, bool) {
		var stat unix.Stat_t
		err := unix.Fstatat(int(root.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW)
		return identity{uint64(stat.Dev), uint64(stat.Ino)}, err == nil
	}
	folded := map[identity]int{}
	for name := range recorded {
		if id, ok := identify(name); ok {
			folded[id]++
		}
	}
	return slices.DeleteFunc(missing, func(name string) bool {
		if ignored[name] {
			return true
		}
		id, ok := identify(name)
		if !ok || folded[id] == 0 {
			return false
		}
		folded[id]--
		return true
	}), nil
}

// nodeLeftoversReadDir lists one directory of the checkout. A directory without
// read and search permission is unreadable even to a process that may override.
func nodeLeftoversReadDir(root *os.File, rel string) ([]fs.DirEntry, bool) {
	dir, err := openNodeWorktreeDirectoryAt(root, ".")
	if err != nil {
		return nil, false
	}
	dir, err = nodeDescendCheckout(dir, rel)
	if err != nil {
		return nil, false
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil || info.Mode().Perm()&0444 == 0 || info.Mode().Perm()&0111 == 0 {
		return nil, false
	}
	entries, err := dir.ReadDir(-1)
	return entries, err == nil
}

// nodeLeftoversCheckNames refuses changed paths by name and attribute, before
// anything reads their content.
func nodeLeftoversCheckNames(ctx context.Context, top string, paths []string) error {
	var credentials []string
	for _, name := range paths {
		if nodeCredentialName(filepath.Base(name)) {
			credentials = append(credentials, name)
		}
	}
	if len(credentials) > 0 {
		return leftoversRefusal{reason: "credential_name", paths: credentials}
	}
	if len(paths) == 0 {
		return nil
	}
	out, err := handoverSnapshotGit(ctx, top, nil, strings.Join(paths, "\x00")+"\x00", "check-attr", "-z", "--stdin", "filter")
	if err != nil {
		return err
	}
	var filtered []string
	parts := strings.Split(out, "\x00")
	for i := 0; i+2 < len(parts); i += 3 {
		if value := parts[i+2]; value != "unspecified" && value != "unset" {
			filtered = append(filtered, parts[i])
		}
	}
	return nodeLeftoversRefuse("filtered", filtered)
}

func nodeLeftoversDiffTreePaths(ctx context.Context, top, from, to string) ([]string, error) {
	out, err := handoverSnapshotGit(ctx, top, nil, "", "--no-replace-objects", "diff-tree", "--name-only", "-r", "-z", from, to)
	if err != nil {
		return nil, err
	}
	return handoverNULs(out), nil
}

func nodeLeftoversAddNewEntries(ctx context.Context, top, scratch string, root *os.File, baseTree string, entries []nodeLeftoversEntry) (string, error) {
	if len(entries) == 0 {
		return baseTree, nil
	}
	env := []string{"GIT_INDEX_FILE=" + filepath.Join(scratch, "new-index")}
	if _, err := nodeLeftoversGit(ctx, top, env, nil, "read-tree", baseTree); err != nil {
		return "", err
	}
	// The bytes are hashed as they are: no filter and no line-ending conversion.
	hash := func(content io.Reader) (string, error) {
		out, err := nodeLeftoversGit(ctx, top, nil, content, "hash-object", "-w", "--stdin")
		oid := strings.TrimSpace(out)
		if err == nil && !nodeShaPattern.MatchString(oid) {
			err = errors.New("invalid blob object id")
		}
		return oid, err
	}
	var indexInfo strings.Builder
	for _, entry := range entries {
		var oid string
		var err error
		if entry.symlink {
			oid, err = hash(bytes.NewReader(entry.target))
		} else {
			refused := leftoversRefusal{reason: "unreadable", paths: []string{entry.path}}
			parent, openErr := openNodeWorktreeDirectoryAt(root, ".")
			if openErr != nil {
				return "", refused
			}
			parent, openErr = nodeDescendCheckout(parent, filepath.Dir(entry.path))
			if openErr != nil {
				return "", refused
			}
			f, openErr := nodeLeftoversOpen(parent, filepath.Base(entry.path))
			parent.Close()
			if openErr != nil {
				return "", refused
			}
			oid, err = hash(f)
			f.Close()
		}
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&indexInfo, "%s %s\t%s\x00", entry.mode, oid, entry.path)
	}
	if _, err := nodeLeftoversGit(ctx, top, env, strings.NewReader(indexInfo.String()), "update-index", "-z", "--index-info"); err != nil {
		return "", err
	}
	tree, err := nodeLeftoversGit(ctx, top, env, nil, "write-tree")
	return strings.TrimSpace(tree), err
}

// nodeLeftoversAssumed lists the paths marked assume-unchanged (ls-files -v
// tags them in lower case). status never shows an edit of one.
func nodeLeftoversAssumed(ctx context.Context, top string) ([]string, error) {
	out, err := handoverSnapshotGit(ctx, top, nil, "", "ls-files", "-v", "-z")
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, item := range handoverNULs(out) {
		if len(item) > 2 && item[0] >= 'a' && item[0] <= 'z' && item[1] == ' ' {
			paths = append(paths, item[2:])
		}
	}
	return paths, nil
}

// nodeLeftoversCheckSize refuses, before anything is hashed, new and changed
// regular files that are too large together. An assume-unchanged file counts
// whether or not it was edited: only hashing it would tell.
func nodeLeftoversCheckSize(ctx context.Context, root *os.File, top string, paths []string) error {
	assumed, err := nodeLeftoversAssumed(ctx, top)
	if err != nil {
		return err
	}
	names := slices.Concat(paths, assumed)
	slices.Sort(names)
	var files []string
	var total int64
	over := false
	for _, name := range slices.Compact(names) {
		entry, present, reason := nodeLeftoversStat(root, name)
		if !present || reason != "" || entry.symlink {
			continue
		}
		files = append(files, name)
		if over = over || entry.size > nodeLeftoversMaxFileBytes-total; !over {
			total += entry.size
		}
	}
	if !over {
		return nil
	}
	return leftoversRefusal{reason: "too_large", paths: files}
}

// nodeLeftoversTree refuses what one patch cannot hold, or must not send, and
// builds the tree of the worktree, new files included, through temporary
// indexes only. changed is every path that differs between head and that tree.
// Nothing here talks to hk.
func nodeLeftoversTree(ctx context.Context, root *os.File, top, scratch, head string) (tree string, changed []string, err error) {
	head = strings.ToLower(head)
	out, err := handoverSnapshotGit(ctx, top, nil, "", "ls-files", "--unmerged", "-z")
	if err != nil {
		return "", nil, err
	}
	var unmerged []string
	for _, item := range handoverNULs(out) {
		_, name, _ := strings.Cut(item, "\t")
		unmerged = append(unmerged, name)
	}
	if err := nodeLeftoversRefuse("unmerged", unmerged); err != nil {
		return "", nil, err
	}

	changes, err := nodeWorktreeChanges(ctx, func(ctx context.Context, args ...string) ([]byte, error) {
		out, err := nodeLeftoversGit(ctx, top, nil, nil, args[2:]...) // args begin "-C", top
		return []byte(out), err
	}, top)
	if err != nil {
		return "", nil, err
	}
	// Unmerged paths are gone, so what no glob covers is a submodule or an
	// untracked repository.
	var submodules, paths []string
	for _, change := range changes {
		paths = append(paths, change.path)
		if change.alwaysDirty {
			submodules = append(submodules, strings.TrimSuffix(change.path, "/"))
		}
	}
	gitlinks, err := handoverStagedGitlinks(ctx, top)
	if err != nil {
		return "", nil, err
	}
	dirty, err := handoverChangedSubmodules(ctx, top)
	if err != nil {
		return "", nil, err
	}
	if err := nodeLeftoversRefuse("submodule", slices.Concat(submodules, gitlinks, dirty)); err != nil {
		return "", nil, err
	}

	local, err := handoverSnapshotLocalOnly(ctx, top)
	if err != nil {
		return "", nil, err
	}
	paths = append(paths, local...)
	slices.Sort(paths)
	paths = slices.Compact(paths)
	if err := nodeLeftoversCheckNames(ctx, top, paths); err != nil {
		return "", nil, err
	}

	files, special, unreadable, nested, err := nodeLeftoversScan(ctx, root, top)
	if err != nil {
		return "", nil, err
	}
	if err := nodeLeftoversRefuse("submodule", nested); err != nil {
		return "", nil, err
	}
	var entries []nodeLeftoversEntry
	slices.Sort(local)
	for _, name := range paths {
		_, isNew := slices.BinarySearch(local, name)
		entry, present, reason := nodeLeftoversStat(root, name)
		switch {
		case reason == "unreadable":
			unreadable = append(unreadable, name)
		case !isNew: // the builder reads a tracked path, whatever it became
		case reason != "":
			special = append(special, name)
		case present:
			entries = append(entries, entry)
		}
	}
	if err := nodeLeftoversRefuse("not_regular", special); err != nil {
		return "", nil, err
	}
	if err := nodeLeftoversRefuse("unreadable", unreadable); err != nil {
		return "", nil, err
	}
	if err := nodeLeftoversCheckSize(ctx, root, top, paths); err != nil {
		return "", nil, err
	}

	baseTree, err := handoverSnapshotTree(ctx, top, scratch, head)
	if err != nil {
		var refusal handoverRefusal
		if errors.As(err, &refusal) {
			switch refusal.reason {
			case handoverRefusedUnmerged:
				return "", nil, leftoversRefusal{reason: "unmerged"}
			case handoverRefusedSubmodule, handoverRefusedGitlink:
				return "", nil, leftoversRefusal{reason: "submodule"}
			case handoverRefusedChanged:
				return "", nil, leftoversRefusal{reason: "changed_after_save"}
			}
		}
		return "", nil, err
	}
	tree, err = nodeLeftoversAddNewEntries(ctx, top, scratch, root, baseTree, entries)
	if err != nil {
		return "", nil, err
	}
	missing, err := nodeLeftoversUnrecorded(ctx, root, top, tree, files)
	if err != nil {
		return "", nil, err
	}
	if err := nodeLeftoversRefuse("save_failed", missing); err != nil {
		return "", nil, err
	}
	changed, err = nodeLeftoversDiffTreePaths(ctx, top, head, tree)
	if err != nil {
		return "", nil, err
	}

	// An index flag hides an edit from status; the tree still shows it.
	var hidden []string
	for _, name := range changed {
		if _, seen := slices.BinarySearch(paths, name); !seen {
			hidden = append(hidden, name)
		}
	}
	if err := nodeLeftoversCheckNames(ctx, top, hidden); err != nil {
		return "", nil, err
	}

	// Staged content that is neither HEAD's nor the worktree's is in no patch.
	differs := func(from string) ([]string, error) {
		out, err := handoverSnapshotGit(ctx, top, nil, "", "diff", "--cached", "--name-only", "-z", "--no-renames", "--ita-invisible-in-index", from)
		return handoverNULs(out), err
	}
	fromHead, err := differs(head)
	if err != nil {
		return "", nil, err
	}
	fromTree, err := differs(tree)
	if err != nil {
		return "", nil, err
	}
	slices.Sort(fromHead)
	var staged []string
	for _, name := range fromTree {
		if _, ok := slices.BinarySearch(fromHead, name); ok {
			staged = append(staged, name)
		}
	}
	if err := nodeLeftoversRefuse("staged_differs", staged); err != nil {
		return "", nil, err
	}
	return tree, changed, nil
}

// nodeSaveLeftovers puts the edits on hk and proves them. A zero refusal means
// the returned record restores the checkout; the caller then removes
// saved.objects.
// With keep_commits it first puts head's commits on GitHub, after every check
// that sends nothing; kept holds what is then known of them.
func (c *HubClient) nodeSaveLeftovers(ctx context.Context, root *os.File, top, branch, head, job string, leftovers nodeRemoveLeftovers, kept *nodeKeptCommits) (nodeLeftoversSaved, nodeWorktreeRemoveResult) {
	head = strings.ToLower(head)
	var none nodeLeftoversSaved
	var changed []string
	refuse := func(reason string, paths ...string) (nodeLeftoversSaved, nodeWorktreeRemoveResult) {
		return none, nodeLeftoversUnsaved(reason, job, paths...)
	}
	scratch, err := os.MkdirTemp("", "panewire-leftovers-*")
	if err != nil {
		return refuse("save_failed")
	}
	defer os.RemoveAll(scratch)
	objects, err := newNodeLeftoversObjects(ctx, top)
	if err != nil {
		return refuse("save_failed")
	}
	held := false
	defer func() {
		if !held {
			objects.remove()
		}
	}()
	buildCtx := objects.scope(ctx, top)

	tree, changed, err := nodeLeftoversTree(buildCtx, root, top, scratch, head)
	if err != nil {
		var refusal leftoversRefusal
		if errors.As(err, &refusal) {
			return refuse(refusal.reason, refusal.paths...)
		}
		return refuse("save_failed")
	}
	var patch []byte
	if len(changed) > 0 {
		patch, err = nodeLeftoversDiff(buildCtx, top, scratch, head, tree)
		if errors.Is(err, errLeftoversTooLarge) {
			return refuse("too_large", changed...)
		}
		if err != nil || len(patch) <= len(nodeLeftoversPreamble) {
			return refuse("save_failed", changed...)
		}
	}

	if !nodeSnapshotCheckoutMatches(root, top) {
		return none, nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}
	}
	env, err := c.nodeHandoffkeepEnv()
	if err != nil {
		return refuse(nodeHKSaveErrorReason(err), changed...)
	}
	evidence, err := fleet.NewTaskEvidence(env.URL, env.Token, env.CFID, env.CFSecret)
	if err != nil {
		return refuse(nodeHKSaveErrorReason(err), changed...)
	}
	var text map[string][]string
	if keep := leftovers.KeepCommits; keep != nil {
		*kept, err = nodeKeptLook(ctx, top, head, leftovers.Pull, nodeKeptRef(keep.Job, head))
		if err != nil {
			return refuse("commits_unsaved")
		}
		if text, err = nodeKeptCheck(ctx, top, kept.commits); err != nil {
			var refusal leftoversRefusal
			if errors.As(err, &refusal) {
				return refuse(refusal.reason, refusal.paths...)
			}
			return refuse("save_failed")
		}
	}

	// The names go to the document and the reply in one spelling.
	saved := nodeLeftoversSaved{objects: objects, tree: tree, job: job, changed: append([]string{}, nodeBoundUnsavedPaths(slices.Clone(changed))...)}
	if len(patch) > 0 {
		sum := releaseArtifactBodyDigest(patch)
		saved.patch = &nodeLeftoversPatch{SHA256: sum, Attachment: sum, Size: int64(len(patch))}
	}
	document := nodeLeftoversDocument{
		Version: 1, Task: leftovers.Task, Pull: leftovers.Pull, Commit: head, Branch: branch,
		Tree: tree, Patch: saved.patch, Changed: saved.changed, Job: job,
	}
	// The name the ref will have: the document is measured before anything is
	// sent, and is stored only once the ref exists.
	if len(kept.commits) > 0 {
		document.KeptRef, document.KeptCommits = kept.ref, len(kept.commits)
	}
	body, err := json.Marshal(document)
	if err != nil {
		return refuse("save_failed", changed...)
	}
	saved.document = fmt.Sprintf("worktree-leftovers/%d/sha256/%s", leftovers.Task, digest(string(body)))
	// hk bounds the whole request. Measured before the patch is sent: every
	// retry of a document that is too long would fail the same way.
	if !fleet.TaskEvidenceFits(saved.document, job, leftovers.Task, string(body)) {
		return refuse("too_large", changed...)
	}

	if len(kept.commits) > 0 {
		if reason := c.nodeSaveCommits(ctx, evidence, top, head, leftovers.Task, kept, text); reason != "" {
			return refuse(reason) // the commits, not the edited paths, are at fault
		}
	}
	saveCtx, cancel := context.WithTimeout(ctx, c.leftoversSaveBudget())
	defer cancel()
	if saved.patch != nil {
		sum := saved.patch.SHA256
		if err := evidence.PutTaskAttachment(saveCtx, leftovers.Task, "leftovers.patch", "text/plain", patch, sum); err != nil {
			return refuse(nodeHKSaveErrorReason(err), changed...)
		}
		// Prove the bytes hk returns, not the ones that were sent.
		readBack, err := evidence.FetchAttachment(saveCtx, sum, saved.patch.Size)
		if err != nil {
			return refuse("save_failed", changed...)
		}
		applied, err := nodeLeftoversProof(saveCtx, top, scratch, head, changed, readBack)
		if saveCtx.Err() != nil {
			return refuse("save_failed", changed...)
		}
		if err != nil || applied != tree {
			return refuse("patch_mismatch", changed...)
		}
	}
	if err := evidence.StoreTaskEvidence(saveCtx, saved.document, job, leftovers.Task, string(body)); err != nil || saveCtx.Err() != nil {
		return refuse(nodeHKSaveErrorReason(err), changed...)
	}
	held = true
	return saved, nodeWorktreeRemoveResult{}
}

// nodeWorktreeLeftoversLook builds the checkout's tree again, in holding or at
// the last look of an in-place removal, and refuses any difference from what
// hk holds. Everything that would have refused the save is such a difference.
func nodeWorktreeLeftoversLook(ctx context.Context, dir string, args nodeWorktreeRemoveArgs, first nodeWorktreeCleanliness) nodeWorktreeRemoveResult {
	saved := first.leftovers
	unsaved := func(reason string, paths []string) nodeWorktreeRemoveResult {
		if ctx.Err() != nil {
			reason = "save_failed"
		}
		return nodeLeftoversUnsaved(reason, saved.job, paths...)
	}
	if first.checkout == nil || !nodeSnapshotCheckoutMatches(first.checkout, dir) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}
	}
	scratch, err := os.MkdirTemp("", "panewire-leftovers-held-*")
	if err != nil {
		return unsaved("save_failed", saved.changed)
	}
	defer os.RemoveAll(scratch)
	ctx = saved.objects.scope(ctx, dir)
	tree, changed, err := nodeLeftoversTree(ctx, first.checkout, dir, scratch, args.ExpectHead)
	var refusal leftoversRefusal
	switch {
	case errors.As(err, &refusal):
		return unsaved("changed_after_save", refusal.paths)
	case err != nil:
		return unsaved("save_failed", saved.changed)
	case tree != saved.tree:
		differing, err := nodeLeftoversDiffTreePaths(ctx, dir, saved.tree, tree)
		if err != nil {
			differing = changed
		}
		return unsaved("changed_after_save", differing)
	case ctx.Err() != nil:
		return unsaved("save_failed", saved.changed)
	}
	return nodeWorktreeRemoveResult{}
}
