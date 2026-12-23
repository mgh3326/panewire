package panewire

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// nodeWorktreeStatusBudget is one row's whole status probe. Measured on a
	// loaded Mac with auto_trader's ~90 worktrees, `git status
	// --porcelain=v2 --ignored -z` reached 1.4 s (p99) and `git status
	// --porcelain=v2 -z` plus `git ls-files --others --ignored` stayed under
	// 100 ms; the former is what a 500 ms budget cut short, leaving killed
	// scans queued in uninterruptible I/O. Two seconds fits every sample on
	// the loaded host and leaves the next page's enumeration a quiet disk.
	nodeWorktreeStatusBudget    = 2 * time.Second
	nodeWorktreePageReplyBudget = 250 * time.Millisecond
)

type nodeWorktreeListArgs struct {
	Common string `json:"common"`
	Cursor string `json:"cursor,omitempty"`
	Limit  *int   `json:"limit,omitempty"`
	// Status is the optional per-row probe switch: nil and true probe every
	// row, false returns the rows without a status key and runs no per-row
	// git or filesystem check.
	Status *bool `json:"status,omitempty"`
}
type nodeWorktreeStatus struct {
	Dirty     bool   `json:"dirty"`
	Untracked int    `json:"untracked"`
	Ignored   int    `json:"ignored"`
	Error     string `json:"error,omitempty"`
}
type nodeListedWorktree struct {
	Path     string              `json:"path"`
	Branch   string              `json:"branch"`
	Head     string              `json:"head"`
	Detached bool                `json:"detached"`
	Status   *nodeWorktreeStatus `json:"status,omitempty"`
}
type nodeWorktreeListResult struct {
	Worktrees  []nodeListedWorktree `json:"worktrees"`
	NextCursor string               `json:"next_cursor"`
	Total      int                  `json:"total"`
}

func nodeWorktreeListFields(raw json.RawMessage) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return false
	}
	if _, ok := fields["common"]; !ok {
		return false
	}
	for k, v := range fields {
		if (k != "common" && k != "cursor" && k != "limit" && k != "status") || isJSONNull(v) {
			return false
		}
	}
	return true
}

var nodeListCursorKey = func() []byte {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}()

func nodeListCursor(snapshot [32]byte, offset int) string {
	payload := fmt.Sprintf("%x:%d", snapshot, offset)
	mac := hmac.New(sha256.New, nodeListCursorKey)
	mac.Write([]byte(payload))
	return base64.RawURLEncoding.EncodeToString([]byte(payload + ":" + fmt.Sprintf("%x", mac.Sum(nil))))
}
func nodeListCursorOffset(cursor string, snapshot [32]byte, total int) (int, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, false
	}
	parts := strings.Split(string(raw), ":")
	if len(parts) != 3 || parts[0] != fmt.Sprintf("%x", snapshot) {
		return 0, false
	}
	n, err := strconv.Atoi(parts[1])
	if err != nil || n <= 0 || n >= total {
		return 0, false
	}
	return n, hmac.Equal([]byte(cursor), []byte(nodeListCursor(snapshot, n)))
}

// nodeWorktreeListCommonDirMissing is the detail for a common dir that is not a
// Git directory. mergewake reads invalid_args with this detail as "not cloned
// here", so it is not an ERROR for every repository a host does not carry.
const nodeWorktreeListCommonDirMissing = "common_dir_missing"

// nodeCommonDirIsGit reports whether path is a directory that Git can open: a
// main checkout (it holds .git) or a bare or git directory (HEAD and objects).
// It checks the filesystem only, so a path that is not a repository never
// starts git.
func nodeCommonDirIsGit(path string) bool {
	info, err := os.Stat(path)
	if err != nil || !info.IsDir() {
		return false
	}
	if _, err := os.Stat(filepath.Join(path, ".git")); err == nil {
		return true
	}
	head, headErr := os.Stat(filepath.Join(path, "HEAD"))
	objects, objectsErr := os.Stat(filepath.Join(path, "objects"))
	return headErr == nil && !head.IsDir() && objectsErr == nil && objects.IsDir()
}

func nodeWorktreeList(ctx context.Context, git relayCommandRunner, args nodeWorktreeListArgs) (any, string) {
	if !nodeCommonDirIsGit(args.Common) {
		return nodeWorktreeListCommonDirMissing, "invalid_args"
	}
	// Enumeration ends early enough to leave a full first probe and a reply.
	enumCtx := ctx
	var pageCutoff time.Time
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		pageCutoff = deadline.Add(-nodeWorktreePageReplyBudget)
		enumCtx, cancel = context.WithDeadline(ctx, pageCutoff.Add(-nodeWorktreeStatusBudget))
		defer cancel()
	}
	out, err := git(enumCtx, "--no-optional-locks", "-C", args.Common, "worktree", "list", "--porcelain", "-z")
	if errors.Is(enumCtx.Err(), context.DeadlineExceeded) {
		return "deadline before first row", "herdr_failed"
	}
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			prefix := fmt.Sprintf("git worktree list rc=%d", exit.ExitCode())
			if diagnosis := nodeWorktreeListGitDiagnosis(exit.Stderr); diagnosis != "" {
				prefix += ": " + diagnosis
			}
			return prefix, "herdr_failed"
		}
		return "git worktree list could not run", "herdr_failed"
	}
	var rows []nodeListedWorktree
	for _, field := range strings.Split(string(out), "\x00") {
		switch {
		case strings.HasPrefix(field, "worktree "):
			rows = append(rows, nodeListedWorktree{Path: strings.TrimPrefix(field, "worktree ")})
		case len(rows) == 0:
		case strings.HasPrefix(field, "HEAD "):
			rows[len(rows)-1].Head = strings.TrimPrefix(field, "HEAD ")
		case strings.HasPrefix(field, "branch "):
			rows[len(rows)-1].Branch = strings.TrimPrefix(strings.TrimPrefix(field, "branch "), "refs/heads/")
		case field == "detached":
			rows[len(rows)-1].Detached = true
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Path < rows[j].Path })
	snapshotBytes, _ := json.Marshal(struct {
		Common string
		Rows   []nodeListedWorktree
	}{args.Common, rows})
	snapshot := sha256.Sum256(snapshotBytes)
	start := 0
	if args.Cursor != "" {
		var ok bool
		start, ok = nodeListCursorOffset(args.Cursor, snapshot, len(rows))
		if !ok {
			return nil, "invalid_args"
		}
	}
	// Parsing, sorting and validating the cursor also consume enumeration time.
	if errors.Is(enumCtx.Err(), context.DeadlineExceeded) {
		return "deadline before first row", "herdr_failed"
	}
	limit := 50
	if args.Limit != nil {
		limit = *args.Limit
	}
	result := nodeWorktreeListResult{Worktrees: make([]nodeListedWorktree, 0), Total: len(rows)}
	// status:false skips the per-row probe and its page-budget check: the page
	// is bounded by limit and the 28 KiB result cap alone, which is what lets a
	// caller page hundreds of worktrees without the per-row git cost.
	wantStatus := args.Status == nil || *args.Status
	for i := start; i < len(rows) && i < start+limit; i++ {
		if wantStatus {
			if i > start && !pageCutoff.IsZero() && time.Until(pageCutoff) < nodeWorktreeStatusBudget {
				result.NextCursor = nodeListCursor(snapshot, i)
				break
			}
			status := nodeListStatus(ctx, git, rows[i].Path)
			rows[i].Status = &status
		}
		result.Worktrees = append(result.Worktrees, rows[i])
		result.NextCursor = ""
		if i+1 < len(rows) {
			result.NextCursor = nodeListCursor(snapshot, i+1)
		}
		encoded, _ := json.Marshal(result)
		if len(encoded) > nodeCommandMaxResultBytes {
			result.Worktrees = result.Worktrees[:len(result.Worktrees)-1]
			if len(result.Worktrees) == 0 {
				return nil, "result_too_large"
			}
			result.NextCursor = nodeListCursor(snapshot, i)
			break
		}
	}
	return result, ""
}

// Git may quote local configuration values or other data in stderr. Match
// known diagnostics and return only fixed text.
func nodeWorktreeListGitDiagnosis(stderr []byte) string {
	for _, line := range strings.Split(string(stderr), "\n") {
		switch {
		case strings.HasPrefix(line, "fatal: detected dubious ownership"):
			return "dubious repository ownership"
		case strings.HasPrefix(line, "fatal: bad boolean config value"),
			strings.HasPrefix(line, "fatal: bad config line"),
			strings.HasPrefix(line, "error: bad config line"):
			return "invalid Git configuration"
		case strings.HasPrefix(line, "fatal: not a git repository"):
			return "not a Git repository"
		}
	}
	return ""
}

func nodeListStatus(ctx context.Context, git relayCommandRunner, path string) nodeWorktreeStatus {
	statusCtx, cancel := context.WithTimeout(ctx, nodeWorktreeStatusBudget)
	defer cancel()
	unavailable := nodeWorktreeStatus{Error: "status unavailable"}

	// Refuse symlink components before passing the reported path to Git.
	clean := filepath.Clean(path)
	resolved, err := filepath.EvalSymlinks(clean)
	if statusCtx.Err() != nil {
		return unavailable
	}
	if err != nil || resolved != clean {
		return nodeWorktreeStatus{Error: "worktree unavailable or symlinked"}
	}
	info, err := os.Stat(clean)
	if statusCtx.Err() != nil {
		return unavailable
	}
	if err != nil || !info.IsDir() {
		return nodeWorktreeStatus{Error: "worktree unavailable"}
	}
	// `status --ignored` walks every ignored file and took 270-370 ms on the
	// test host and 0.45-0.64 s live, while the two probes below answer the
	// same dirty, untracked and ignored fields in about 60 ms. The ignored
	// count comes from ls-files: it is cheaper because it never stats tracked
	// files, and collapsing entries below an ignored directory reproduces
	// status --ignored's collapsed count byte for byte.
	out, err := git(statusCtx, "--no-optional-locks", "-C", clean, "status", "--porcelain=v2", "-z")
	if err != nil {
		return unavailable
	}
	var status nodeWorktreeStatus
	skipRenamePath := false
	for _, record := range strings.Split(string(out), "\x00") {
		if skipRenamePath {
			skipRenamePath = false
			continue
		}
		if record == "" {
			continue
		}
		switch record[0] {
		case '?':
			status.Untracked++
			status.Dirty = true
		case '1', '2', 'u':
			status.Dirty = true
			if record[0] == '2' {
				skipRenamePath = true
			}
		}
	}
	if statusCtx.Err() != nil {
		return unavailable
	}
	ignored, err := git(statusCtx, "--no-optional-locks", "-C", clean, "ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z")
	if err != nil {
		return unavailable
	}
	status.Ignored = nodeIgnoredEntryCount(ignored)
	return status
}

// nodeIgnoredEntryCount counts the entries `git status --ignored` would print:
// ls-files --directory names an ignored directory with a trailing slash and can
// still name files below it, while status collapses those into the directory.
func nodeIgnoredEntryCount(out []byte) int {
	entries := strings.Split(string(out), "\x00")
	dirs := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if strings.HasSuffix(entry, "/") {
			dirs[entry] = struct{}{}
		}
	}
	count := 0
	for _, entry := range entries {
		if entry == "" {
			continue
		}
		collapsed := false
		for i := range len(entry) {
			if entry[i] != '/' {
				continue
			}
			if _, ok := dirs[entry[:i+1]]; ok && entry != entry[:i+1] {
				collapsed = true
				break
			}
		}
		if !collapsed {
			count++
		}
	}
	return count
}
