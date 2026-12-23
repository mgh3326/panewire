package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// worktree.inspect evidence (hk 9993): what mergewake's orphan-worktree pass
// needs to judge one linked worktree. The contract is in
// docs/node-commands.md: any error, or a truncated ignored list, means
// unknown, so a read that failed never looks like a safe answer.

// nodeWorktreeEvidenceBudget is the one deadline all evidence reads share.
const nodeWorktreeEvidenceBudget = 5 * time.Second

// The closed set of evidence error codes, each naming the read that failed.
const (
	nodeEvidenceLockUnreadable        = "lock-unreadable"
	nodeEvidenceStatusUnreadable      = "status-unreadable"
	nodeEvidenceBaseUnreadable        = "base-unreadable"
	nodeEvidenceUpstreamUnreadable    = "upstream-unreadable"
	nodeEvidenceMtimeUnreadable       = "mtime-unreadable"
	nodeEvidenceHeadChanged           = "head-changed"
	nodeEvidenceTimeout               = "timeout"
	nodeEvidenceProcessScanIncomplete = "process-scan-incomplete"
)

var nodeWorktreeEvidenceCodes = map[string]bool{
	"": true, nodeEvidenceLockUnreadable: true, nodeEvidenceStatusUnreadable: true, nodeEvidenceBaseUnreadable: true,
	nodeEvidenceUpstreamUnreadable: true, nodeEvidenceMtimeUnreadable: true, nodeEvidenceHeadChanged: true, nodeEvidenceTimeout: true,
	nodeEvidenceProcessScanIncomplete: true,
}

type nodeWorktreeEvidenceArgs struct {
	Base string `json:"base"`
}

type nodeWorktreeEvidence struct {
	Locked           bool     `json:"locked"`
	Modified         bool     `json:"modified"`
	Ignored          []string `json:"ignored"`
	IgnoredTruncated bool     `json:"ignored_truncated"`
	Merged           bool     `json:"merged"`
	Upstream         string   `json:"upstream"`
	UpstreamHead     string   `json:"upstream_head"`
	TouchedAt        int64    `json:"touched_at"`
	// Nil preserves an older node's missing field through the hub decoder.
	ProcessInUse *bool  `json:"process_in_use,omitempty"`
	Error        string `json:"error"`
}

// nodeWorktreeEvidenceArgFields holds the evidence object to exactly one
// non-null "base": the typed decoder alone would also take "Base".
func nodeWorktreeEvidenceArgFields(raw json.RawMessage) bool {
	var fields map[string]json.RawMessage
	return json.Unmarshal(raw, &fields) == nil && len(fields) == 1 && fields["base"] != nil && !isJSONNull(fields["base"])
}

// validNodeWorktreeInspectResult refuses evidence outside the documented shape.
func validNodeWorktreeInspectResult(result nodeWorktreeInspectResult) bool {
	evidence := result.Evidence
	return evidence == nil || result.Worktree != nil && result.Check != "mismatch" &&
		evidence.Ignored != nil && nodeWorktreeEvidenceCodes[evidence.Error]
}

// errNodeGitIncomplete is a git that succeeded without reading everything.
var errNodeGitIncomplete = errors.New("git read was incomplete")

// nodeEvidenceGitRunner is the git runner of a request that asks for evidence:
// every call takes no optional lock, so none writes the index.
func (client *HubClient) nodeEvidenceGitRunner() relayCommandRunner {
	run := client.nodeGit
	if run == nil {
		run = defaultNodeEvidenceCommandRunner()
	}
	return func(ctx context.Context, args ...string) ([]byte, error) {
		return run(ctx, append([]string{"--no-optional-locks"}, args...)...)
	}
}

// defaultNodeEvidenceCommandRunner fails a git that exits 0 after reporting
// that it skipped something: status leaves an unreadable directory out of its
// answer, which would read as clean. The text itself is dropped. A partial
// clone cannot fetch a missing object: no transport is allowed, which also
// holds for a git too old to read GIT_NO_LAZY_FETCH.
func defaultNodeEvidenceCommandRunner() relayCommandRunner {
	return func(ctx context.Context, args ...string) ([]byte, error) {
		cmd := nodeGitCommand(ctx, args...)
		cmd.Env = append(cmd.Env, "GIT_NO_LAZY_FETCH=1", "GIT_ALLOW_PROTOCOL=")
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if errors.Is(err, exec.ErrWaitDelay) && cmd.ProcessState != nil && cmd.ProcessState.Success() {
			err = nil
		}
		if err == nil && nodeGitSkippedSomething(stderr.String()) {
			err = errNodeGitIncomplete
		}
		return out, err
	}
}

func nodeGitSkippedSomething(stderr string) bool {
	for _, line := range strings.Split(stderr, "\n") {
		for _, prefix := range []string{"error: ", "warning: could not open directory", "warning: ignoring broken ref", "warning: ignoring ref with broken name"} {
			if strings.HasPrefix(line, prefix) {
				return true
			}
		}
	}
	return false
}

// nodeReadWorktreeEvidence reads tree's evidence against origin/<base> without
// changing the checkout or its refs. git must be a nodeEvidenceGitRunner.
func nodeReadWorktreeEvidence(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, base string, scan nodeWorktreeProcessScanner) *nodeWorktreeEvidence {
	ctx, cancel := context.WithTimeout(ctx, nodeWorktreeEvidenceBudget)
	defer cancel()
	evidence := &nodeWorktreeEvidence{Ignored: []string{}}
	// The first failure names the code; one that the budget caused is a timeout.
	fail := func(code string) {
		if evidence.Error != "" {
			return
		}
		if ctx.Err() != nil {
			code = nodeEvidenceTimeout
		}
		evidence.Error = code
	}

	if locked, ok := nodeEvidenceLocked(ctx, git, tree); ok {
		evidence.Locked = locked
	} else {
		fail(nodeEvidenceLockUnreadable)
	}
	if modified, ignored, ok := nodeEvidenceStatus(ctx, git, tree.Path); ok {
		evidence.Modified, evidence.Ignored = modified, ignored
	} else {
		fail(nodeEvidenceStatusUnreadable)
	}
	if merged, ok := nodeEvidenceMerged(ctx, git, tree, base); ok {
		evidence.Merged = merged
	} else {
		fail(nodeEvidenceBaseUnreadable)
	}
	if upstream, head, ok := nodeEvidenceUpstream(ctx, git, tree.Path); ok {
		evidence.Upstream, evidence.UpstreamHead = upstream, head
	} else {
		fail(nodeEvidenceUpstreamUnreadable)
	}
	if touched, ok := nodeEvidenceTouchedAt(ctx, git, tree.Path); ok {
		evidence.TouchedAt = touched
	} else {
		fail(nodeEvidenceMtimeUnreadable)
	}
	inUse, scanError := nodeWorktreeProcessEvidence(ctx, tree.Path, scan)
	evidence.ProcessInUse = &inUse
	if scanError != "" {
		fail(scanError)
	}
	// Last: the reads above describe the inspected commit only if HEAD held.
	if head, err := git(ctx, "-C", tree.Path, "rev-parse", "HEAD"); err != nil || strings.TrimSpace(string(head)) != tree.Head {
		fail(nodeEvidenceHeadChanged)
	}
	if ctx.Err() != nil {
		fail(nodeEvidenceTimeout)
	}
	return evidence
}

func nodeEvidenceLocked(ctx context.Context, git relayCommandRunner, tree *nodeWorktree) (locked, ok bool) {
	entries, err := nodeListWorktrees(ctx, git, tree.Common)
	if err != nil {
		return false, false
	}
	for _, entry := range entries {
		if nodeSamePath(entry.Path, tree.Path) {
			return entry.Locked, true
		}
	}
	return false, false
}

// nodeEvidenceStatus reads the tracked, untracked and ignored state of the
// checkout at path. The settings and flags override those under which status
// would not look at a file. The index is read first: where status could not
// answer, it does not run.
func nodeEvidenceStatus(ctx context.Context, git relayCommandRunner, path string) (modified bool, ignored []string, ok bool) {
	if !nodeEvidenceIndexComparable(ctx, git, path) {
		return false, nil, false
	}
	out, err := git(ctx, "-C", path, "-c", "core.fsmonitor=false", "-c", "core.fileMode=true",
		"status", "--porcelain", "--ignored", "--untracked-files=normal", "--ignore-submodules=none", "-z")
	if err != nil {
		return false, nil, false
	}
	ignored = []string{}
	records := strings.Split(string(out), "\x00")
	for i := 0; i < len(records); i++ {
		record := records[i]
		if record == "" {
			continue
		}
		if len(record) < 4 {
			return false, nil, false
		}
		if name, found := strings.CutPrefix(record, "!! "); found {
			// JSON cannot carry a name that is not UTF-8 as git printed it.
			if !utf8.ValidString(name) {
				return false, nil, false
			}
			ignored = append(ignored, name)
			continue
		}
		modified = true
		// A rename or copy is followed by its source path.
		if strings.ContainsAny(record[:2], "RC") {
			i++
		}
	}
	return modified, ignored, true
}

// nodeEvidenceIndexComparable reports whether status can answer for every entry
// of the index at path. It cannot for a file git was told not to compare, and
// submodules are not read: any gitlink makes the answer unknown.
func nodeEvidenceIndexComparable(ctx context.Context, git relayCommandRunner, path string) bool {
	out, err := git(ctx, "-C", path, "ls-files", "-v", "--stage", "-z")
	if err != nil {
		return false
	}
	for _, record := range strings.Split(string(out), "\x00") {
		if record == "" {
			continue
		}
		// "<tag> <mode> <object> <stage>\t<name>"
		meta, name, found := strings.Cut(record, "\t")
		fields := strings.Fields(meta)
		if !found || len(fields) != 4 {
			return false
		}
		tag, mode := fields[0], fields[1]
		// A lower-case tag is assume-unchanged; mode 160000 is a gitlink.
		if tag != strings.ToUpper(tag) || mode == "160000" {
			return false
		}
		// S is skip-worktree: normal for a file a sparse checkout left out, but
		// one that is there is not compared.
		if tag == "S" {
			if _, err := os.Lstat(filepath.Join(path, name)); !errors.Is(err, fs.ErrNotExist) {
				return false
			}
		}
	}
	return true
}

// nodeEvidenceMerged reports whether the inspected commit is in the local
// origin/<base>. show-ref takes the exact ref name, so no branch or tag of the
// same spelling can stand in for a missing one.
func nodeEvidenceMerged(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, base string) (merged, ok bool) {
	out, err := git(ctx, "-C", tree.Path, "show-ref", "--verify", "--hash", "refs/remotes/origin/"+base)
	tip := strings.TrimSpace(string(out))
	// The id is 40 or 64 digits, by the repository's object format.
	if err != nil || tip == "" {
		return false, false
	}
	_, err = git(ctx, "-C", tree.Path, "merge-base", "--is-ancestor", tree.Head, tip)
	if err == nil {
		return true, true
	}
	var exit *exec.ExitError
	return false, errors.As(err, &exit) && exit.ExitCode() == 1
}

// nodeEvidenceUpstream reads the branch's configured upstream and its local
// tip. It asks for the branch itself, so a failed read is never "detached".
func nodeEvidenceUpstream(ctx context.Context, git relayCommandRunner, path string) (upstream, head string, ok bool) {
	out, err := git(ctx, "-C", path, "symbolic-ref", "--quiet", "HEAD")
	if err != nil {
		var exit *exec.ExitError
		return "", "", errors.As(err, &exit) && exit.ExitCode() == 1 // detached
	}
	upstream, ok = nodeEvidenceRefField(ctx, git, path, strings.TrimSpace(string(out)), "%(upstream)")
	if !ok || !strings.HasPrefix(upstream, "refs/remotes/") {
		return "", "", ok
	}
	head, ok = nodeEvidenceRefField(ctx, git, path, upstream, "%(objectname)")
	return upstream, head, ok
}

// nodeEvidenceRefField reads one field of exactly ref, "" when there is no
// such ref: a for-each-ref pattern also matches the refs below it.
func nodeEvidenceRefField(ctx context.Context, git relayCommandRunner, path, ref, field string) (string, bool) {
	out, err := git(ctx, "-C", path, "for-each-ref", "--format=%(refname) "+field, ref)
	if err != nil {
		return "", false
	}
	for _, line := range strings.Split(string(out), "\n") {
		if value, found := strings.CutPrefix(line, ref+" "); found {
			return value, true
		}
	}
	return "", true
}

// nodeEvidenceTouchedAt is the newest time a worktree's use wrote: the mtimes
// of the gitdir's index and HEAD and of the worktree root, and the time in the
// last entry of its logs/HEAD. All four must be readable.
func nodeEvidenceTouchedAt(ctx context.Context, git relayCommandRunner, path string) (int64, bool) {
	out, err := git(ctx, "-C", path, "rev-parse", "--path-format=absolute", "--absolute-git-dir")
	gitDir := strings.TrimSpace(string(out))
	if err != nil || !filepath.IsAbs(gitDir) {
		return 0, false
	}
	newest := int64(math.MinInt64)
	for _, name := range []string{filepath.Join(gitDir, "index"), filepath.Join(gitDir, "HEAD"), path} {
		info, err := os.Stat(name)
		if err != nil {
			return 0, false
		}
		newest = max(newest, info.ModTime().Unix())
	}
	logged, written, ok := nodeEvidenceReflogTime(gitDir)
	if !ok {
		return 0, false
	}
	if written {
		newest = max(newest, logged)
	}
	return newest, true
}

// nodeEvidenceReflogTail is the most of logs/HEAD that is read, from its end.
const nodeEvidenceReflogTail = 64 << 10

// nodeEvidenceReflogEntry is git's reflog line: old and new id, name, email,
// seconds and zone, then nothing or a tab and a message. It captures the
// seconds and does not look at the message.
var nodeEvidenceReflogEntry = regexp.MustCompile(`^(?:(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64}) ){2}[^<>]* <[^<>\t]*> ([0-9]+) [+-][0-9]{4}(?:\t|$)`)

// nodeEvidenceReflogTime is the time git wrote in the last entry of gitDir's
// logs/HEAD. The file's mtime is not used: git gc rewrites every linked
// worktree's logs/HEAD, even when it drops nothing. written is false for an
// empty file. ok is false when the last entry cannot be read; no earlier one
// stands in for it, as a time too old could let a worktree in use be removed.
func nodeEvidenceReflogTime(gitDir string) (seconds int64, written, ok bool) {
	logs, err := os.OpenRoot(filepath.Join(gitDir, "logs"))
	if err != nil {
		return 0, false, false
	}
	defer logs.Close()
	file, err := openNodeResultFile(logs, "HEAD") // a regular file only
	if err != nil {
		return 0, false, false
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return 0, false, false
	}
	if info.Size() == 0 {
		return 0, false, true
	}
	offset := max(info.Size()-nodeEvidenceReflogTail, 0)
	tail := make([]byte, info.Size()-offset)
	if _, err := file.ReadAt(tail, offset); err != nil {
		return 0, false, false
	}
	line, complete := bytes.CutSuffix(tail, []byte("\n"))
	start := bytes.LastIndexByte(line, '\n') + 1
	// With no newline before it in the tail of a longer file, the entry may
	// have begun before the tail.
	if !complete || start == 0 && offset > 0 {
		return 0, false, false
	}
	fields := nodeEvidenceReflogEntry.FindSubmatch(line[start:])
	if fields == nil {
		return 0, false, false
	}
	seconds, err = strconv.ParseInt(string(fields[1]), 10, 64)
	return seconds, true, err == nil
}

// nodeBoundWorktreeEvidence cuts the ignored list from its tail until the
// whole result fits the reply. It measures with json.Marshal, which escapes as
// the websocket write does and so is never shorter than the node's cap check.
func nodeBoundWorktreeEvidence(result nodeWorktreeInspectResult) {
	evidence := result.Evidence
	encoded, err := json.Marshal(result)
	if err != nil || len(encoded) <= nodeCommandMaxResultBytes {
		return
	}
	all := evidence.Ignored
	evidence.Ignored, evidence.IgnoredTruncated = []string{}, true
	encoded, _ = json.Marshal(result)
	size := len(encoded)
	for i, name := range all {
		entry, _ := json.Marshal(name)
		size += len(entry)
		if i > 0 {
			size++ // the comma
		}
		if size > nodeCommandMaxResultBytes {
			evidence.Ignored = all[:i]
			return
		}
	}
	evidence.Ignored = all
}
