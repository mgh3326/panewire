package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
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
	nodeEvidenceLockUnreadable     = "lock-unreadable"
	nodeEvidenceStatusUnreadable   = "status-unreadable"
	nodeEvidenceBaseUnreadable     = "base-unreadable"
	nodeEvidenceUpstreamUnreadable = "upstream-unreadable"
	nodeEvidenceMtimeUnreadable    = "mtime-unreadable"
	nodeEvidenceHeadChanged        = "head-changed"
	nodeEvidenceTimeout            = "timeout"
)

var nodeWorktreeEvidenceCodes = map[string]bool{
	"": true, nodeEvidenceLockUnreadable: true, nodeEvidenceStatusUnreadable: true, nodeEvidenceBaseUnreadable: true,
	nodeEvidenceUpstreamUnreadable: true, nodeEvidenceMtimeUnreadable: true, nodeEvidenceHeadChanged: true, nodeEvidenceTimeout: true,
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
	Error            string   `json:"error"`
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
// every call takes no optional lock, so none writes the index, and a partial
// clone never fetches a missing object.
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
// answer, which would read as clean. The text itself is dropped.
func defaultNodeEvidenceCommandRunner() relayCommandRunner {
	return func(ctx context.Context, args ...string) ([]byte, error) {
		cmd := nodeGitCommand(ctx, args...)
		cmd.Env = append(cmd.Env, "GIT_NO_LAZY_FETCH=1")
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
func nodeReadWorktreeEvidence(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, base string) *nodeWorktreeEvidence {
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

// nodeEvidenceStatus reads the tracked, untracked and ignored state in one
// status. The flags override the settings that would hide a change. git runs a
// status of its own inside each submodule without these flags, so the two
// settings that hide changes there are also given with -c, which it inherits.
func nodeEvidenceStatus(ctx context.Context, git relayCommandRunner, path string) (modified bool, ignored []string, ok bool) {
	out, err := git(ctx, "-C", path, "-c", "status.showUntrackedFiles=normal", "-c", "diff.ignoreSubmodules=none",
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

// nodeEvidenceMerged reports whether the inspected commit is in the local
// origin/<base>. show-ref takes the exact ref name, so no branch or tag of the
// same spelling can stand in for a missing one.
func nodeEvidenceMerged(ctx context.Context, git relayCommandRunner, tree *nodeWorktree, base string) (merged, ok bool) {
	out, err := git(ctx, "-C", tree.Path, "show-ref", "--verify", "--hash", "refs/remotes/origin/"+base)
	tip := strings.TrimSpace(string(out))
	if err != nil || !nodeShaPattern.MatchString(tip) {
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

// nodeEvidenceTouchedAt is the newest mtime of the four paths a worktree's use
// writes. All four must be readable.
func nodeEvidenceTouchedAt(ctx context.Context, git relayCommandRunner, path string) (int64, bool) {
	out, err := git(ctx, "-C", path, "rev-parse", "--path-format=absolute", "--absolute-git-dir")
	gitDir := strings.TrimSpace(string(out))
	if err != nil || !filepath.IsAbs(gitDir) {
		return 0, false
	}
	var newest int64
	for _, name := range []string{filepath.Join(gitDir, "index"), filepath.Join(gitDir, "HEAD"), filepath.Join(gitDir, "logs", "HEAD"), path} {
		info, err := os.Stat(name)
		if err != nil {
			return 0, false
		}
		newest = max(newest, info.ModTime().Unix())
	}
	return newest, true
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
