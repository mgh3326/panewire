package panewire

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
)

const (
	nodeRemoveSnapshotUnavailable = "snapshot-unavailable"
	nodeRemoveSnapshotMismatch    = "snapshot-mismatch"
	nodeRemoveUntrackedUnsaved    = "untracked-unsaved"
)

type nodeRemoveSnapshot struct {
	Commit string `json:"commit"`
	Ref    string `json:"ref"`
	Job    string `json:"job"`
	Task   int64  `json:"task"`
}

func (s nodeRemoveSnapshot) valid() bool {
	if !nodeShaPattern.MatchString(s.Commit) || strings.ToLower(s.Commit) != s.Commit || !validNodeJobName(s.Job) || s.Task <= 0 {
		return false
	}
	pull, full := strings.CutPrefix(s.Ref, "refs/")
	return validHandoverFetchRef(s.Ref) && s.Ref == handoverSnapshotRef(s.Job, s.Commit) ||
		full && strings.HasPrefix(pull, "pull/") && validNodeFetchRef(pull)
}

func (s nodeRemoveSnapshot) log(result nodeWorktreeRemoveResult, code string) {
	outcome := result.Outcome
	if code != "" {
		outcome = code
	}
	attrs := []any{"job", s.Job, "task", s.Task, "commit", s.Commit, "outcome", outcome}
	switch {
	case result.Reason != "":
		attrs = append(attrs, "reason", result.Reason)
	case result.SavedTotal > 0:
		attrs = append(attrs, "saved_total", result.SavedTotal, "saved_document", result.SavedDocument)
	case result.reason != "":
		attrs = append(attrs, "reason", result.reason)
	case result.FilesTotal != nil:
		attrs = append(attrs, "files_total", *result.FilesTotal)
	case len(result.Files) > 0:
		attrs = append(attrs, "files", len(result.Files))
	case outcome != nodeRemoveRemoved:
		attrs = append(attrs, "reason", outcome)
	}
	slog.Info("worktree.remove snapshot", attrs...)
}

// The advertised tip, not a cached ref or a local object, is the witness.
// An empty refmap also disables origin's configured tracking updates.
func (s nodeRemoveSnapshot) proven(ctx context.Context, git relayCommandRunner, dir, head string) bool {
	run := func(args ...string) (string, error) {
		out, err := git(ctx, append([]string{"-C", dir, "--no-replace-objects"}, args...)...)
		return strings.TrimSuffix(string(out), "\n"), err
	}
	advertised, err := run("ls-remote", "--exit-code", "--refs", "origin", s.Ref)
	tip, ref, found := strings.Cut(advertised, "\t")
	if err != nil || !found || ref != s.Ref || !nodeShaPattern.MatchString(tip) {
		return false
	}
	if _, err := run("fetch", "--no-tags", "--no-write-fetch-head", "--refmap=", "--no-recurse-submodules", "origin", s.Ref); err != nil {
		return false
	}
	if strings.HasPrefix(s.Ref, "refs/pull/") {
		if _, err := run("merge-base", "--is-ancestor", s.Commit, tip); err != nil {
			return false
		}
	} else if tip != s.Commit {
		return false
	}
	parents, err := run("rev-list", "--parents", "-1", s.Commit, "--")
	return err == nil && parents == s.Commit+" "+head
}

func nodeWorktreeRemovalLook(ctx context.Context, git relayCommandRunner, dir string, args nodeWorktreeRemoveArgs, held bool) (nodeWorktreeCleanliness, nodeWorktreeRemoveResult) {
	if args.Snapshot != nil {
		return nodeWorktreeSnapshotLook(ctx, git, dir, args.Snapshot.Commit, args.ExpectHead, held)
	}
	found, err := nodeWorktreeCheckClean(ctx, git, dir, args)
	if err != nil {
		return found, nodeWorktreeRemoveResult{Outcome: nodeRemoveStatusCheckFailed}
	}
	if !found.clean {
		return found, nodeWorktreeDirtyResult(args, found.unexpected)
	}
	return found, nodeWorktreeRemoveResult{}
}

func nodeSnapshotFiles(outcome string, paths []string) nodeWorktreeRemoveResult {
	slices.Sort(paths)
	paths = slices.Compact(paths)
	total := len(paths)
	result := nodeWorktreeRemoveResult{Outcome: outcome, FilesTotal: &total}
	result.Files = nodeBoundRemovePaths(result, paths)
	return result
}

func nodeWorktreeSnapshotLook(ctx context.Context, git relayCommandRunner, dir, commit, head string, held bool) (nodeWorktreeCleanliness, nodeWorktreeRemoveResult) {
	var found nodeWorktreeCleanliness
	failed := nodeWorktreeRemoveResult{Outcome: nodeRemoveStatusCheckFailed}
	diff := []string{"diff", "--no-ext-diff", "--ignore-submodules=none", "--no-renames", "--name-only", "-z", commit}
	if held {
		// Rebuild from HEAD with a fresh index. The real index may hide an
		// edit under assume-unchanged or contain an older staged version.
		tree, err := handoverSnapshotTree(ctx, dir, "", strings.ToLower(head))
		var refusal handoverRefusal
		if errors.As(err, &refusal) {
			return found, nodeWorktreeRemoveResult{Outcome: nodeRemoveSnapshotMismatch, reason: refusal.reason}
		}
		if err != nil {
			return found, failed
		}
		diff = append(diff, tree)
	}
	out, err := git(ctx, append([]string{"-C", dir, "--no-replace-objects"}, diff...)...)
	if err != nil {
		return found, failed
	}
	local, err := handoverSnapshotLocalOnly(ctx, dir)
	if err != nil {
		return found, failed
	}
	deferToHeld := make(map[string]bool, len(local))
	for _, name := range local {
		deferToHeld[name] = true
	}
	// An assume-unchanged file can still match the snapshot even though
	// diff reports the older index blob. Let the held tree decide it.
	if !held && len(out) > 0 {
		flags, err := git(ctx, "-C", dir, "ls-files", "-v", "-z")
		if err != nil {
			return found, failed
		}
		for _, entry := range handoverNULs(string(flags)) {
			if len(entry) > 2 && entry[0] >= 'a' && entry[0] <= 'z' && entry[1] == ' ' {
				deferToHeld[entry[2:]] = true
			}
		}
	}
	var mismatch []string
	for _, name := range handoverNULs(string(out)) {
		// Intent-to-add is visible in a worktree diff but absent from
		// the snapshot builder's tree. Judge it with the other local files.
		if !held && deferToHeld[name] {
			continue
		}
		mismatch = append(mismatch, name)
	}
	if len(mismatch) > 0 {
		return found, nodeSnapshotFiles(nodeRemoveSnapshotMismatch, mismatch)
	}
	changes, err := nodeWorktreeChanges(ctx, git, dir)
	if err != nil {
		return found, failed
	}
	// Status also identifies nested repositories and the changed tracked
	// paths that bar the in-place fallback. Only holding can approve edits.
	unsaved := local
	for _, change := range changes {
		if change.untracked {
			unsaved = append(unsaved, change.path)
		} else {
			found.expended = append(found.expended, change.path)
		}
	}
	slices.Sort(unsaved)
	found.local = slices.Compact(unsaved)
	slices.Sort(found.expended)
	found.expended = slices.Compact(found.expended)
	found.clean = true
	return found, nodeWorktreeRemoveResult{}
}
