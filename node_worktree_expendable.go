package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// worktree.remove `expendable` (docs/node-commands.md): the caller names the
// changed files that may go with a merged worktree.

const (
	nodeWorktreeExpendableMax = 32
	// nodeWorktreeRemovePathsMax bounds the files and changed lists of an
	// answer; their totals keep the whole count.
	nodeWorktreeRemovePathsMax = 200
)

var errNodeStatusRecord = errors.New("unexpected git status record")

// nodeExpendable reports whether a changed file, named relative to the worktree
// root, matches the caller's expendable globs. A glob is anchored as in
// nodeRegenerable, but unlike there a trailing slash covers the files below a
// matching directory.
func nodeExpendable(globs []string, name string) bool {
	segments := strings.Split(name, "/")
	for _, raw := range globs {
		glob := strings.Trim(raw, "/")
		if glob == "" {
			continue
		}
		anchored := strings.Contains(strings.TrimSuffix(raw, "/"), "/")
		// The candidates are the file itself, or each directory above it.
		first, last := len(segments), len(segments)
		if strings.HasSuffix(raw, "/") {
			first, last = 1, len(segments)-1
		}
		for end := first; end <= last; end++ {
			candidate := segments[end-1]
			if anchored {
				candidate = strings.Join(segments[:end], "/")
			}
			if ok, _ := path.Match(glob, candidate); ok {
				return true
			}
		}
	}
	return false
}

// nodeWorktreeChange is one path of a `git status --porcelain=v2` record.
type nodeWorktreeChange struct {
	path      string
	untracked bool
	// alwaysDirty marks what no glob covers: an unmerged path, a submodule, and
	// an untracked directory, which is a git repository of its own.
	alwaysDirty bool
}

// nodeWorktreeChanges lists every changed path of the checkout at dir file by
// file. A rename or copy gives both of its paths.
func nodeWorktreeChanges(ctx context.Context, git relayCommandRunner, dir string) ([]nodeWorktreeChange, error) {
	// --ignore-submodules=none: no configuration may hide a changed submodule.
	out, err := git(ctx, "-C", dir, "status", "--porcelain=v2", "-z", "--untracked-files=all", "--ignore-submodules=none")
	if err != nil {
		return nil, err
	}
	var changes []nodeWorktreeChange
	records := strings.Split(string(out), "\x00")
	for i := 0; i < len(records); i++ {
		record := records[i]
		if record == "" {
			continue
		}
		if name, found := strings.CutPrefix(record, "? "); found {
			changes = append(changes, nodeWorktreeChange{path: name, untracked: true, alwaysDirty: strings.HasSuffix(name, "/")})
			continue
		}
		// The fields of a record, its path last: ordinary, renamed, unmerged.
		count := map[byte]int{'1': 9, '2': 10, 'u': 11}[record[0]]
		fields := strings.SplitN(record, " ", count)
		if count == 0 || len(fields) != count {
			return nil, errNodeStatusRecord
		}
		change := nodeWorktreeChange{path: fields[count-1], alwaysDirty: record[0] == 'u' || strings.HasPrefix(fields[2], "S")}
		changes = append(changes, change)
		if record[0] == '2' {
			// The path it was renamed or copied from is the next record.
			if i++; i >= len(records) || records[i] == "" {
				return nil, errNodeStatusRecord
			}
			change.path = records[i]
			changes = append(changes, change)
		}
	}
	return changes, nil
}

// nodeDisposableFile reports whether an untracked path is one of the caller's
// disposable files at the worktree root.
func nodeDisposableFile(dir, name string, disposable []string) bool {
	if strings.Contains(name, "/") || !slices.Contains(disposable, name) {
		return false
	}
	info, err := os.Lstat(filepath.Join(dir, name))
	return err == nil && !info.IsDir()
}

// nodeWorktreeCleanliness is what one look at a checkout found.
type nodeWorktreeCleanliness struct {
	checkout      *os.File // snapshot/leftovers directory pinned before the first look
	local         []string // untracked and intent-to-add paths for a snapshot
	saved         []nodeSavedFile
	leftoversTree string
	leftoversJob  string
	clean         bool
	disposable    []string // disposable root files that are present
	// The path lists are sorted.
	changed    []string // every changed path; never nil then
	expended   []string // changes that require removal in holding
	unexpected []string // changed paths that nothing covers
}

// nodeWorktreeCheckClean looks at the checkout for a removal. Both looks, the
// one in place and the one on the held checkout, judge by it.
func nodeWorktreeCheckClean(ctx context.Context, git relayCommandRunner, dir string, args nodeWorktreeRemoveArgs) (nodeWorktreeCleanliness, error) {
	if args.Expendable == nil {
		clean, disposable, err := nodeWorktreeRemovalCleanliness(ctx, git, dir, args.Disposable)
		return nodeWorktreeCleanliness{clean: clean, disposable: disposable}, err
	}
	changes, err := nodeWorktreeChanges(ctx, git, dir)
	if err != nil {
		return nodeWorktreeCleanliness{}, err
	}
	found := nodeWorktreeCleanliness{changed: []string{}}
	for _, change := range changes {
		found.changed = append(found.changed, change.path)
		switch {
		case change.alwaysDirty:
			found.unexpected = append(found.unexpected, change.path)
		case change.untracked && nodeDisposableFile(dir, change.path, args.Disposable):
			found.disposable = append(found.disposable, change.path)
		case nodeExpendable(args.Expendable, change.path):
			found.expended = append(found.expended, change.path)
		default:
			found.unexpected = append(found.unexpected, change.path)
		}
	}
	for _, list := range []*[]string{&found.changed, &found.disposable, &found.expended, &found.unexpected} {
		slices.Sort(*list)
		*list = slices.Compact(*list)
	}
	found.clean = len(found.unexpected) == 0
	return found, nil
}

// nodeWorktreeDirtyResult is the dirty refusal. With expendable sent it names
// the paths that were not expendable.
func nodeWorktreeDirtyResult(args nodeWorktreeRemoveArgs, paths []string) nodeWorktreeRemoveResult {
	result := nodeWorktreeRemoveResult{Outcome: nodeOutcomeDirty}
	if args.Expendable != nil || args.Snapshot != nil {
		total := len(paths)
		result.FilesTotal = &total
		result.Files = nodeBoundRemovePaths(result, paths)
	}
	return result
}

// nodeReportChanged adds changed and changed_total to a removed answer. A nil
// list means expendable was not sent, and the answer stays as it is.
func nodeReportChanged(result *nodeWorktreeRemoveResult, changed []string) {
	if changed == nil || result.Outcome != nodeRemoveRemoved {
		return
	}
	total := len(changed)
	result.ChangedTotal = &total
	result.Changed = nodeBoundRemovePaths(*result, changed)
}

// validNodeWorktreeRemovePaths holds the lists of an expendable answer to their
// shape: changed with its total on removed, files_total on dirty, each list
// within its bound and no longer than its total.
func validNodeWorktreeRemovePaths(result nodeWorktreeRemoveResult) bool {
	within := func(list []string, total *int) bool {
		return len(list) <= nodeWorktreeRemovePathsMax && *total >= len(list)
	}
	if (result.Changed == nil) != (result.ChangedTotal == nil) {
		return false
	}
	if result.Changed != nil && (result.Outcome != nodeRemoveRemoved || !within(result.Changed, result.ChangedTotal)) {
		return false
	}
	return result.FilesTotal == nil || (result.Outcome == nodeOutcomeDirty || result.Outcome == nodeRemoveSnapshotMismatch || result.Outcome == nodeRemoveUntrackedUnsaved || result.Outcome == nodeRemoveLeftoversUnsaved) && within(result.Files, result.FilesTotal)
}

// nodeBoundRemovePaths cuts paths to the list bound, and further until they fit
// the reply beside the rest of result: a removal that happened must not answer
// result_too_large. It measures with json.Marshal, which escapes as the
// websocket write does.
func nodeBoundRemovePaths(result nodeWorktreeRemoveResult, paths []string) []string {
	encoded, _ := json.Marshal(result)
	size := len(encoded) + len(`,"changed":[]`)
	for i, name := range paths {
		entry, _ := json.Marshal(name)
		size += len(entry) + 1 // the comma
		if i == nodeWorktreeRemovePathsMax || size > nodeCommandMaxResultBytes {
			return paths[:i]
		}
	}
	return paths
}
