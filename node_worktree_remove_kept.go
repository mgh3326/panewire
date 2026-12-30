package panewire

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/mgh3326/panewire/internal/fleet"
)

// worktree.remove `leftovers.keep_commits` (docs/node-commands.md): before a
// checkout with commits that are not on GitHub is removed, give its HEAD a name
// of its own there.

// nodeKeptRefPrefix holds the kept commits. It is no branch, and no sweep of
// panewire reads or releases it.
const nodeKeptRefPrefix = "refs/panewire/kept/"

// nodeKeptPointerMaxBytes bounds a Git LFS pointer: git-lfs reads no larger
// blob as one.
const nodeKeptPointerMaxBytes = 1024

type nodeRemoveKeepCommits struct {
	Job string `json:"job"`
}

// nodeKeptRef is the name the commits of job up to head get.
func nodeKeptRef(job, head string) string { return nodeKeptRefPrefix + job + "/" + head }

// valid holds job to the rule of the hand-over snapshot: a job name that also
// makes a ref name.
func (k nodeRemoveKeepCommits) valid() bool {
	return validNodeJobName(k.Job) && validNodeRefName(nodeKeptRef(k.Job, strings.Repeat("0", 40)))
}

func validNodeKeptRef(ref string) bool {
	rest, found := strings.CutPrefix(ref, nodeKeptRefPrefix)
	job, head, both := strings.Cut(rest, "/")
	return found && both && (nodeRemoveKeepCommits{Job: job}).valid() && nodeShaPattern.MatchString(head)
}

// nodeKeptCommits is what one removal knows of its commits that are not on
// GitHub.
type nodeKeptCommits struct {
	ref     string   // the name asked for
	commits []string // oldest first; empty when HEAD is on GitHub
	exists  bool     // origin names exactly HEAD at ref
}

// answer is what a reply and the document carry: nothing until the ref exists.
func (k nodeKeptCommits) answer() (ref string, commits int) {
	if !k.exists {
		return "", 0
	}
	return k.ref, len(k.commits)
}

var errNodeKeptRefTaken = errors.New("kept ref names another commit")

// nodeKeptGit runs one git command in top without replace refs or grafts,
// which would hide commits and paths that a push still sends.
func nodeKeptGit(ctx context.Context, top, stdin string, args ...string) (string, error) {
	return nodeLeftoversGit(ctx, top, []string{"GIT_GRAFT_FILE=" + os.DevNull},
		strings.NewReader(stdin), append([]string{"--no-replace-objects"}, args...)...)
}

// nodeKeptRemoteRefs asks origin itself for its refs.
func nodeKeptRemoteRefs(ctx context.Context, top string, patterns ...string) (map[string]string, error) {
	out, err := nodeKeptGit(ctx, top, "", append([]string{"ls-remote", "origin"}, patterns...)...)
	if err != nil {
		return nil, err
	}
	refs := map[string]string{}
	for line := range strings.SplitSeq(out, "\n") {
		if line == "" {
			continue
		}
		oid, name, found := strings.Cut(line, "\t")
		if !found || !nodeShaPattern.MatchString(oid) {
			return nil, errors.New("unreadable ls-remote answer")
		}
		refs[name] = strings.ToLower(oid)
	}
	return refs, nil
}

// nodeKeptLook asks origin which commits of head GitHub does not have, and
// whether the name for them is taken. A commit is on GitHub when a ref that the
// documented restore fetches reaches it: a branch, a tag or the pull request's
// head. refs/panewire does not count: a clone does not fetch it, and the sweep
// deletes hand-over refs.
func nodeKeptLook(ctx context.Context, top, head string, pull int64, ref string) (nodeKeptCommits, error) {
	kept := nodeKeptCommits{ref: ref}
	refs, err := nodeKeptRemoteRefs(ctx, top)
	if err != nil {
		return kept, err
	}
	pullRef := "refs/pull/" + strconv.FormatInt(pull, 10) + "/head"
	if oid, found := refs[pullRef]; found {
		// Its commits may not be here: a merged branch is deleted.
		if _, err := nodeKeptGit(ctx, top, "", "cat-file", "-e", oid+"^{commit}"); err != nil {
			if _, err := nodeKeptGit(ctx, top, "", "fetch", "--no-tags", "--no-write-fetch-head", "--refmap=",
				"--no-recurse-submodules", "origin", pullRef); err != nil {
				return kept, err
			}
		}
	}
	var tips strings.Builder
	for name, oid := range refs {
		if name == pullRef || strings.HasPrefix(name, "refs/heads/") || strings.HasPrefix(name, "refs/tags/") {
			tips.WriteString(oid + "^{commit}\n")
		}
	}
	// A tip that is not here cannot exclude anything.
	known, err := nodeKeptGit(ctx, top, tips.String(), "cat-file", "--batch-check=%(objectname) %(objecttype)")
	if err != nil {
		return kept, err
	}
	revisions := []string{head}
	for line := range strings.SplitSeq(known, "\n") {
		if oid, kind, _ := strings.Cut(line, " "); kind == "commit" {
			revisions = append(revisions, "^"+oid)
		}
	}
	out, err := nodeKeptGit(ctx, top, strings.Join(revisions, "\n")+"\n", "rev-list", "--reverse", "--topo-order", "--stdin")
	if err != nil {
		return kept, err
	}
	kept.commits = strings.Fields(out)
	if len(kept.commits) == 0 {
		return kept, nil
	}
	if oid, found := refs[ref]; found {
		if oid != head {
			return kept, errNodeKeptRefTaken
		}
		kept.exists = true
	}
	return kept, nil
}

// nodeKeptCheck refuses, over each commit and against each of its parents, a
// credential name and a Git LFS pointer: a push without hooks sends no LFS
// object. It also refuses a commit that holds a NUL byte: git shows it only up
// to there, and a push sends all of it. It returns, per commit, the paths to
// write as text in the patch.
func nodeKeptCheck(ctx context.Context, top string, commits []string) (map[string][]string, error) {
	text := map[string][]string{}
	blobs := map[string][]string{} // blob → the paths it was added or changed at
	var credentials []string
	for _, commit := range commits {
		object, err := nodeKeptGit(ctx, top, "", "cat-file", "commit", commit)
		if err != nil {
			return nil, err
		}
		if strings.ContainsRune(object, 0) {
			return nil, errors.New("commit holds a NUL byte")
		}
		out, err := nodeKeptGit(ctx, top, "", "diff-tree", "-r", "-m", "--root", "--no-commit-id",
			"--raw", "--numstat", "-z", "--full-index", "--no-renames", "--no-ext-diff", "--no-textconv",
			"--ignore-submodules=none", commit)
		if err != nil {
			return nil, err
		}
		items := handoverNULs(out)
		for i := 0; i+1 < len(items); i++ {
			// ":mode mode old new status", then the path.
			fields := strings.Fields(items[i])
			if !strings.HasPrefix(items[i], ":") || len(fields) != 5 {
				continue
			}
			i++
			if fields[4] == "D" {
				continue
			}
			name := items[i]
			if nodeCredentialName(filepath.Base(name)) {
				credentials = append(credentials, name)
			}
			if strings.HasPrefix(fields[1], "100") {
				blobs[fields[3]] = append(blobs[fields[3]], name)
			}
		}
		paths, err := nodeLeftoversBinaryWithoutNUL(ctx, top, out)
		if err != nil {
			return nil, err
		}
		if len(paths) > 0 {
			text[commit] = paths
		}
	}
	if len(credentials) > 0 {
		return nil, nodeLeftoversRefuse("credential_name", credentials)
	}
	pointers, err := nodeKeptPointers(ctx, top, blobs)
	if err != nil {
		return nil, err
	}
	return text, nodeLeftoversRefuse("filtered", pointers)
}

// nodeKeptPointers lists the paths of the blobs that are Git LFS pointers.
func nodeKeptPointers(ctx context.Context, top string, blobs map[string][]string) ([]string, error) {
	if len(blobs) == 0 {
		return nil, nil
	}
	var all strings.Builder
	for oid := range blobs {
		all.WriteString(oid + "\n")
	}
	sizes, err := nodeKeptGit(ctx, top, all.String(), "cat-file", "--batch-check=%(objectname) %(objectsize)")
	if err != nil {
		return nil, err
	}
	var small strings.Builder
	for line := range strings.SplitSeq(strings.TrimSuffix(sizes, "\n"), "\n") {
		oid, value, _ := strings.Cut(line, " ")
		size, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("unreadable blob size: %w", err)
		}
		if size < nodeKeptPointerMaxBytes {
			small.WriteString(oid + "\n")
		}
	}
	if small.Len() == 0 {
		return nil, nil
	}
	contents, err := nodeKeptGit(ctx, top, small.String(), "cat-file", "--batch")
	if err != nil {
		return nil, err
	}
	var paths []string
	reader := bufio.NewReader(strings.NewReader(contents))
	for {
		header, err := reader.ReadString('\n')
		if errors.Is(err, io.EOF) && header == "" {
			return paths, nil
		}
		fields := strings.Fields(header)
		if err != nil || len(fields) != 3 {
			return nil, errors.New("unreadable blob listing")
		}
		size, err := strconv.Atoi(fields[2])
		if err != nil || size < 0 || size >= nodeKeptPointerMaxBytes {
			return nil, errors.New("unreadable blob listing")
		}
		body := make([]byte, size+1) // and the newline after it
		if _, err := io.ReadFull(reader, body); err != nil {
			return nil, err
		}
		if nodeKeptPointer(string(body[:size])) {
			paths = append(paths, blobs[fields[0]]...)
		}
	}
}

// nodeKeptPointer reports whether git-lfs would read content as a pointer.
func nodeKeptPointer(content string) bool {
	line, _, _ := strings.Cut(strings.TrimSpace(content), "\n")
	switch strings.TrimSpace(line) {
	case "version https://git-lfs.github.com/spec/v1", "version https://hawser.github.com/spec/v1", "version http://git-media.io/v/2":
		return true
	}
	return false
}

// nodeKeptPatch is the commits as one text: each with its message and headers
// and a full binary patch against each parent. As in nodeLeftoversDiff it
// starts with the constant text, and text names the paths that only an
// attribute or a setting makes binary, which are written as text.
func nodeKeptPatch(ctx context.Context, top string, commits []string, text map[string][]string) ([]byte, error) {
	patch := bytes.NewBufferString(nodeLeftoversPreamble)
	for _, commit := range commits {
		render := func(flags, paths []string) error {
			// diff-tree takes each commit as given: a log limited to paths would
			// drop merges from the history it walks.
			args := []string{"--no-literal-pathspecs", "--no-replace-objects",
				"diff-tree", "-p", "-r", "-m", "--root", "--pretty=raw", "--encoding=UTF-8", "--binary", "--full-index", "--no-renames",
				"--no-ext-diff", "--no-textconv", "--no-color", "--unified=3", "--src-prefix=a/", "--dst-prefix=b/",
				"--ignore-submodules=none"}
			args = append(append(append(args, flags...), commit, "--"), paths...)
			return nodeKeptStream(ctx, top, patch, args...)
		}
		var others, forced []string
		for _, name := range text[commit] {
			others = append(others, ":(top,exclude,literal)"+name)
			forced = append(forced, ":(top,literal)"+name)
		}
		// --always keeps the message of a commit that changes nothing.
		if err := render([]string{"--always"}, others); err != nil {
			return nil, err
		}
		if len(forced) > 0 {
			if err := render([]string{"--text"}, forced); err != nil {
				return nil, err
			}
		}
	}
	return patch.Bytes(), nil
}

// nodeKeptStream appends the output of one git command to patch, and stops git
// once patch would pass the limit.
func nodeKeptStream(ctx context.Context, top string, patch *bytes.Buffer, args ...string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := handoverSnapshotGitCommand(ctx, top, []string{"GIT_GRAFT_FILE=" + os.DevNull}, args...)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	// A helper of git that keeps the pipe open cannot keep the read going.
	defer context.AfterFunc(ctx, func() { out.Close() })()
	_, err = io.Copy(patch, io.LimitReader(out, int64(nodeLeftoversMaxPatchBytes-patch.Len())+1))
	if err == nil && patch.Len() > nodeLeftoversMaxPatchBytes {
		err = errLeftoversTooLarge
	}
	if err != nil {
		cancel() // the rest is not wanted
		_ = cmd.Wait()
		return err
	}
	return cmd.Wait()
}

// nodeKeptPush creates kept.ref at head on origin, unless it is there already,
// and takes it for done only when origin then names exactly head. It sends no
// other ref, runs no hook and forces nothing.
func nodeKeptPush(ctx context.Context, top, head string, kept *nodeKeptCommits) error {
	if kept.exists {
		return nil
	}
	if _, err := nodeKeptGit(ctx, top, "", "-c", "core.hooksPath="+os.DevNull, "-c", "push.recurseSubmodules=no",
		"push", "--no-verify", "--no-follow-tags", "--recurse-submodules=no", "--no-signed", "origin", head+":"+kept.ref); err != nil {
		return err
	}
	refs, err := nodeKeptRemoteRefs(ctx, top, kept.ref)
	if err != nil {
		return err
	}
	if refs[kept.ref] != head {
		return errors.New("kept ref does not name HEAD after the push")
	}
	kept.exists = true
	return nil
}

// nodeSaveCommits sends the commits to hk, whose guard reads them, and only then
// pushes them. It returns the refusal reason, or "".
func (c *HubClient) nodeSaveCommits(ctx context.Context, evidence *fleet.TaskEvidence, top, head string, task int64, kept *nodeKeptCommits, text map[string][]string) string {
	patch, err := nodeKeptPatch(ctx, top, kept.commits, text)
	if errors.Is(err, errLeftoversTooLarge) {
		return "too_large"
	}
	if err != nil {
		return "save_failed"
	}
	uploadCtx, cancel := context.WithTimeout(ctx, c.leftoversSaveBudget())
	defer cancel()
	if err := evidence.PutTaskAttachment(uploadCtx, task, "leftovers-commits.patch", "text/plain", patch, releaseArtifactBodyDigest(patch)); err != nil {
		return nodeHKSaveErrorReason(err)
	}
	if uploadCtx.Err() != nil {
		return "save_failed"
	}
	if err := nodeKeptPush(ctx, top, head, kept); err != nil {
		if ctx.Err() != nil {
			return "save_failed"
		}
		return "commits_unsaved"
	}
	return ""
}
