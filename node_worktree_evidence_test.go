package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// evidenceFixture is a clone with one linked worktree on feat/x, merged into
// origin/main and tracking it. Nothing is ever fetched: the remote-tracking
// refs are written locally.
type evidenceFixture struct{ root, main, tree, head string }

const evidenceOrigin = "https://example.invalid/owner/name.git"

func newEvidenceFixture(t *testing.T, initArgs ...string) evidenceFixture {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	isolateGitRepositoryEnv(t)
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := evidenceFixture{root: root, main: filepath.Join(root, "main"), tree: filepath.Join(root, "tree")}
	if err := os.Mkdir(f.main, 0700); err != nil {
		t.Fatal(err)
	}
	nodeGit(t, f.main, append([]string{"init", "-q"}, initArgs...)...)
	writeEvidenceFile(t, filepath.Join(f.main, ".gitignore"), "*.log\nbuild/\n")
	writeEvidenceFile(t, filepath.Join(f.main, "tracked"), "base\n")
	writeEvidenceFile(t, filepath.Join(f.main, "!! odd"), "a name that looks like an ignored record\n")
	nodeGit(t, f.main, "add", "-A")
	nodeGit(t, f.main, "commit", "-q", "-m", "base")
	nodeGit(t, f.main, "remote", "add", "origin", evidenceOrigin)
	nodeGit(t, f.main, "update-ref", "refs/remotes/origin/main", "HEAD")
	nodeGit(t, f.main, "worktree", "add", "-q", "-b", "feat/x", f.tree)
	nodeGit(t, f.tree, "branch", "-q", "--set-upstream-to=origin/main")
	f.head = nodeGit(t, f.tree, "rev-parse", "HEAD")
	return f
}

func writeEvidenceFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

// commit adds an empty commit to the worktree and returns it.
func (f evidenceFixture) commit(t *testing.T) string {
	t.Helper()
	nodeGit(t, f.tree, "commit", "-q", "--allow-empty", "-m", "more")
	return nodeGit(t, f.tree, "rev-parse", "HEAD")
}

// addSubmodules commits a submodule mod, which has its own submodule leaf, into
// the worktree and moves origin/main to that commit, so the tree is clean and
// merged.
func (f evidenceFixture) addSubmodules(t *testing.T, want *nodeWorktreeEvidence) {
	t.Helper()
	leaf, mod := filepath.Join(f.root, "leaf"), filepath.Join(f.root, "mod")
	for _, repo := range []string{leaf, mod} {
		if err := os.Mkdir(repo, 0700); err != nil {
			t.Fatal(err)
		}
		nodeGit(t, repo, "init", "-q")
		nodeGit(t, repo, "commit", "-q", "--allow-empty", "-m", "base")
	}
	const local = "protocol.file.allow=always"
	nodeGit(t, mod, "-c", local, "submodule", "--quiet", "add", leaf, "leaf")
	nodeGit(t, mod, "commit", "-q", "-m", "leaf")
	nodeGit(t, f.tree, "-c", local, "submodule", "--quiet", "add", mod, "mod")
	nodeGit(t, f.tree, "-c", local, "submodule", "--quiet", "update", "--init", "--recursive")
	nodeGit(t, f.tree, "commit", "-q", "-m", "mod")
	head := nodeGit(t, f.tree, "rev-parse", "HEAD")
	nodeGit(t, f.main, "update-ref", "refs/remotes/origin/main", head)
	want.UpstreamHead = head
}

func setGlobalGitConfig(t *testing.T, body string) {
	t.Helper()
	config := filepath.Join(t.TempDir(), "gitconfig")
	writeEvidenceFile(t, config, body)
	t.Setenv("GIT_CONFIG_GLOBAL", config)
}

// clean is the evidence of the untouched fixture, without touched_at.
func (f evidenceFixture) clean() nodeWorktreeEvidence {
	return nodeWorktreeEvidence{Ignored: []string{}, Merged: true, Upstream: "refs/remotes/origin/main", UpstreamHead: f.head}
}

// inspectWith runs worktree.inspect and returns the reply as the node encodes
// it and as the hub's strict decoder reads it.
func inspectWith(t *testing.T, ctx context.Context, client *HubClient, args map[string]any) ([]byte, nodeWorktreeInspectResult) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	result, code := client.runNodeCommand(ctx, nodeCommandWorktreeInspect, raw)
	if code != "" {
		t.Fatalf("code=%s", code)
	}
	encoded, err := marshalNodeCommandJSON(result)
	if err != nil {
		t.Fatal(err)
	}
	canonical, valid := canonicalNodeCommandResult(nodeCommandWorktreeInspect, encoded)
	if !valid || string(canonical) != string(encoded) {
		t.Fatalf("the hub's decoder does not carry the reply: valid=%t\nnode %s\nhub  %s", valid, encoded, canonical)
	}
	var decoded nodeWorktreeInspectResult
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	return encoded, decoded
}

func (f evidenceFixture) evidence(t *testing.T, client *HubClient, base string) nodeWorktreeEvidence {
	t.Helper()
	_, result := inspectWith(t, t.Context(), client, map[string]any{"cwd": f.tree, "evidence": map[string]any{"base": base}})
	if result.Evidence == nil {
		t.Fatalf("no evidence: %+v", result)
	}
	return *result.Evidence
}

func TestNodeWorktreeEvidenceCleanMerged(t *testing.T) {
	f := newEvidenceFixture(t)
	writeEvidenceFile(t, filepath.Join(f.tree, "debug.log"), "x\n")
	writeEvidenceFile(t, filepath.Join(f.tree, "build", "deep", "out.bin"), "x\n")
	writeEvidenceFile(t, filepath.Join(f.tree, "build", "other.bin"), "x\n")

	before := time.Now().Add(-time.Minute).Unix()
	got := f.evidence(t, &HubClient{}, "main")
	if got.TouchedAt < before {
		t.Fatalf("touched_at=%d, fixture made after %d", got.TouchedAt, before)
	}
	got.TouchedAt = 0
	want := f.clean()
	want.Ignored = []string{"build/", "debug.log"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("evidence=%+v, want %+v", got, want)
	}
}

func TestNodeWorktreeEvidenceStates(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arrange changes the fixture and the expected evidence with it.
		arrange func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence)
	}{
		{"tracked change", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			writeEvidenceFile(t, filepath.Join(f.tree, "tracked"), "changed\n")
			want.Modified = true
		}},
		{"staged rename", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			// The source path follows the record and is not read as one.
			nodeGit(t, f.tree, "mv", "!! odd", "renamed")
			want.Modified = true
		}},
		{"untracked file the config hides", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.main, "config", "status.showUntrackedFiles", "no")
			writeEvidenceFile(t, filepath.Join(f.tree, "new"), "x\n")
			want.Modified = true
		}},
		{"clean submodules", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
		}},
		{"untracked file in a submodule the global config hides", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			writeEvidenceFile(t, filepath.Join(f.tree, "mod", "new"), "x\n")
			setGlobalGitConfig(t, "[status]\n\tshowUntrackedFiles = no\n")
			want.Modified = true
		}},
		{"untracked file in a submodule its own config hides", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			writeEvidenceFile(t, filepath.Join(f.tree, "mod", "new"), "x\n")
			nodeGit(t, filepath.Join(f.tree, "mod"), "config", "status.showUntrackedFiles", "no")
			want.Modified = true
		}},
		{"untracked file in a nested submodule the config hides", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			writeEvidenceFile(t, filepath.Join(f.tree, "mod", "leaf", "new"), "x\n")
			setGlobalGitConfig(t, "[diff]\n\tignoreSubmodules = all\n")
			want.Modified = true
		}},
		{"assume-unchanged edit", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.tree, "update-index", "--assume-unchanged", "tracked")
			writeEvidenceFile(t, filepath.Join(f.tree, "tracked"), "changed\n")
			want.Error = nodeEvidenceStatusUnreadable
		}},
		{"skip-worktree edit", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.tree, "update-index", "--skip-worktree", "tracked")
			writeEvidenceFile(t, filepath.Join(f.tree, "tracked"), "changed\n")
			want.Error = nodeEvidenceStatusUnreadable
		}},
		{"sparse checkout", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.tree, "sparse-checkout", "set", "--no-cone", "/*", "!/tracked")
			if _, err := os.Lstat(filepath.Join(f.tree, "tracked")); err == nil {
				t.Fatal("the sparse checkout kept the excluded file")
			}
		}},
		{"mode change the config hides", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.main, "config", "core.fileMode", "false")
			if err := os.Chmod(filepath.Join(f.tree, "tracked"), 0700); err != nil {
				t.Fatal(err)
			}
			want.Modified = true
		}},
		{"edit an fsmonitor does not report", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			hook := filepath.Join(f.root, "fsmonitor")
			writeEvidenceFile(t, hook, "#!/bin/sh\nprintf 'token\\0'\n")
			if err := os.Chmod(hook, 0700); err != nil {
				t.Fatal(err)
			}
			nodeGit(t, f.main, "config", "core.fsmonitor", hook)
			// The first status records in the index that the hook answers.
			nodeGit(t, f.tree, "status", "--porcelain")
			writeEvidenceFile(t, filepath.Join(f.tree, "tracked"), "changed\n")
			if out := nodeGit(t, f.tree, "--no-optional-locks", "status", "--porcelain"); out != "" {
				t.Skipf("this git does not trust the fsmonitor answer: %q", out)
			}
			want.Modified = true
		}},
		{"assume-unchanged edit in a submodule", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			mod := filepath.Join(f.tree, "mod")
			nodeGit(t, mod, "update-index", "--assume-unchanged", ".gitmodules")
			writeEvidenceFile(t, filepath.Join(mod, ".gitmodules"), "changed\n")
			want.Error = nodeEvidenceStatusUnreadable
		}},
		{"nested submodule its parent's config ignores", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			writeEvidenceFile(t, filepath.Join(f.tree, "mod", "leaf", "new"), "x\n")
			nodeGit(t, filepath.Join(f.tree, "mod"), "config", "submodule.leaf.ignore", "all")
			want.Modified = true
		}},
		{"file in a submodule that is not checked out", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			nodeGit(t, f.tree, "submodule", "--quiet", "deinit", "-f", "mod")
			writeEvidenceFile(t, filepath.Join(f.tree, "mod", "stray"), "x\n")
			want.Modified = true
		}},
		{"submodule that is not checked out", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			nodeGit(t, f.tree, "submodule", "--quiet", "deinit", "-f", "mod")
		}},
		{"unusable .git in a skipped submodule", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.addSubmodules(t, want)
			nodeGit(t, f.tree, "submodule", "--quiet", "deinit", "-f", "mod")
			nodeGit(t, f.tree, "update-index", "--skip-worktree", "mod")
			if err := os.Mkdir(filepath.Join(f.tree, "mod", ".git"), 0700); err != nil {
				t.Fatal(err)
			}
			want.Error = nodeEvidenceStatusUnreadable
		}},
		{"locked", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.main, "worktree", "lock", "--reason", "held", f.tree)
			want.Locked = true
		}},
		{"unmerged HEAD", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			f.commit(t)
			want.Merged = false
		}},
		{"upstream equal to HEAD", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			head := f.commit(t)
			nodeGit(t, f.main, "update-ref", "refs/remotes/origin/feat/x", head)
			nodeGit(t, f.tree, "branch", "-q", "--set-upstream-to=origin/feat/x")
			want.Merged, want.Upstream, want.UpstreamHead = false, "refs/remotes/origin/feat/x", head
		}},
		{"upstream behind HEAD", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.main, "update-ref", "refs/remotes/origin/feat/x", f.head)
			nodeGit(t, f.tree, "branch", "-q", "--set-upstream-to=origin/feat/x")
			nodeGit(t, f.main, "update-ref", "refs/remotes/origin/main", f.commit(t))
			want.Upstream = "refs/remotes/origin/feat/x"
		}},
		{"upstream ref gone", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.main, "update-ref", "refs/remotes/origin/feat/x", f.head)
			nodeGit(t, f.tree, "branch", "-q", "--set-upstream-to=origin/feat/x")
			nodeGit(t, f.main, "update-ref", "-d", "refs/remotes/origin/feat/x")
			// A ref below the missing name is not the upstream.
			nodeGit(t, f.main, "update-ref", "refs/remotes/origin/feat/x/child", f.head)
			want.Upstream, want.UpstreamHead = "refs/remotes/origin/feat/x", ""
		}},
		{"local upstream", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.tree, "branch", "-q", "--set-upstream-to=main")
			want.Upstream, want.UpstreamHead = "", ""
		}},
		{"no upstream", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.tree, "branch", "-q", "--unset-upstream")
			want.Upstream, want.UpstreamHead = "", ""
		}},
		{"detached HEAD", func(t *testing.T, f evidenceFixture, want *nodeWorktreeEvidence) {
			nodeGit(t, f.tree, "checkout", "-q", "--detach")
			want.Upstream, want.UpstreamHead = "", ""
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEvidenceFixture(t)
			want := f.clean()
			tc.arrange(t, f, &want)
			got := f.evidence(t, &HubClient{}, "main")
			got.TouchedAt = 0
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("evidence=%+v, want %+v", got, want)
			}
		})
	}
}

func TestNodeWorktreeEvidenceSHA256(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	if out, err := exec.Command("git", "init", "-q", "--object-format=sha256", t.TempDir()).CombinedOutput(); err != nil {
		t.Skipf("this git has no SHA-256 repositories: %s", out)
	}
	f := newEvidenceFixture(t, "--object-format=sha256")
	got := f.evidence(t, &HubClient{}, "main")
	got.TouchedAt = 0
	if want := f.clean(); len(f.head) != 64 || !reflect.DeepEqual(got, want) {
		t.Fatalf("evidence=%+v, want %+v", got, want)
	}
}

// An older git does not read GIT_NO_LAZY_FETCH; the wrapper stands in for one.
// The evidence runner must still leave a partial clone's missing object
// missing.
func TestNodeWorktreeEvidencePartialCloneDoesNotFetch(t *testing.T) {
	f := newEvidenceFixture(t)
	real, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git is not installed")
	}
	blob := nodeGit(t, f.main, "rev-parse", "HEAD:tracked")
	nodeGit(t, f.main, "config", "uploadpack.allowFilter", "true")
	clone := filepath.Join(f.root, "partial")
	nodeGit(t, f.root, "clone", "-q", "--no-checkout", "--filter=blob:none", "file://"+f.main, clone)
	missing := func() bool {
		return slices.Contains(strings.Fields(nodeGit(t, clone, "rev-list", "--objects", "--missing=print", "HEAD")), "?"+blob)
	}
	if !missing() {
		t.Skip("this git did not make a partial clone")
	}
	bin := t.TempDir()
	writeEvidenceFile(t, filepath.Join(bin, "git"), "#!/bin/sh\nunset GIT_NO_LAZY_FETCH\nexec '"+real+"' \"$@\"\n")
	if err := os.Chmod(filepath.Join(bin, "git"), 0700); err != nil {
		t.Fatal(err)
	}
	path := os.Getenv("PATH")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+path)
	_, err = defaultNodeEvidenceCommandRunner()(t.Context(), "-C", clone, "cat-file", "-p", blob)
	t.Setenv("PATH", path)
	if err == nil || !missing() {
		t.Fatalf("the object was fetched: err=%v", err)
	}
}

func TestNodeWorktreeEvidenceTouchedAt(t *testing.T) {
	f := newEvidenceFixture(t)
	gitDir := nodeGit(t, f.tree, "rev-parse", "--absolute-git-dir")
	paths := []string{filepath.Join(gitDir, "index"), filepath.Join(gitDir, "HEAD"), filepath.Join(gitDir, "logs", "HEAD"), f.tree}
	// The second base is before the Unix epoch: every mtime is then negative.
	for _, old := range []time.Time{time.Unix(1_600_000_000, 0), time.Unix(-1_000_000, 0)} {
		for i, newest := range paths {
			for _, path := range paths {
				if err := os.Chtimes(path, old, old); err != nil {
					t.Fatal(err)
				}
			}
			want := old.Add(time.Duration(i+1) * time.Hour)
			if err := os.Chtimes(newest, want, want); err != nil {
				t.Fatal(err)
			}
			if got := f.evidence(t, &HubClient{}, "main"); got.TouchedAt != want.Unix() || got.Error != "" {
				t.Fatalf("newest %s: touched_at=%d error=%q, want %d", newest, got.TouchedAt, got.Error, want.Unix())
			}
		}
	}
}

// evidenceGit runs real git, except where intercept answers for a call.
func evidenceGit(intercept func(ctx context.Context, args []string) ([]byte, error, bool)) *HubClient {
	real := defaultNodeEvidenceCommandRunner()
	return &HubClient{nodeGit: func(ctx context.Context, args ...string) ([]byte, error) {
		if out, err, answered := intercept(ctx, args); answered {
			return out, err
		}
		return real(ctx, args...)
	}}
}

func failingEvidenceGit(commands ...string) *HubClient {
	return evidenceGit(func(_ context.Context, args []string) ([]byte, error, bool) {
		for _, command := range commands {
			if slices.Contains(args, command) {
				return nil, errors.New("fixture: fatal: /secret/path"), true
			}
		}
		return nil, nil, false
	})
}

func TestNodeWorktreeEvidenceErrors(t *testing.T) {
	remove := func(t *testing.T, f evidenceFixture, name ...string) {
		t.Helper()
		gitDir := nodeGit(t, f.tree, "rev-parse", "--absolute-git-dir")
		if err := os.Remove(filepath.Join(append([]string{gitDir}, name...)...)); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, base, want string
		client           func(t *testing.T, f evidenceFixture) *HubClient
	}{
		{"worktree list fails", "main", nodeEvidenceLockUnreadable, func(*testing.T, evidenceFixture) *HubClient { return failingEvidenceGit("list") }},
		{"status fails", "main", nodeEvidenceStatusUnreadable, func(*testing.T, evidenceFixture) *HubClient { return failingEvidenceGit("status") }},
		{"ls-files fails", "main", nodeEvidenceStatusUnreadable, func(*testing.T, evidenceFixture) *HubClient { return failingEvidenceGit("ls-files") }},
		{"ignored name is not UTF-8", "main", nodeEvidenceStatusUnreadable, func(*testing.T, evidenceFixture) *HubClient {
			return evidenceGit(func(_ context.Context, args []string) ([]byte, error, bool) {
				return []byte("!! bad\xff.log\x00"), nil, slices.Contains(args, "status")
			})
		}},
		{"origin base is missing", "release", nodeEvidenceBaseUnreadable, nil},
		{"a branch spelled like the missing ref", "release", nodeEvidenceBaseUnreadable, func(t *testing.T, f evidenceFixture) *HubClient {
			nodeGit(t, f.main, "branch", "refs/remotes/origin/release")
			return &HubClient{}
		}},
		{"merge-base fails", "main", nodeEvidenceBaseUnreadable, func(*testing.T, evidenceFixture) *HubClient { return failingEvidenceGit("merge-base") }},
		{"symbolic-ref fails", "main", nodeEvidenceUpstreamUnreadable, func(*testing.T, evidenceFixture) *HubClient { return failingEvidenceGit("symbolic-ref") }},
		{"for-each-ref fails", "main", nodeEvidenceUpstreamUnreadable, func(*testing.T, evidenceFixture) *HubClient { return failingEvidenceGit("for-each-ref") }},
		{"no logs/HEAD", "main", nodeEvidenceMtimeUnreadable, func(t *testing.T, f evidenceFixture) *HubClient {
			remove(t, f, "logs", "HEAD")
			return &HubClient{}
		}},
		{"git dir is not reported", "main", nodeEvidenceMtimeUnreadable, func(*testing.T, evidenceFixture) *HubClient {
			return evidenceGit(func(_ context.Context, args []string) ([]byte, error, bool) {
				return nil, errors.New("fixture"), args[len(args)-1] == "--absolute-git-dir"
			})
		}},
		{"HEAD moves during the reads", "main", nodeEvidenceHeadChanged, func(t *testing.T, f evidenceFixture) *HubClient {
			return evidenceGit(func(_ context.Context, args []string) ([]byte, error, bool) {
				if slices.Contains(args, "status") {
					f.commit(t)
				}
				return nil, nil, false
			})
		}},
		{"the first failure names the code", "release", nodeEvidenceStatusUnreadable, func(*testing.T, evidenceFixture) *HubClient { return failingEvidenceGit("status") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEvidenceFixture(t)
			client := &HubClient{}
			if tc.client != nil {
				client = tc.client(t, f)
			}
			if got := f.evidence(t, client, tc.base); got.Error != tc.want {
				t.Fatalf("error=%q, want %q: %+v", got.Error, tc.want, got)
			}
		})
	}
}

func TestNodeWorktreeEvidenceTimeout(t *testing.T) {
	f := newEvidenceFixture(t)
	client := evidenceGit(func(ctx context.Context, args []string) ([]byte, error, bool) {
		if !slices.Contains(args, "status") {
			return nil, nil, false
		}
		<-ctx.Done()
		return nil, ctx.Err(), true
	})
	// The caller's deadline ends before the evidence budget, so the test does
	// not wait the full five seconds.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, result := inspectWith(t, ctx, client, map[string]any{"cwd": f.tree, "evidence": map[string]any{"base": "main"}})
	if result.Evidence == nil || result.Evidence.Error != nodeEvidenceTimeout || result.Evidence.Merged {
		t.Fatalf("evidence=%+v", result.Evidence)
	}
}

// status exits 0 when it cannot open a directory and leaves it out, so a clean
// answer from it would hide whatever is inside.
func TestNodeWorktreeEvidenceUnreadableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-0000 directory")
	}
	f := newEvidenceFixture(t)
	closed := filepath.Join(f.tree, "closed")
	writeEvidenceFile(t, filepath.Join(closed, "work"), "x\n")
	if err := os.Chmod(closed, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(closed, 0700) })
	if got := f.evidence(t, &HubClient{}, "main"); got.Error != nodeEvidenceStatusUnreadable {
		t.Fatalf("evidence=%+v", got)
	}
}

func TestNodeWorktreeEvidenceIgnoredTruncated(t *testing.T) {
	f := newEvidenceFixture(t)
	want := make([]string, 0, 300)
	for i := range 300 {
		// '&' is six bytes on the websocket, so it counts toward the cap as sent.
		name := fmt.Sprintf("%03d&%s.log", i, strings.Repeat("n", 120))
		writeEvidenceFile(t, filepath.Join(f.tree, name), "")
		want = append(want, name)
	}
	encoded, result := inspectWith(t, t.Context(), &HubClient{}, map[string]any{"cwd": f.tree, "evidence": map[string]any{"base": "main"}})
	got := result.Evidence
	if got == nil || !got.IgnoredTruncated || got.Error != "" || !got.Merged {
		t.Fatalf("evidence=%+v", got)
	}
	kept := len(got.Ignored)
	if kept == 0 || kept >= len(want) || !slices.Equal(got.Ignored, want[:kept]) {
		t.Fatalf("kept %d of %d, not a prefix of git's list", kept, len(want))
	}
	wire, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	next, err := json.Marshal(want[kept])
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > nodeCommandMaxResultBytes || len(wire) > nodeCommandMaxResultBytes || len(wire)+len(next)+1 <= nodeCommandMaxResultBytes {
		t.Fatalf("encoded=%d wire=%d next=%d cap=%d", len(encoded), len(wire), len(next), nodeCommandMaxResultBytes)
	}
}

func TestNodeWorktreeEvidenceReplyShape(t *testing.T) {
	f := newEvidenceFixture(t)
	client := &HubClient{}
	// Without the arg the bytes are the ones the node sent before hk 9993.
	encoded, _ := inspectWith(t, t.Context(), client, map[string]any{"cwd": f.tree})
	want := fmt.Sprintf(`{"worktree":{"path":%q,"branch":"feat/x","head":%q,"origin_url":%q,"common":%q}}`, f.tree, f.head, evidenceOrigin, filepath.Join(f.main, ".git"))
	if string(encoded) != want {
		t.Fatalf("reply=%s, want %s", encoded, want)
	}
	evidence := map[string]any{"base": "main"}
	// No worktree, no evidence.
	if encoded, _ := inspectWith(t, t.Context(), client, map[string]any{"cwd": f.main, "evidence": evidence}); string(encoded) != `{"worktree":null}` {
		t.Fatalf("canonical checkout reply=%s", encoded)
	}
	raw, err := json.Marshal(map[string]any{"work_root": f.root})
	if err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(t.TempDir(), "spawn.json")
	writeEvidenceFile(t, config, string(raw))
	rooted := &HubClient{spawnConfigPath: config}
	if encoded, _ := inspectWith(t, t.Context(), rooted, map[string]any{"cwd": f.tree, "expected_dir": "other", "evidence": evidence}); string(encoded) != `{"worktree":null,"check":"mismatch"}` {
		t.Fatalf("mismatch reply=%s", encoded)
	}
	// Dirty stops verify_branch before it asks the remote.
	writeEvidenceFile(t, filepath.Join(f.tree, "new"), "x\n")
	_, result := inspectWith(t, t.Context(), rooted, map[string]any{"cwd": f.tree, "expected_dir": "tree", "verify_branch": true, "evidence": evidence})
	if result.Check != "dirty" || result.Evidence == nil || !result.Evidence.Modified || result.Evidence.Error != "" {
		t.Fatalf("result=%+v evidence=%+v", result, result.Evidence)
	}
}

func TestNodeWorktreeEvidenceArgsRefused(t *testing.T) {
	if _, valid := parseNodeCommandArgs(nodeCommandWorktreeInspect, json.RawMessage(`{"cwd":"/w","evidence":{"base":"release/1.x"}}`)); !valid {
		t.Fatal("a valid evidence arg was refused")
	}
	for _, evidence := range []string{
		`null`, `{}`, `"main"`, `["main"]`, `true`,
		`{"base":null}`, `{"base":""}`, `{"base":1}`, `{"Base":"main"}`,
		`{"base":"HEAD"}`, `{"base":"a..b"}`, `{"base":"-x"}`, `{"base":"a b"}`, `{"base":"a*"}`,
		`{"base":"main","extra":true}`, `{"base":"main","Base":"other"}`,
	} {
		raw := json.RawMessage(`{"cwd":"/w","evidence":` + evidence + `}`)
		if _, valid := parseNodeCommandArgs(nodeCommandWorktreeInspect, raw); valid {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestNodeWorktreeEvidenceResultRefused(t *testing.T) {
	const tree = `"worktree":{"path":"/w","branch":"b","head":"h","origin_url":"","common":"/c"}`
	const good = `{"locked":false,"modified":false,"ignored":[],"ignored_truncated":false,"merged":true,"upstream":"","upstream_head":"","touched_at":1,"error":""}`
	if _, valid := canonicalNodeCommandResult(nodeCommandWorktreeInspect, json.RawMessage(`{`+tree+`,"evidence":`+good+`}`)); !valid {
		t.Fatal("a documented result was refused")
	}
	for name, raw := range map[string]string{
		"null ignored":  `{` + tree + `,"evidence":` + strings.Replace(good, `"ignored":[]`, `"ignored":null`, 1) + `}`,
		"unknown code":  `{` + tree + `,"evidence":` + strings.Replace(good, `"error":""`, `"error":"fatal: /secret"`, 1) + `}`,
		"unknown field": `{` + tree + `,"evidence":` + strings.Replace(good, `"error":""`, `"error":"","extra":1`, 1) + `}`,
		"no worktree":   `{"worktree":null,"evidence":` + good + `}`,
		"mismatch":      `{` + tree + `,"check":"mismatch","evidence":` + good + `}`,
	} {
		if _, valid := canonicalNodeCommandResult(nodeCommandWorktreeInspect, json.RawMessage(raw)); valid {
			t.Errorf("%s: accepted %s", name, raw)
		}
	}
}

func TestNodeWorktreeEvidenceGitCalls(t *testing.T) {
	f := newEvidenceFixture(t)
	var calls []string
	var deadlines []time.Time
	client := evidenceGit(func(ctx context.Context, args []string) ([]byte, error, bool) {
		if args[0] != "--no-optional-locks" || args[1] != "-C" {
			t.Errorf("call without --no-optional-locks: %q", args)
			return nil, nil, false
		}
		rest := args[3:]
		for len(rest) > 2 && rest[0] == "-c" {
			rest = rest[2:]
		}
		command := rest[0]
		if command == "remote" || command == "worktree" {
			command += " " + rest[1]
		}
		calls = append(calls, command)
		if deadline, ok := ctx.Deadline(); ok {
			deadlines = append(deadlines, deadline)
		}
		return nil, nil, false
	})
	start := time.Now()
	if got := f.evidence(t, client, "main"); got.Error != "" {
		t.Fatalf("evidence=%+v", got)
	}
	// Every command is one that reads local data only.
	local := []string{"rev-parse", "branch", "remote get-url", "worktree list", "status", "ls-files", "show-ref", "merge-base", "symbolic-ref", "for-each-ref"}
	for _, command := range calls {
		if !slices.Contains(local, command) {
			t.Errorf("unexpected git command %q in %q", command, calls)
		}
	}
	if !slices.Contains(calls, "status") || !slices.Contains(calls, "merge-base") {
		t.Fatalf("calls=%q", calls)
	}
	// The evidence reads share one deadline, at most the budget away.
	if len(deadlines) == 0 || !deadlines[0].Equal(deadlines[len(deadlines)-1]) || deadlines[0].After(start.Add(nodeWorktreeEvidenceBudget+time.Second)) {
		t.Fatalf("deadlines=%v start=%v", deadlines, start)
	}
}
