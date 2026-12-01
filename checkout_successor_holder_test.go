package panewire

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func successorHolderPush(t *testing.T, fixture *nodeWorktreeFixture) string {
	t.Helper()
	seed := filepath.Join(fixture.root, "seed")
	nodeGit(t, seed, "commit", "-q", "--allow-empty", "-m", "pushed successor base")
	nodeGit(t, seed, "push", "-q", "origin", "feat")
	return nodeGit(t, seed, "rev-parse", "HEAD")
}

func successorHolderWrite(t *testing.T, dir, name, content string) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func successorHolderFiles(t *testing.T, held string) map[string]string {
	t.Helper()
	files := make(map[string]string)
	err := filepath.WalkDir(held, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(held, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			files[name] = "directory"
			return nil
		}
		data, err := os.ReadFile(path)
		files[name] = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestNodePrepareSuccessorPreservesHiddenHolderState(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*testing.T, string)
	}{
		{"assume unchanged edit", func(t *testing.T, held string) {
			nodeGit(t, held, "update-index", "--assume-unchanged", "outside/file")
			successorHolderWrite(t, held, "outside/file", "local edit")
		}},
		{"skip worktree edit", func(t *testing.T, held string) {
			nodeGit(t, held, "update-index", "--skip-worktree", "outside/file")
			successorHolderWrite(t, held, "outside/file", "local edit")
		}},
		{"skip worktree deletion", func(t *testing.T, held string) {
			nodeGit(t, held, "update-index", "--skip-worktree", "outside/file")
			if err := os.Remove(filepath.Join(held, "outside/file")); err != nil {
				t.Fatal(err)
			}
		}},
		{"hidden untracked", func(t *testing.T, held string) {
			nodeGit(t, held, "config", "status.showUntrackedFiles", "no")
			successorHolderWrite(t, held, "scratch", "local file")
		}},
		{"sparse checkout", func(t *testing.T, held string) {
			nodeGit(t, held, "sparse-checkout", "set", "inside")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, position := range []string{"at tip", "behind"} {
				t.Run(position, func(t *testing.T) {
					fixture := newNodeWorktreeFixture(t)
					seed := filepath.Join(fixture.root, "seed")
					successorHolderWrite(t, seed, "inside/file", "inside")
					successorHolderWrite(t, seed, "outside/file", "outside")
					nodeGit(t, seed, "add", ".")
					holderHead := successorHolderPush(t, fixture)
					held := fixture.holdBranch(t, "repo.parent", "feat")
					tip := holderHead
					if position == "behind" {
						tip = successorHolderPush(t, fixture)
					}
					tc.setup(t, held)
					if status := nodeGit(t, held, "--no-optional-locks", "status", "--porcelain", "--ignored"); status != "" {
						t.Fatalf("fixture state is visible to status: %q", status)
					}
					before := successorHolderFiles(t, held)
					flags := nodeGit(t, held, "ls-files", "-v", "-z")
					index := nodeGit(t, held, "rev-parse", "--path-format=absolute", "--git-path", "index")
					indexBefore, err := os.ReadFile(index)
					if err != nil {
						t.Fatal(err)
					}

					args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", tip, "", "repo.job")
					result, code := nodeRun(t, fixture.client(), nodeCommandWorktreePrepare, args)

					if got := successorHolderFiles(t, held); !reflect.DeepEqual(got, before) {
						t.Fatalf("holder files changed: got %v, want %v", got, before)
					}
					indexAfter, err := os.ReadFile(index)
					if err != nil || !slices.Equal(indexBefore, indexAfter) {
						t.Fatalf("holder index changed (read error %v)", err)
					}
					if got := nodeGit(t, held, "ls-files", "-v", "-z"); got != flags {
						t.Fatalf("holder index flags changed: got %q, want %q", got, flags)
					}
					if code != "" || result["outcome"] != nodePreparePrepared {
						t.Fatalf("prepare=%v code=%q, want prepared", result, code)
					}
					if got := nodeGit(t, held, "rev-parse", "--abbrev-ref", "HEAD"); got != "HEAD" {
						t.Fatalf("holder branch=%q, want detached HEAD", got)
					}
					if got := nodeGit(t, held, "rev-parse", "HEAD"); got != holderHead {
						t.Fatalf("holder HEAD=%s, want %s", got, holderHead)
					}
					dir := filepath.Join(fixture.workRoot, "repo.job")
					if got := nodeGit(t, dir, "rev-parse", "--abbrev-ref", "HEAD", "@{u}"); got != "feat\norigin/feat" {
						t.Fatalf("successor branch/upstream=%q, want feat and origin/feat", got)
					}
					if got := nodeGit(t, dir, "rev-parse", "HEAD"); got != tip {
						t.Fatalf("successor HEAD=%s, want %s", got, tip)
					}
				})
			}
		})
	}
}

func TestNodePrepareSuccessorRefusesHolderDetach(t *testing.T) {
	for _, condition := range []string{"locked", "main checkout", "live pane", "failed pane read", "ahead", "diverged", "concurrent commit", "behind snapshot"} {
		t.Run(condition, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			client := fixture.client()
			var held string
			if condition == "main checkout" {
				fixture.cloneRepo(t)
				held = fixture.clone
				nodeGit(t, held, "checkout", "-q", "feat")
			} else {
				held = fixture.holdBranch(t, "repo.parent", "feat")
			}
			tip := fixture.feat
			if condition != "ahead" {
				tip = successorHolderPush(t, fixture)
			}
			want, fetch := tip, ""
			switch condition {
			case "locked":
				nodeGit(t, fixture.clone, "worktree", "lock", held)
			case "live pane":
				fixture.herdr.panes = `{"result":{"panes":[{"pane_id":"p-live","agent_status":"working","cwd":` + strconv.Quote(held) + `}]}}`
			case "failed pane read":
				fixture.herdr.panesErr = errors.New("herdr unavailable")
			case "ahead", "diverged":
				nodeGit(t, held, "commit", "-q", "--allow-empty", "-m", "local only")
			case "behind snapshot":
				fixture.feat = tip
				want, fetch = fixture.pushSnapshotRef(t, "job-a")
			}
			head := nodeGit(t, held, "rev-parse", "HEAD")
			committed := false
			if condition == "concurrent commit" {
				git := client.nodeGitRunner()
				client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
					if slices.Equal(args, []string{"-C", held, "rev-parse", "HEAD"}) {
						out, err := git(ctx, args...)
						nodeGit(t, held, "commit", "-q", "--allow-empty", "-m", "concurrent commit")
						head = nodeGit(t, held, "rev-parse", "HEAD")
						committed = true
						return out, err
					}
					return git(ctx, args...)
				}
			}

			args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", want, fetch, "repo.job")
			result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
			if condition == "concurrent commit" && !committed {
				t.Fatal("did not make a commit after the holder HEAD read")
			}
			if code != "" || result["outcome"] != nodePrepareBranchInUse || result["reason"] != "worktree="+held {
				t.Fatalf("prepare=%v code=%q, want branch_in_use for %s", result, code, held)
			}
			if branch := nodeGit(t, held, "symbolic-ref", "HEAD"); branch != "refs/heads/feat" {
				t.Fatalf("holder branch=%s, want refs/heads/feat", branch)
			}
			if got := nodeGit(t, held, "rev-parse", "HEAD"); got != head {
				t.Fatalf("holder HEAD=%s, want %s", got, head)
			}
		})
	}
}

func TestNodePrepareSuccessorRechecksHolder(t *testing.T) {
	for _, condition := range []string{"replacement clone", "late lock", "same commit switch", "second holder"} {
		t.Run(condition, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			client := fixture.client()
			held := fixture.holdBranch(t, "repo.parent", "feat")
			tip := successorHolderPush(t, fixture)
			wantBranch, refusePath := "refs/heads/feat", held
			if condition == "replacement clone" {
				if err := os.RemoveAll(held); err != nil {
					t.Fatal(err)
				}
				other := filepath.Join(fixture.root, "other")
				nodeGit(t, fixture.root, "clone", "-q", fixture.origin, other)
				nodeGit(t, other, "worktree", "add", "-q", "-b", "feat", held, fixture.feat)
			}
			if condition == "second holder" {
				refusePath = filepath.Join(fixture.workRoot, "repo.second")
				nodeGit(t, fixture.clone, "worktree", "add", "--force", "-q", refusePath, "feat")
			}
			git := client.nodeGitRunner()
			var switchAttempted, switched bool
			client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
				out, err := git(ctx, args...)
				if err != nil {
					return out, err
				}
				if condition == "late lock" && slices.Equal(args, []string{"-C", held, "--no-optional-locks", "status", "--porcelain", "--ignored"}) {
					nodeGit(t, fixture.clone, "worktree", "lock", held)
				}
				if condition == "same commit switch" && len(args) == 5 && args[2] == "symbolic-ref" {
					switchAttempted = true
					_, switchErr := git(ctx, "-C", held, "symbolic-ref", "HEAD", "refs/heads/other")
					switched = switchErr == nil
				}
				return out, err
			}
			if condition == "same commit switch" {
				nodeGit(t, fixture.clone, "branch", "other", fixture.feat)
			}

			args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", tip, "", "repo.job")
			result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
			if condition == "same commit switch" && !switchAttempted {
				t.Fatal("did not attempt a same-commit switch after the symbolic HEAD read")
			}
			if condition == "same commit switch" && !switched {
				if code != "" || result["outcome"] != nodePreparePrepared {
					t.Fatalf("prepare=%v code=%q, want prepared when Git blocks the switch", result, code)
				}
				if got := nodeGit(t, held, "rev-parse", "--abbrev-ref", "HEAD"); got != "HEAD" {
					t.Fatalf("holder branch=%s, want detached HEAD", got)
				}
				return
			}
			if code != "" || result["outcome"] != nodePrepareBranchInUse || result["reason"] != "worktree="+refusePath {
				t.Fatalf("prepare=%v code=%q, want branch_in_use for %s", result, code, refusePath)
			}
			if switched {
				wantBranch = "refs/heads/other"
			}
			if got := nodeGit(t, refusePath, "symbolic-ref", "HEAD"); got != wantBranch {
				t.Fatalf("holder branch=%s, want %s", got, wantBranch)
			}
			if got := nodeGit(t, fixture.clone, "rev-parse", "refs/heads/feat"); got != fixture.feat {
				t.Fatalf("feat advanced to %s despite refusal, want %s", got, fixture.feat)
			}
		})
	}
}

func TestNodePrepareSuccessorCancelledDetachReleasesGitLocks(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	held := fixture.holdBranch(t, "repo.parent", "feat")
	common := filepath.Join(fixture.clone, ".git")
	entry := nodeWorktreeEntry{Path: held, Branch: "feat"}
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	pidFile := filepath.Join(bin, "transaction.pid")
	wrapper := `#!/bin/sh
case "$*" in
  *" update-ref --stdin") printf '%s\n' "$$" > "$HOLDER_GIT_PID" ;;
esac
exec "$HOLDER_REAL_GIT" "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(wrapper), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOLDER_REAL_GIT", gitPath)
	t.Setenv("HOLDER_GIT_PID", pidFile)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	client := fixture.client()
	git := client.nodeGitRunner()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	checked := false
	run := func(ctx context.Context, args ...string) ([]byte, error) {
		out, err := git(ctx, args...)
		if len(args) != 5 || args[2] != "symbolic-ref" || err != nil {
			return out, err
		}
		checked = true
		pid, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		// Hold the callback until cancellation has actually reached Git.
		// The transaction cannot be reaped until the callback returns.
		eventually(t, 3*time.Second, "canceled Git transaction exits", func() bool {
			state, err := exec.Command("ps", "-o", "stat=", "-p", strings.TrimSpace(string(pid))).Output()
			return err != nil || strings.HasPrefix(strings.TrimSpace(string(state)), "Z")
		})
		return out, nil
	}
	if client.nodeReleaseHeldBranch(ctx, run, fixture.clone, entry, fixture.feat, false) || !checked {
		t.Fatal("expected cancellation after the transaction prepared")
	}
	admin := nodeGit(t, held, "rev-parse", "--absolute-git-dir")
	for _, lock := range []string{filepath.Join(admin, "HEAD.lock"), filepath.Join(common, "refs", "heads", "feat.lock")} {
		if _, err := os.Lstat(lock); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("canceled transaction left %s behind (stat error %v)", lock, err)
		}
	}
	if got := nodeGit(t, held, "symbolic-ref", "HEAD"); got != "refs/heads/feat" {
		t.Fatalf("holder branch after cancellation=%q, want feat", got)
	}
	if !client.nodeReleaseHeldBranch(t.Context(), git, fixture.clone, entry, fixture.feat, false) {
		t.Fatal("retry could not detach the holder after cancellation")
	}
}
