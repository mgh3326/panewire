package panewire

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Give Git the real index and worktree with private repository metadata and
// no executable filters. Git can handle its built-in conversions and large
// indexes without touching the legacy clone's Git directory.
func artifactLegacyClean(ctx context.Context, dir, head, scratchParent string) (bool, error) {
	if !artifactHeadPattern.MatchString(head) || strings.ContainsRune(dir, '\n') {
		return false, errors.New("invalid legacy checkout identity")
	}
	if err := makePrivateArtifactDir(scratchParent); err != nil {
		return false, err
	}
	scratch, err := os.MkdirTemp(scratchParent, "legacy-check-")
	if err != nil {
		return false, err
	}
	defer os.RemoveAll(scratch)
	format := "sha1"
	if len(head) == 64 {
		format = "sha256"
	}
	if _, err := artifactGit(ctx, scratch, "init", "--bare", "--template=", "--object-format="+format, scratch); err != nil {
		return false, err
	}
	legacyGit := filepath.Join(dir, ".git")
	if err := os.MkdirAll(filepath.Join(scratch, "info"), 0700); err != nil {
		return false, err
	}
	for path, data := range map[string]string{
		"HEAD":                    head + "\n",
		"objects/info/alternates": filepath.Join(legacyGit, "objects") + "\n",
	} {
		if err := os.WriteFile(filepath.Join(scratch, path), []byte(data), 0600); err != nil {
			return false, err
		}
	}
	files := []string{"index", "info/attributes", "info/exclude"}
	// Split-index entries name a sharedindex file next to the copied index.
	// Copy the backing files without opening the index through Git in D,
	// where even a read can freshen a backing file's timestamp.
	entries, err := os.ReadDir(legacyGit)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if hash, ok := strings.CutPrefix(entry.Name(), "sharedindex."); ok && artifactHeadPattern.MatchString(hash) {
			files = append(files, entry.Name())
		}
	}
	for _, name := range files {
		if err := copyArtifactLegacyMetadata(filepath.Join(legacyGit, name), filepath.Join(scratch, name)); err != nil {
			return false, err
		}
	}
	// These scalar settings only change Git's built-in comparisons. They
	// cannot enable an external process.
	settings, err := artifactLegacyGit(ctx, dir, "config", "--null", "--get-regexp", `^core\.(autocrlf|eol|filemode|ignorecase|precomposeunicode|symlinks)$`)
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return false, err
		}
	}
	args := []string{"--git-dir=" + scratch, "--work-tree=" + dir, "-c", "core.bare=false", "-c", "core.fsmonitor=false"}
	for record := range strings.SplitSeq(settings, "\x00") {
		if key, value, ok := strings.Cut(record, "\n"); ok {
			args = append(args, "-c", key+"="+value)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
	defer cancel()
	// update-index needs stage-zero entries. Merge conflicts have only
	// higher stages and already make the checkout dirty.
	unmerged, err := artifactGitHasOutput(artifactScratchGit(ctx, dir, args, "ls-files", "--unmerged", "-z"))
	if err != nil || unmerged {
		return false, err
	}
	for _, flag := range []string{"--no-assume-unchanged", "--no-skip-worktree"} {
		if err := clearArtifactScratchIndexFlag(ctx, dir, args, flag); err != nil {
			return false, err
		}
	}
	cmd := artifactScratchGit(ctx, dir, args, "status", "--porcelain", "--untracked-files=all")
	dirty, err := artifactGitHasOutput(cmd)
	return err == nil && !dirty, err
}

type artifactOutputPresent bool

func (p *artifactOutputPresent) Write(data []byte) (int, error) {
	*p = *p || len(data) > 0
	return len(data), nil
}

func artifactGitHasOutput(cmd *exec.Cmd) (bool, error) {
	var present artifactOutputPresent
	cmd.Stdout = &present
	cmd.WaitDelay = 100 * time.Millisecond
	err := cmd.Run()
	return bool(present), err
}

func artifactScratchGit(ctx context.Context, dir string, options []string, args ...string) *exec.Cmd {
	cmd := newArtifactGitCommand(ctx, dir, slices.Concat(options, args)...)
	cmd.Env = append(cmd.Env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	return cmd
}

func clearArtifactScratchIndexFlag(ctx context.Context, dir string, args []string, flag string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	list := artifactScratchGit(ctx, dir, args, "ls-files", "--cached", "-z")
	paths, err := list.StdoutPipe()
	if err != nil {
		return err
	}
	if err := list.Start(); err != nil {
		return err
	}
	update := artifactScratchGit(ctx, dir, args, "update-index", flag, "-z", "--stdin")
	update.Stdin = paths
	if err := update.Run(); err != nil {
		cancel()
		_ = paths.Close()
		_ = list.Wait()
		return err
	}
	return list.Wait()
}

func copyArtifactLegacyMetadata(source, target string) error {
	info, err := os.Lstat(source)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("legacy metadata is not a regular file")
	}
	from, err := os.Open(source)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(to, from)
	return errors.Join(err, to.Close())
}
