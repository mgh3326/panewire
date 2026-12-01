package panewire

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	for _, name := range []string{"index", "info/attributes", "info/exclude"} {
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
	cmd := newArtifactGitCommand(ctx, dir, append(args, "status", "--porcelain", "--untracked-files=all")...)
	cmd.Env = append(cmd.Env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	status, err := artifactGitCommandOutput(cmd)
	return err == nil && status == "", err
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
