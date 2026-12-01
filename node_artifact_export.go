package panewire

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

func makePrivateArtifactDir(dir string) error {
	if err := makeArtifactRecordDir(dir); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("unsafe artifact store directory")
	}
	return nil
}

func syncArtifactDirectory(dir string) error {
	fd, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer fd.Close()
	return fd.Sync()
}

func removeArtifactVersion(dir string) error {
	// Exported directories lack write bits. Open them for removal only in
	// the private store. WalkDir does not follow links in the export.
	if err := filepath.WalkDir(dir, func(name string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.Chmod(name, 0700)
		}
		return nil
	}); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.RemoveAll(dir)
}

func (a *nodeArtifact) exportArtifactVersion(ctx context.Context, head, attempt string) error {
	if !artifactHeadPattern.MatchString(head) || !validNodeJobName(attempt) {
		return errors.New("invalid artifact export identity")
	}
	version := a.version(head)
	if info, err := os.Lstat(version); err == nil {
		if !info.IsDir() || info.Mode().Perm()&0222 != 0 {
			return errors.New("unsafe existing artifact version")
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmpDir := filepath.Join(a.store, "tmp")
	versions := filepath.Dir(version)
	for _, dir := range []string{tmpDir, versions} {
		if err := makePrivateArtifactDir(dir); err != nil {
			return err
		}
	}
	staging := filepath.Join(tmpDir, attempt)
	if err := os.Mkdir(staging, 0700); err != nil {
		return err
	}
	defer removeArtifactVersion(staging)
	if err := a.unpackArtifactArchive(ctx, staging, head); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Moving a directory between parents can require write permission on
	// the directory itself. Move the private staging directory first, then
	// freeze its root and publish it with a same-parent rename.
	unpublished := filepath.Join(versions, ".export-"+attempt)
	if _, err := os.Lstat(unpublished); !errors.Is(err, os.ErrNotExist) {
		return errors.New("artifact export staging name is occupied")
	}
	if err := os.Rename(staging, unpublished); err != nil {
		return err
	}
	defer removeArtifactVersion(unpublished)
	if err := os.Chmod(unpublished, 0555); err != nil {
		return err
	}
	if err := syncArtifactDirectory(unpublished); err != nil {
		return err
	}
	if err := os.Rename(unpublished, version); err != nil {
		return err
	}
	return errors.Join(syncArtifactDirectory(versions), syncArtifactDirectory(tmpDir))
}

func (a *nodeArtifact) unpackArtifactArchive(ctx context.Context, staging, head string) error {
	ctx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
	defer cancel()
	cmd := newArtifactGitCommand(ctx, a.store, a.storeGitArgs("-c", "tar.umask=0000", "archive", "--format=tar", head)...)
	cmd.WaitDelay = 100 * time.Millisecond
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer stdout.Close()
	if err := cmd.Start(); err != nil {
		return err
	}
	if err := writeArtifactArchive(staging, stdout); err != nil {
		cancel()
		_ = stdout.Close()
		_ = cmd.Wait()
		return err
	}
	_, readErr := io.Copy(io.Discard, stdout)
	return errors.Join(readErr, cmd.Wait())
}

func writeArtifactArchive(staging string, input io.Reader) error {
	root, err := os.OpenRoot(staging)
	if err != nil {
		return err
	}
	defer root.Close()
	type archiveDir struct {
		name string
		mode os.FileMode
	}
	var dirs []archiveDir
	archive := tar.NewReader(input)
	for {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		// git archive emits a global PAX header for the commit ID. It
		// describes the tar stream and does not name an exported entry.
		if header.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		name := strings.TrimSuffix(header.Name, "/")
		if name == "" || path.IsAbs(name) || path.Clean(name) != name || name == "." {
			return errors.New("invalid artifact archive path")
		}
		for part := range strings.SplitSeq(name, "/") {
			if part == ".." || strings.EqualFold(part, ".git") {
				return errors.New("invalid artifact archive path")
			}
		}
		mode := os.FileMode(header.Mode) & 0555
		switch header.Typeflag {
		case tar.TypeDir:
			if err := root.Mkdir(name, 0700); err != nil {
				return err
			}
			dirs = append(dirs, archiveDir{name, mode})
		case tar.TypeReg, tar.TypeRegA:
			file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
			if err != nil {
				return err
			}
			if err := file.Chmod(mode); err != nil {
				_ = file.Close()
				return err
			}
			_, err = io.Copy(file, archive)
			if err := errors.Join(err, file.Sync(), file.Close()); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if err := root.Symlink(header.Linkname, name); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported artifact archive entry type %d", header.Typeflag)
		}
	}
	for _, dir := range slices.Backward(dirs) {
		if err := root.Chmod(dir.name, dir.mode); err != nil {
			return err
		}
		file, err := root.Open(dir.name)
		if err != nil {
			return err
		}
		if err := errors.Join(file.Sync(), file.Close()); err != nil {
			return err
		}
	}
	return nil
}

func (a *nodeArtifact) reconcileArtifactExportsAtStartup(name string) {
	if a.store == "" || (a.legacyLayout() && !statePathsOutsideCheckout(a.directory(), a.store, a.intentPath)) {
		return
	}
	if info, err := os.Lstat(a.store); err != nil || !info.IsDir() {
		return
	}
	release, err := a.artifactLock()
	if err != nil {
		return
	}
	defer release()
	if err := a.reclaimArtifactExports(); err != nil {
		slog.Warn("artifact export staging cleanup failed", "error", err)
	}
	if a.hasArtifactIntent() {
		return
	}
	if head := a.installedHead(); head != "" {
		completed := a.completedArtifactReport(name, head)
		if err := a.retainArtifactVersions(head, completed.retainedPredecessor()); err != nil {
			slog.Warn("artifact startup retention failed", "artifact", name, "error", err)
		}
	}
}

// The store lock excludes a live exporter. Only staging names reserved by
// exportArtifactVersion are reclaimed, regardless of journal presence.
func (a *nodeArtifact) reclaimArtifactExports() error {
	for _, staging := range []struct {
		dir    string
		prefix string
	}{{"tmp", ""}, {"versions", ".export-"}} {
		dir := filepath.Join(a.store, staging.dir)
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		changed := false
		for _, entry := range entries {
			attempt, ok := strings.CutPrefix(entry.Name(), staging.prefix)
			if !ok || !entry.IsDir() || !validNodeJobName(attempt) {
				continue
			}
			if err := removeArtifactVersion(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
			changed = true
		}
		if changed {
			if err := syncArtifactDirectory(dir); err != nil {
				return err
			}
		}
	}
	return nil
}
