package panewire

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// nodeCheckoutWriterLockPath coordinates checkout.pull, worktree registration,
// and artifact adoption before they check or change the legacy checkout.
func nodeCheckoutWriterLockPath(state, checkout string) (string, error) {
	dir := filepath.Join(state, "checkout-locks")
	if state == "" {
		return "", errors.New("checkout writer lock requires a state directory")
	}
	canonical, err := nodeCanonicalClonePath(checkout)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(checkout); errors.Is(err, os.ErrNotExist) {
		if nodePathWithin(canonical, dir) {
			return "", errors.New("checkout writer lock must live outside the checkout")
		}
	} else if err != nil || !statePathsOutsideCheckout(checkout, dir) {
		return "", errors.New("checkout writer lock must live outside the checkout")
	}
	if err := makePrivateArtifactDir(dir); err != nil {
		return "", err
	}
	key := sha256.Sum256([]byte(canonical))
	return filepath.Join(dir, fmt.Sprintf("%x.lock", key)), nil
}

func acquireNodeCheckoutWriterLock(ctx context.Context, checkout string, wait time.Duration) (func(), error) {
	path, err := nodeCheckoutWriterLockPath(panewireStateDir(), checkout)
	if err != nil {
		return nil, err
	}
	return acquireNodeGitOpLock(ctx, path, wait)
}

func statePathsOutsideCheckout(checkout string, paths ...string) bool {
	root, err := os.Stat(checkout)
	if err != nil {
		return false
	}
	for _, name := range paths {
		if !statePathOutsideDirectory(name, root) {
			return false
		}
	}
	return true
}

// Every existing prefix must remain reachable after the checkout is renamed,
// even when a component inside it leads back out through a symlink.
func statePathOutsideDirectory(name string, root os.FileInfo) bool {
	if !filepath.IsAbs(name) {
		return false
	}
	separator := string(filepath.Separator)
	volume := filepath.VolumeName(name)
	dir := volume + separator
	base, err := os.Stat(dir)
	if err != nil || os.SameFile(base, root) {
		return false
	}
	pending := strings.Split(strings.TrimPrefix(name, volume), separator)
	links := 0
	for len(pending) != 0 {
		part := pending[0]
		pending = pending[1:]
		switch part {
		case "", ".":
			continue
		case "..":
			dir = filepath.Dir(dir)
			continue
		}
		entry := filepath.Join(dir, part)
		info, err := os.Lstat(entry)
		if errors.Is(err, os.ErrNotExist) {
			// A missing branch can be created outside the checkout. A
			// later ".." could return to an unchecked existing branch.
			return !slices.Contains(pending, "..")
		}
		if err != nil || os.SameFile(info, root) {
			return false
		}
		if info.Mode()&os.ModeSymlink == 0 {
			dir = entry
			continue
		}
		link, err := os.Readlink(entry)
		links++
		if err != nil || links > 255 {
			return false
		}
		if filepath.IsAbs(link) {
			volume := filepath.VolumeName(link)
			dir = volume + separator
			link = strings.TrimPrefix(link, volume)
		}
		pending = append(strings.Split(link, separator), pending...)
	}
	return true
}
