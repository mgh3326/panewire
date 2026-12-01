package panewire

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// nodeCheckoutWriterLockPath coordinates checkout.pull and artifact adoption
// before either writer checks or changes the legacy checkout.
func nodeCheckoutWriterLockPath(state, checkout string) (string, error) {
	dir := filepath.Join(state, "checkout-locks")
	if state == "" || !statePathsOutsideCheckout(checkout, dir) {
		return "", errors.New("checkout writer lock must live outside the checkout")
	}
	canonical, err := filepath.EvalSymlinks(checkout)
	if err != nil {
		return "", err
	}
	if err := makePrivateArtifactDir(dir); err != nil {
		return "", err
	}
	key := sha256.Sum256([]byte(canonical))
	return filepath.Join(dir, fmt.Sprintf("%x.lock", key)), nil
}

func statePathsOutsideCheckout(checkout string, paths ...string) bool {
	root, err := os.Stat(checkout)
	if err != nil {
		return false
	}
	for _, name := range paths {
		ancestor, err := existingStateAncestor(name)
		if err != nil {
			return false
		}
		for dir := ancestor; ; dir = filepath.Dir(dir) {
			info, err := os.Stat(dir)
			if err != nil || os.SameFile(info, root) {
				return false
			}
			if filepath.Dir(dir) == dir {
				break
			}
		}
	}
	return true
}

// Resolve an existing ancestor even when the state directory has never been
// created. A dangling symlink cannot establish a safe destination.
func existingStateAncestor(name string) (string, error) {
	resolved, err := filepath.EvalSymlinks(name)
	if !errors.Is(err, os.ErrNotExist) {
		return resolved, err
	}
	if _, err := os.Lstat(name); !errors.Is(err, os.ErrNotExist) {
		return "", errors.New("invalid state path")
	}
	parent := filepath.Dir(name)
	if parent == name {
		return "", err
	}
	return existingStateAncestor(parent)
}
