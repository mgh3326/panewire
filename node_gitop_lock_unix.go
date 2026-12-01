//go:build darwin || linux

package panewire

import (
	"errors"
	"os"
	"syscall"
)

// tryNodeGitOpLock takes the clone's git-op lock once. A held lock reports
// errNodeGitOpBusy; the flock releases itself if the process dies.
func tryNodeGitOpLock(path string) (func(), error) {
	return tryNodeGitFileLock(path, os.O_CREATE|os.O_RDWR)
}

// Legacy adoption observes an existing checkout lock without creating a new
// file next to the configured path.
func tryExistingNodeGitOpLock(path string) (func(), error) {
	release, err := tryNodeGitFileLock(path, os.O_RDWR)
	if errors.Is(err, os.ErrNotExist) {
		return func() {}, nil
	}
	return release, err
}

func tryArtifactStoreLock(path string) (*os.File, func(), error) {
	file, err := openNodeGitFileLock(path, os.O_CREATE|os.O_RDWR)
	if err != nil {
		return nil, nil, err
	}
	// Close only our descriptor. A surviving hook can hold the same flock
	// through its inherited descriptor after this process exits.
	return file, func() { _ = file.Close() }, nil
}

func tryNodeGitFileLock(path string, flags int) (func(), error) {
	file, err := openNodeGitFileLock(path, flags)
	if err != nil {
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		file.Close()
	}, nil
}

func openNodeGitFileLock(path string, flags int) (*os.File, error) {
	file, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errNodeGitOpBusy
		}
		return nil, err
	}
	return file, nil
}

func prepareArtifactHookLock() bool {
	var info syscall.Stat_t
	if err := syscall.Fstat(3, &info); err != nil || info.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return false
	}
	syscall.CloseOnExec(3)
	return true
}
