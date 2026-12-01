//go:build darwin || linux

package panewire

import (
	"errors"
	"os"
	"syscall"
	"time"
)

const releaseSpawnFenceName = "spawn-admission.lock"

// A launched spawn holds the shared side through its durable result. The
// activation owner takes the exclusive side before its final census, then
// publishes an intent before letting a successor process adopt the hold.
func lockReleaseSpawnFence(dir string, exclusive bool) (func(), error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.OpenFile(releaseSpawnFenceName, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		file.Close()
		return nil, errors.New("unsafe release spawn fence")
	}
	mode := syscall.LOCK_SH
	if exclusive {
		mode = syscall.LOCK_EX
	}
	if err := syscall.Flock(int(file.Fd()), mode|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, err
	}
	return func() { _ = file.Close() }, nil
}

// releaseSpawnAdmission is called before the node counts a launch. Once a
// profile is present, unreadable state and unfinished intent fence new work.
func releaseSpawnAdmission() (unlock func(), retry time.Duration) {
	config, err := loadNodeReleaseEnrollment()
	if err != nil {
		return nil, time.Second
	}
	if config.Store == "" {
		return func() {}, 0
	}
	store := releaseArtifactStore{root: config.Store}
	if err := store.ensureReleaseDirectory(); err != nil {
		return nil, time.Second
	}
	unlock, err = lockReleaseSpawnFence(store.releaseDir(), false)
	if err != nil {
		return nil, time.Second
	}
	intent, err := store.hostIntent()
	if err != nil || intent != nil && intent.Phase != releaseTerminal && intent.Phase != releaseStaged {
		unlock()
		return nil, time.Second
	}
	return unlock, 0
}
