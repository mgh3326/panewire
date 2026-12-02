package panewire

import (
	"errors"
	"os"
	"syscall"
	"time"
)

const releaseSpawnFenceName = "spawn-admission.lock"

// lockReleaseSpawnFence takes the durable per-executable hold, a flock on a
// path inside the artifact store. A launched spawn holds the shared side
// through its durable result. The activation owner takes the exclusive side
// before its final census and keeps it until the supervisor acknowledges the
// handoff; the durable intent then keeps the fence closed.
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

// releaseSpawnAdmission is called by the node's admission before it counts a
// launch. With no enrollment it admits at once. Once a profile is present,
// unreadable state and an unfinished intent fence new work; the caller
// retries after retry.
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
