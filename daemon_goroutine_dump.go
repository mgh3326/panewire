package panewire

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"sort"
	"strings"
	"syscall"
	"time"
)

// goroutineDumpKeep is how many dumps the daemon leaves in its dump directory.
const goroutineDumpKeep = 5

// writeGoroutineDump writes every goroutine's stack to a new file under
// <db dir>/goroutine-dumps/ and keeps the newest goroutineDumpKeep dumps. It is
// the answer to a node that stopped answering without being killed: the dump
// has to exist while the process is still alive, so SIGUSR1 can take one and
// the daemon keeps running (hk 8778).
func (d *Daemon) writeGoroutineDump(now time.Time) (string, error) {
	dbPath := d.cfg.DBPath
	if dbPath == "" {
		dbPath = defaultDBPath()
	}
	dir := filepath.Join(filepath.Dir(dbPath), "goroutine-dumps")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	name := fmt.Sprintf("goroutines-%s-%d.txt", now.UTC().Format("20060102T150405.000Z"), os.Getpid())
	path := filepath.Join(dir, name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	if err := pprof.Lookup("goroutine").WriteTo(f, 2); err != nil {
		_ = f.Close()
		return "", err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	d.pruneGoroutineDumps(dir)
	return path, nil
}

// pruneGoroutineDumps removes every dump beyond the newest goroutineDumpKeep,
// oldest first. Names carry a UTC timestamp, so sorting by name sorts by time.
func (d *Daemon) pruneGoroutineDumps(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		d.cfg.Logger.Warn("goroutine dump prune failed", "err", err)
		return
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if name := entry.Name(); strings.HasPrefix(name, "goroutines-") && strings.HasSuffix(name, ".txt") {
			names = append(names, name)
		}
	}
	if len(names) <= goroutineDumpKeep {
		return
	}
	sort.Strings(names)
	for _, name := range names[:len(names)-goroutineDumpKeep] {
		path := filepath.Join(dir, name)
		if err := os.Remove(path); err != nil {
			d.cfg.Logger.Warn("goroutine dump prune failed", "path", path, "err", err)
		}
	}
}

// startGoroutineDumpSignal writes a dump on each SIGUSR1 until ctx ends. The
// daemon keeps serving: unlike SIGQUIT, the signal never ends the process.
func (d *Daemon) startGoroutineDumpSignal(ctx context.Context) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGUSR1)
	go func() {
		defer signal.Stop(ch)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ch:
				path, err := d.writeGoroutineDump(time.Now())
				if err != nil {
					d.cfg.Logger.Warn("goroutine dump failed", "err", err)
					continue
				}
				d.cfg.Logger.Info("goroutine dump written", "path", path)
			}
		}
	}()
}
