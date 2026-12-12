package panewire

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"sort"
	"strconv"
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
	if d.store != nil && d.store.Path() != "" {
		dbPath = d.store.Path()
	} else if dbPath == "" {
		dbPath = defaultDBPath()
	}
	dir := filepath.Join(filepath.Dir(dbPath), "goroutine-dumps")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}

	seq, err := nextGoroutineDumpSequence(dir)
	if err != nil {
		return "", err
	}
	name := fmt.Sprintf("goroutines-%09d-%s-%d.txt", seq, now.UTC().Format("20060102T150405.000Z"), os.Getpid())
	path := filepath.Join(dir, name)
	if err := publishGoroutineDump(dir, path, func(w io.Writer) error {
		return pprof.Lookup("goroutine").WriteTo(w, 2)
	}); err != nil {
		return "", err
	}
	d.pruneGoroutineDumps(dir)
	return path, nil
}

func publishGoroutineDump(dir, path string, render func(io.Writer) error) error {
	var buf bytes.Buffer
	if err := render(&buf); err != nil {
		return err
	}
	tmp, err := writeSyncedTemporaryFile(dir, ".goroutines-*.tmp", buf.Bytes(), 0o600)
	if err != nil {
		return err
	}
	if err := os.Link(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Remove(tmp); err != nil {
		return err
	}
	syncDirectoryBestEffort(dir)
	return nil
}

func nextGoroutineDumpSequence(dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	maxSeq := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		seq, ok := goroutineDumpSequence(entry.Name())
		if ok && seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq + 1, nil
}

func goroutineDumpSequence(name string) (int, bool) {
	if !strings.HasPrefix(name, "goroutines-") || !strings.HasSuffix(name, ".txt") {
		return 0, false
	}
	stem := strings.TrimSuffix(strings.TrimPrefix(name, "goroutines-"), ".txt")
	if len(stem) < 10 || stem[9] != '-' {
		return 0, false
	}
	for _, digit := range stem[:9] {
		if digit < '0' || digit > '9' {
			return 0, false
		}
	}
	seq, err := strconv.Atoi(stem[:9])
	if err != nil {
		return 0, false
	}
	return seq, true
}

// pruneGoroutineDumps removes every dump beyond the newest goroutineDumpKeep,
// oldest first. Sequence numbers order dumps independently of wall-clock time.
func (d *Daemon) pruneGoroutineDumps(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		d.cfg.Logger.Warn("goroutine dump prune failed", "err", err)
		return
	}
	type dump struct {
		name string
		seq  int
	}
	var dumps []dump
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "goroutines-") || !strings.HasSuffix(name, ".txt") {
			continue
		}
		seq, ok := goroutineDumpSequence(name)
		if !ok { // Legacy timestamp-only names count as sequence zero.
			seq = 0
		}
		dumps = append(dumps, dump{name: name, seq: seq})
	}
	if len(dumps) <= goroutineDumpKeep {
		return
	}
	sort.Slice(dumps, func(i, j int) bool {
		if dumps[i].seq != dumps[j].seq {
			return dumps[i].seq < dumps[j].seq
		}
		return dumps[i].name < dumps[j].name
	})
	for _, old := range dumps[:len(dumps)-goroutineDumpKeep] {
		path := filepath.Join(dir, old.name)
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
