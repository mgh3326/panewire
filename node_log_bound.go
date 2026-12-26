package panewire

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

// The node's stderr is a file when launchd opens it (deploy/dev.panewire.panewired.plist,
// StandardErrorPath), and nothing shortens it. The node checks its own
// descriptor 2 at start and then hourly. When it is a regular file opened with
// O_APPEND and larger than nodeLogBoundLimit, the last nodeLogBoundLimit bytes
// move to <path>.1 and the live file is truncated, so about 128 MiB stay per
// node at most. Any other descriptor (journal, pipe, terminal) is left alone.
// Runbook: docs/runbooks/node-restart.md, "The stderr log".
const (
	nodeLogBoundLimit = 64 << 20
	nodeLogBoundEvery = time.Hour
)

// nodeStderrBound is one node process's check of its stderr. limit is the
// ceiling: the daemon sets nodeLogBoundLimit, a test a small one. The WARN for
// a file not opened with O_APPEND is logged once per process.
type nodeStderrBound struct {
	limit          int64
	logger         *slog.Logger
	warnedNoAppend bool
}

// checkStderr is the daemon's pass over descriptor 2.
func (b *nodeStderrBound) checkStderr() {
	b.checkDescriptor(os.Stderr, nodeStderrPath)
}

// checkDescriptor is checkStderr with the path resolver passed in. The
// descriptor is looked at first: a pipe, a socket or a terminal is left alone
// without asking the OS for its path, which fails there (darwin F_GETPATH
// returns EBADF on a pipe) and would log a WARN every pass.
func (b *nodeStderrBound) checkDescriptor(f *os.File, resolve func() (string, error)) {
	info, err := f.Stat()
	if err != nil {
		b.logger.Warn("node stderr unreadable; log not bounded", "error", err)
		return
	}
	if !info.Mode().IsRegular() || info.Size() <= b.limit {
		return
	}
	path, err := resolve()
	if err != nil {
		b.logger.Warn("node stderr path unknown; log not bounded", "error", err)
		return
	}
	b.check(f, path)
}

// check is one pass over f, the node's stderr, whose OS name is path. It acts
// only when f is a regular file larger than b.limit and opened with O_APPEND.
// Every other case, and every failure, leaves f and path untouched; a failure
// logs one WARN and the next pass tries again.
func (b *nodeStderrBound) check(f *os.File, path string) {
	info, err := f.Stat()
	if err != nil {
		b.logger.Warn("node stderr unreadable; log not bounded", "error", err)
		return
	}
	if !info.Mode().IsRegular() || info.Size() <= b.limit {
		return
	}
	flags, err := fileStatusFlags(f)
	if err != nil {
		b.logger.Warn("node stderr flags unreadable; log not bounded", "error", err)
		return
	}
	if flags&unix.O_APPEND == 0 {
		if !b.warnedNoAppend {
			b.warnedNoAppend = true
			b.logger.Warn("node stderr log is over its ceiling but not opened with O_APPEND; not bounded", "size", info.Size(), "limit", b.limit)
		}
		return
	}
	if !namesFile(path, info) {
		b.logger.Warn("node stderr path does not name the open log; log not bounded", "path", path)
		return
	}
	if err := b.rotate(f, info, path); err != nil {
		b.logger.Warn("node log rotation failed; log not truncated, next check retries", "path", path, "error", err)
	}
}

// rotate keeps the last b.limit bytes of f, from the first line start in that
// window, in <path>.1, then truncates f to 0 through the descriptor. Lines
// another process appends between the copy and the truncate are lost. That is
// accepted: the node holds no lock the writers respect.
func (b *nodeStderrBound) rotate(f *os.File, info os.FileInfo, path string) error {
	kept, err := keptTail(path, info, b.limit)
	if err != nil {
		return err
	}
	part := path + ".1"
	if err := replaceFileAtomically(part, "."+filepath.Base(part)+"-*", kept, info.Mode().Perm()); err != nil {
		return err
	}
	// A log moved or replaced since the first check must not be emptied.
	if !namesFile(path, info) {
		return errors.New("log path changed during the copy")
	}
	if err := f.Truncate(0); err != nil {
		return err
	}
	// Written through f, so the first line of the emptied log is this record.
	slog.New(slog.NewTextHandler(f, nil)).Info("node log rotated",
		"bytes_before", info.Size(), "bytes_kept", len(kept), "name", filepath.Base(part))
	return nil
}

// keptTail returns the bytes a rotation keeps: from the first line start at or
// after size-limit to size. It reads through a fresh handle, which must name
// the same file as info, and at most limit+1 bytes: the byte before the window
// says whether the window begins on a line start. With no line start in the
// window, nothing is kept and the result is empty, which is the exact tail.
func keptTail(path string, info os.FileInfo, limit int64) ([]byte, error) {
	src, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	opened, err := src.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(opened, info) {
		return nil, errors.New("log path changed before the copy")
	}
	size := info.Size()
	start := size - limit - 1
	window := make([]byte, size-start)
	if _, err := src.ReadAt(window, start); err != nil {
		return nil, err
	}
	newline := bytes.IndexByte(window, '\n')
	if newline < 0 {
		return nil, nil
	}
	return window[newline+1:], nil
}

// namesFile reports whether path names the file info describes right now.
func namesFile(path string, info os.FileInfo) bool {
	now, err := os.Stat(path)
	return err == nil && os.SameFile(now, info)
}

// fileStatusFlags returns the open-file status flags of f (F_GETFL).
func fileStatusFlags(f *os.File) (int, error) {
	raw, err := f.SyscallConn()
	if err != nil {
		return 0, err
	}
	var flags int
	var flagErr error
	if err := raw.Control(func(fd uintptr) {
		flags, flagErr = unix.FcntlInt(fd, unix.F_GETFL, 0)
	}); err != nil {
		return 0, err
	}
	return flags, flagErr
}

// runNodeLogBound is the stderr check loop, started by Daemon.Start whether or
// not a hub is configured: one pass at start, then one per hour, stopped by
// ctx. The plist as shipped passes no --hub-url, so a loop that lived under the
// hub client would never run there. It is not a node loop-ledger row: that row
// set is the heartbeat contract.
func (d *Daemon) runNodeLogBound(ctx context.Context) {
	pass := d.nodeLogBoundPass
	if pass == nil {
		bound := &nodeStderrBound{limit: nodeLogBoundLimit, logger: slog.Default()}
		pass = func(context.Context) { bound.checkStderr() }
	}
	ticks := d.nodeLogBoundTicks
	if ticks == nil {
		ticker := time.NewTicker(nodeLogBoundEvery)
		defer ticker.Stop()
		ticks = ticker.C
	}
	if ctx.Err() != nil {
		return
	}
	pass(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			pass(ctx)
		}
	}
}
