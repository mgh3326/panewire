package panewire

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// The daemon watchdog (macOS only). A process that stands still cannot notice
// it: when no goroutine runs, no check inside the daemon runs either. So the
// daemon starts one child of its own binary and writes it a byte every 10 s,
// and the child ends a daemon that has been silent for ten minutes of the
// child's own ticks (daemon_watchdog_child.go).
// Contract: docs/config.md, "Node daemon watchdog".
//
// This file is the daemon's side: start, heartbeat, restart and stop.
const (
	// daemonWatchdogCommand is the hidden subcommand the child runs.
	daemonWatchdogCommand = "_daemon-watchdog"
	daemonWatchdogEnv     = "PANEWIRE_DAEMON_WATCHDOG"
	// daemonWatchdogDirName holds the samples and the last start, beside the
	// database like the goroutine dumps.
	daemonWatchdogDirName   = "daemon-watchdog"
	daemonWatchdogLastStart = "last-start"

	daemonWatchdogBeatEvery      = 10 * time.Second
	daemonWatchdogRestartDelay   = time.Minute
	daemonWatchdogRestartSpacing = 10 * time.Minute
)

// daemonWatchdogChild is one started child.
type daemonWatchdogChild struct {
	pipe *os.File     // the write end; the child holds the read end
	wait func() error // returns once the child has ended
	pid  int
}

type daemonWatchdogDeps struct {
	launch func(dir string) (daemonWatchdogChild, error)
	// beats returns the heartbeat's ticks and what releases them.
	beats  func() (<-chan time.Time, func())
	after  func(time.Duration) <-chan time.Time
	now    func() time.Time
	logger *slog.Logger
}

func newDaemonWatchdogDeps(logger *slog.Logger) daemonWatchdogDeps {
	return daemonWatchdogDeps{
		launch: launchDaemonWatchdogChild,
		beats: func() (<-chan time.Time, func()) {
			ticker := time.NewTicker(daemonWatchdogBeatEvery)
			return ticker.C, ticker.Stop
		},
		after:  time.After,
		now:    time.Now,
		logger: logger,
	}
}

// daemonWatchdogStarter is what Daemon.Start calls with its state directory;
// what that returns is what Daemon.Stop calls. Only macOS has one: elsewhere it
// is nil, so there is no child and no pipe. setting is the value of
// PANEWIRE_DAEMON_WATCHDOG; "off" starts no child and still reports a sample.
func daemonWatchdogStarter(goos, setting string, deps daemonWatchdogDeps) func(stateDir string) (stop func()) {
	if goos != "darwin" {
		return nil
	}
	return func(stateDir string) func() {
		dir := filepath.Join(stateDir, daemonWatchdogDirName)
		reportDaemonWatchdogSamples(dir, deps.logger, deps.now())
		if setting == "off" {
			return func() {}
		}
		return superviseDaemonWatchdog(dir, deps)
	}
}

// reportDaemonWatchdogSamples warns once when a sample was taken since the
// last start, then records this start.
func reportDaemonWatchdogSamples(dir string, logger *slog.Logger, now time.Time) {
	marker := filepath.Join(dir, daemonWatchdogLastStart)
	var last time.Time
	raw, err := os.ReadFile(marker)
	if err == nil {
		last, err = time.Parse(time.RFC3339Nano, strings.TrimSpace(string(raw)))
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		logger.Warn("daemon watchdog: last start unreadable", "file", marker, "error", err)
	}
	if samples := daemonWatchdogSamples(dir); len(samples) > 0 {
		newest := samples[len(samples)-1]
		if taken, ok := daemonWatchdogSampleTime(newest); ok && taken.After(last) {
			logger.Warn("daemon watchdog: a sample was taken since the last start", "file", filepath.Join(dir, newest))
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		logger.Warn("daemon watchdog: state directory unavailable", "dir", dir, "error", err)
		return
	}
	if err := replaceFileAtomically(marker, ".last-start-*", []byte(now.UTC().Format(time.RFC3339Nano)+"\n"), 0o600); err != nil {
		logger.Warn("daemon watchdog: last start not recorded", "file", marker, "error", err)
	}
}

// daemonWatchdogSupervisor keeps one child alive while the daemon lives.
type daemonWatchdogSupervisor struct {
	daemonWatchdogDeps
	dir  string
	done chan struct{} // closed by stop

	// mu orders stop against a restart. The heartbeat never takes it.
	mu      sync.Mutex
	pipe    *os.File
	stopped bool
}

// superviseDaemonWatchdog starts the child and returns what stops it. A child
// that cannot start leaves the daemon as it was, with one warning.
func superviseDaemonWatchdog(dir string, deps daemonWatchdogDeps) (stop func()) {
	first, err := deps.launch(dir)
	if err != nil {
		deps.logger.Warn("daemon watchdog not started; the daemon runs without it", "error", err)
		return func() {}
	}
	s := &daemonWatchdogSupervisor{daemonWatchdogDeps: deps, dir: dir, done: make(chan struct{}), pipe: first.pipe}
	go s.run(first)
	return s.stop
}

// stop closes the pipe, whose end of file ends the child. It waits for nothing.
func (s *daemonWatchdogSupervisor) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	s.stopped = true
	close(s.done)
	_ = s.pipe.Close()
}

// adopt takes the pipe of a restarted child. After stop it closes the pipe
// instead, which ends that child too.
func (s *daemonWatchdogSupervisor) adopt(pipe *os.File) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		_ = pipe.Close()
		return false
	}
	s.pipe = pipe
	return true
}

func (s *daemonWatchdogSupervisor) isStopped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped
}

// run feeds the child and starts it again after it ends: after a minute, and
// at most once per ten minutes.
func (s *daemonWatchdogSupervisor) run(child daemonWatchdogChild) {
	var restarted time.Time
	for {
		err := s.feed(child)
		if s.isStopped() {
			return
		}
		s.logger.Warn("daemon watchdog ended; starting it again", "error", err)
		for {
			delay := daemonWatchdogRestartDelay
			if !restarted.IsZero() {
				delay = max(delay, restarted.Add(daemonWatchdogRestartSpacing).Sub(s.now()))
			}
			select {
			case <-s.done:
				return
			case <-s.after(delay):
			}
			restarted = s.now()
			next, err := s.launch(s.dir)
			if err != nil {
				s.logger.Warn("daemon watchdog not started again", "error", err)
				continue
			}
			if !s.adopt(next.pipe) {
				_ = next.wait()
				return
			}
			child = next
			break
		}
	}
}

// feed writes heartbeats to child until it has ended.
func (s *daemonWatchdogSupervisor) feed(child daemonWatchdogChild) error {
	ticks, release := s.beats()
	defer release()
	ended := make(chan struct{})
	go writeDaemonWatchdogBeats(child.pipe, ticks, ended)
	err := child.wait()
	close(ended)
	_ = child.pipe.Close()
	return err
}

// writeDaemonWatchdogBeats writes one byte at each tick. It does nothing else:
// it takes no lock and reads no store and no network, so load or a stuck store
// never stops it.
func writeDaemonWatchdogBeats(pipe *os.File, ticks <-chan time.Time, done <-chan struct{}) {
	raw, err := pipe.SyscallConn()
	if err != nil {
		return
	}
	beat := []byte{1}
	for {
		select {
		case <-done:
			return
		case <-ticks:
			// The pipe is non-blocking and the callback never asks to wait, so
			// a full pipe drops the byte.
			_ = raw.Write(func(fd uintptr) bool {
				_, _ = syscall.Write(int(fd), beat)
				return true
			})
		}
	}
}

// launchDaemonWatchdogChild runs this binary as the child of this process. The
// write end stays close-on-exec, as os.Pipe makes it, so no other child of the
// daemon inherits it and the end of file comes. The child gets no environment,
// and the daemon's stderr for its one log line.
func launchDaemonWatchdogChild(dir string) (daemonWatchdogChild, error) {
	executable, err := os.Executable()
	if err != nil {
		return daemonWatchdogChild{}, err
	}
	read, write, err := os.Pipe()
	if err != nil {
		return daemonWatchdogChild{}, err
	}
	defer read.Close()
	cmd := exec.Command(executable, daemonWatchdogCommand, strconv.Itoa(os.Getpid()), dir)
	cmd.Dir = "/" // it must not hold a worktree or a checkout as its directory
	cmd.Env = []string{}
	cmd.Stderr = os.Stderr
	cmd.ExtraFiles = []*os.File{read} // descriptor 3 in the child
	if err := cmd.Start(); err != nil {
		_ = write.Close()
		return daemonWatchdogChild{}, err
	}
	return daemonWatchdogChild{pipe: write, wait: cmd.Wait, pid: cmd.Process.Pid}, nil
}
