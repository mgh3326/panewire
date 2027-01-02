package panewire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/panewire/internal/cmdoutput"
	"github.com/mgh3326/panewire/internal/textbound"
)

// The daemon watchdog's child side (daemon_watchdog.go has the daemon's). It
// opens no store, socket or hub connection, reads no configuration or
// credential, and starts no process but the one sample. It counts its own
// ticks and not the clock, so after sleep, or while it is stopped together with
// the daemon, no time has passed for it.
const (
	daemonWatchdogTick = 30 * time.Second
	// daemonWatchdogSilentTicks is ten minutes of ticks with no byte.
	daemonWatchdogSilentTicks   = 20
	daemonWatchdogSampleLimit   = time.Minute
	daemonWatchdogSampleReap    = 5 * time.Second
	daemonWatchdogSamplesKept   = 3
	daemonWatchdogSamplePrefix  = "sample-"
	daemonWatchdogSampleSuffix  = ".txt"
	daemonWatchdogSampleStamp   = "20060102T150405.000Z"
	daemonWatchdogPartialSample = ".sample-partial"
)

// daemonWatchdogRule is what the child does with what it sees.
type daemonWatchdogRule struct {
	pid    int // the daemon: the process that started the child
	ticks  <-chan time.Time
	beats  <-chan struct{} // a value per read that got bytes; closed at end of file
	parent func() int      // the kernel's parent id of the child, now
	sample func(ctx context.Context, pid int, path string) error
	after  func(time.Duration) <-chan time.Time
	kill   func(pid int) error
	now    func() time.Time
	dir    string
	logger *slog.Logger
}

// run returns when the child is to exit.
func (r daemonWatchdogRule) run() {
	silent, heard := 0, false
	for {
		select {
		case _, open := <-r.beats:
			if !open {
				return // the daemon ended or was replaced
			}
			silent, heard = 0, true
		case <-r.ticks:
			// A byte already waiting came before this tick.
			select {
			case _, open := <-r.beats:
				if !open {
					return
				}
				silent, heard = 0, true
			default:
			}
			if r.parent() != r.pid {
				return
			}
			if heard {
				heard = false
				continue
			}
			if silent++; silent < daemonWatchdogSilentTicks {
				continue
			}
			if !r.act(silent) {
				return
			}
			silent, heard = 0, true
		}
	}
}

// act samples the silent daemon and ends it. It reports whether the child goes
// on watching: only when a byte arrived while the sample ran, which makes the
// daemon a slow one and not a stuck one. A signal goes to r.pid only, and only
// while it is the parent, read directly before.
func (r daemonWatchdogRule) act(silent int) (watch bool) {
	if r.parent() != r.pid {
		return false
	}
	r.logger.Error("daemon watchdog: the daemon is silent; sampling it and ending it", "pid", r.pid, "silent_ticks", silent)
	path, err := r.saveSample()
	if err != nil {
		r.logger.Warn("daemon watchdog: sample failed", "file", path, "error", err)
	}
	select {
	case _, open := <-r.beats:
		if !open {
			return false
		}
		r.logger.Warn("daemon watchdog: a byte arrived during the sample; not ending the daemon", "pid", r.pid)
		return true
	default:
	}
	if r.parent() != r.pid {
		return false
	}
	if err := r.kill(r.pid); err != nil {
		r.logger.Error("daemon watchdog: the daemon was not ended", "pid", r.pid, "error", err)
	}
	return false
}

// saveSample takes a sample into a new file of r.dir, keeping the newest three.
// A failed or late sample is written down in the file, which exists either way.
func (r daemonWatchdogRule) saveSample() (string, error) {
	path := filepath.Join(r.dir, fmt.Sprintf("%s%s-%d%s", daemonWatchdogSamplePrefix, r.now().UTC().Format(daemonWatchdogSampleStamp), r.pid, daemonWatchdogSampleSuffix))
	if err := os.MkdirAll(r.dir, 0o700); err != nil {
		return path, err
	}
	partial := filepath.Join(r.dir, daemonWatchdogPartialSample)
	_ = os.Remove(partial)
	defer os.Remove(partial)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.sample(ctx, r.pid, partial) }()
	var sampleErr error
	select {
	case sampleErr = <-done:
	case <-r.after(daemonWatchdogSampleLimit):
		sampleErr = fmt.Errorf("sample did not end within %s", daemonWatchdogSampleLimit)
		cancel()
		// Give the kill time to reach the sampler; never wait for it longer.
		select {
		case <-done:
		case <-r.after(daemonWatchdogSampleReap):
		}
	}
	report, readErr := os.ReadFile(partial)
	if errors.Is(readErr, os.ErrNotExist) {
		readErr = nil // the sampler wrote nothing
	}
	if sampleErr != nil {
		report = fmt.Appendf(report, "\ndaemon watchdog: sample failed: %v\n", sampleErr)
	}
	writeErr := replaceFileAtomically(path, ".sample-*", report, 0o600)
	samples := daemonWatchdogSamples(r.dir)
	for _, old := range samples[:max(0, len(samples)-daemonWatchdogSamplesKept)] {
		_ = os.Remove(filepath.Join(r.dir, old))
	}
	return path, errors.Join(sampleErr, readErr, writeErr)
}

// daemonWatchdogSamples lists the sample files in dir, oldest first.
func daemonWatchdogSamples(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var names []string
	for _, entry := range entries {
		if _, ok := daemonWatchdogSampleTime(entry.Name()); ok && entry.Type().IsRegular() {
			names = append(names, entry.Name())
		}
	}
	slices.Sort(names) // the name starts with the time
	return names
}

// daemonWatchdogSampleTime reads when a sample was taken from its name.
func daemonWatchdogSampleTime(name string) (time.Time, bool) {
	rest, prefixed := strings.CutPrefix(name, daemonWatchdogSamplePrefix)
	rest, suffixed := strings.CutSuffix(rest, daemonWatchdogSampleSuffix)
	stamp, _, cut := strings.Cut(rest, "-")
	if !prefixed || !suffixed || !cut {
		return time.Time{}, false
	}
	taken, err := time.Parse(daemonWatchdogSampleStamp, stamp)
	return taken, err == nil
}

// runDaemonSample writes a three-second sample of pid to path (macOS).
func runDaemonSample(ctx context.Context, pid int, path string) error {
	cmd := exec.CommandContext(ctx, "/usr/bin/sample", strconv.Itoa(pid), "3", "-file", path)
	cmd.WaitDelay = daemonWatchdogSampleReap
	_, stderr, err := cmdoutput.Run(cmd)
	if err != nil {
		return fmt.Errorf("%w: %s", err, textbound.SuffixWithin(strings.TrimSpace(string(stderr)), 400))
	}
	return nil
}

// readDaemonWatchdogBeats turns reads of the pipe into beats and closes beats
// at end of file.
func readDaemonWatchdogBeats(pipe *os.File, beats chan<- struct{}) {
	defer close(beats)
	buffer := make([]byte, 64)
	for {
		n, err := pipe.Read(buffer)
		if n > 0 {
			select {
			case beats <- struct{}{}:
			default: // one is already waiting
			}
		}
		if err != nil {
			return
		}
	}
}

// runDaemonWatchdogChild is `panewire _daemon-watchdog PID DIR`, which only the
// daemon runs: PID is the daemon, DIR is where samples go, and descriptor 3 is
// the read end of the heartbeat pipe.
func runDaemonWatchdogChild(args []string) int {
	if len(args) != 2 {
		return ExitUsage
	}
	pid, err := strconv.Atoi(args[0])
	if err != nil || pid <= 1 || !filepath.IsAbs(args[1]) {
		return ExitUsage
	}
	pipe := os.NewFile(3, "daemon watchdog pipe")
	if info, err := pipe.Stat(); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
		return ExitUsage
	}
	defer pipe.Close()
	syscall.CloseOnExec(3)
	// A closed stderr must not end the child before it has ended the daemon.
	signal.Ignore(syscall.SIGPIPE)
	beats := make(chan struct{}, 1)
	go readDaemonWatchdogBeats(pipe, beats)
	ticker := time.NewTicker(daemonWatchdogTick)
	defer ticker.Stop()
	daemonWatchdogRule{
		pid: pid, ticks: ticker.C, beats: beats, parent: os.Getppid,
		sample: runDaemonSample, after: time.After,
		kill: func(pid int) error { return syscall.Kill(pid, syscall.SIGKILL) },
		now:  time.Now, dir: args[1], logger: slog.Default(),
	}.run()
	return ExitOK
}
