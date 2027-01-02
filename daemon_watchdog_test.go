package panewire

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const watchdogTestDaemonPID = 4242

// watchdogRuleFixture runs the child's rule with its tick, clock, sampler,
// parent id and kill in the test's hands.
type watchdogRuleFixture struct {
	t                *testing.T
	dir              string
	ticks            chan time.Time
	beats            chan struct{}
	done             chan struct{}
	endOnce          sync.Once
	log              *syncBuffer
	parent           atomic.Int64
	checks           atomic.Int64 // reads of the parent id
	sample           func(ctx context.Context, pid int, path string) error
	late             bool // the sample's limit passes at once
	samples          atomic.Int32
	mu               sync.Mutex
	kills            []int
	limits           []time.Duration
	clock            time.Time
	sampleAtKill     []string
	sampleTextAtKill string
}

func newWatchdogRuleFixture(t *testing.T) *watchdogRuleFixture {
	t.Helper()
	f := &watchdogRuleFixture{
		t: t, dir: filepath.Join(t.TempDir(), daemonWatchdogDirName),
		ticks: make(chan time.Time), beats: make(chan struct{}, 1), done: make(chan struct{}),
		log: &syncBuffer{}, clock: time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC),
	}
	f.parent.Store(watchdogTestDaemonPID)
	f.sample = func(_ context.Context, _ int, path string) error {
		return os.WriteFile(path, []byte("call graph\n"), 0o600)
	}
	return f
}

func (f *watchdogRuleFixture) start() {
	rule := daemonWatchdogRule{
		pid: watchdogTestDaemonPID, ticks: f.ticks, beats: f.beats, dir: f.dir,
		parent: func() int {
			f.checks.Add(1)
			return int(f.parent.Load())
		},
		sample: func(ctx context.Context, pid int, path string) error {
			f.samples.Add(1)
			if pid != watchdogTestDaemonPID {
				return errors.New("sample of another process")
			}
			return f.sample(ctx, pid, path)
		},
		after: func(limit time.Duration) <-chan time.Time {
			f.mu.Lock()
			f.limits = append(f.limits, limit)
			f.mu.Unlock()
			passed := make(chan time.Time, 1)
			if f.late {
				passed <- f.clock
			}
			return passed
		},
		kill: func(pid int) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.kills = append(f.kills, pid)
			f.sampleAtKill = daemonWatchdogSamples(f.dir)
			if len(f.sampleAtKill) > 0 {
				raw, _ := os.ReadFile(filepath.Join(f.dir, f.sampleAtKill[len(f.sampleAtKill)-1]))
				f.sampleTextAtKill = string(raw)
			}
			return nil
		},
		now:    func() time.Time { return f.clock },
		logger: slog.New(slog.NewTextHandler(f.log, nil)),
	}
	go func() {
		defer close(f.done)
		rule.run()
	}()
	f.t.Cleanup(f.end)
}

// tick delivers n ticks and returns once the last one has read the pipe and
// the parent id, so what the test does next comes after it.
func (f *watchdogRuleFixture) tick(n int) {
	f.t.Helper()
	for i := range n {
		before := f.checks.Load()
		select {
		case f.ticks <- f.clock:
		case <-f.done:
			f.t.Fatalf("the child ended before tick %d of %d", i+1, n)
		case <-time.After(5 * time.Second):
			f.t.Fatalf("the child took no tick %d of %d", i+1, n)
		}
		eventually(f.t, 5*time.Second, "the tick's parent check", func() bool { return f.checks.Load() > before })
	}
}

// beat puts a byte on the pipe and returns once the child has taken it.
func (f *watchdogRuleFixture) beat() {
	f.t.Helper()
	f.beats <- struct{}{}
	eventually(f.t, 5*time.Second, "the child to take the byte", func() bool { return len(f.beats) == 0 })
}

func (f *watchdogRuleFixture) exited() {
	f.t.Helper()
	select {
	case <-f.done:
	case <-time.After(5 * time.Second):
		f.t.Fatal("the child did not end")
	}
}

// end closes the pipe and waits for the child, so every tick before it has been
// handled.
func (f *watchdogRuleFixture) end() {
	f.endOnce.Do(func() { close(f.beats) })
	f.exited()
}

func (f *watchdogRuleFixture) killed() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.kills)
}

func (f *watchdogRuleFixture) wantNothingDone() {
	f.t.Helper()
	if kills, samples := f.killed(), f.samples.Load(); len(kills) != 0 || samples != 0 {
		f.t.Fatalf("kills = %v, samples = %d, want none; log:\n%s", kills, samples, f.log.String())
	}
}

// Row "a byte": the count goes back to zero.
func TestDaemonWatchdogByteAfterNineteenSilentTicksResetsTheCount(t *testing.T) {
	f := newWatchdogRuleFixture(t)
	f.start()
	f.tick(19)
	f.beat()
	// The first tick after a byte is not silent, so 19 more silent ones follow.
	f.tick(20)
	f.beat() // taken once the 20th tick is handled
	f.wantNothingDone()
	// That byte starts over again: 1 tick that heard it and 20 silent ones.
	f.tick(21)
	f.exited()
	if got := f.killed(); !slices.Equal(got, []int{watchdogTestDaemonPID}) {
		t.Fatalf("kills = %v", got)
	}
}

// Row "end of file": the child exits.
func TestDaemonWatchdogEndOfFileEndsTheChild(t *testing.T) {
	f := newWatchdogRuleFixture(t)
	f.start()
	f.tick(19)
	f.end()
	f.wantNothingDone()
}

// Row "a tick with no byte since the last one": the count rises by one.
func TestDaemonWatchdogOnlyTicksWithNoByteAreCounted(t *testing.T) {
	f := newWatchdogRuleFixture(t)
	f.start()
	for range 3 * daemonWatchdogSilentTicks {
		f.beat()
		f.tick(1)
	}
	f.tick(daemonWatchdogSilentTicks - 1)
	f.end()
	f.wantNothingDone()
}

// Row "count 20": act.
func TestDaemonWatchdogTwentySilentTicksSampleAndKill(t *testing.T) {
	if got := daemonWatchdogSilentTicks * daemonWatchdogTick; got != 10*time.Minute {
		t.Fatalf("silence before acting = %s, want 10m", got)
	}
	f := newWatchdogRuleFixture(t)
	f.start()
	f.tick(19)
	f.wantNothingDone()
	f.tick(1)
	f.exited()
	if got := f.killed(); !slices.Equal(got, []int{watchdogTestDaemonPID}) {
		t.Fatalf("kills = %v", got)
	}
	want := "sample-20270102T100000.000Z-4242.txt"
	if !slices.Equal(f.sampleAtKill, []string{want}) || f.sampleTextAtKill != "call graph\n" {
		t.Fatalf("sample files at the kill = %v %q", f.sampleAtKill, f.sampleTextAtKill)
	}
	info, err := os.Stat(filepath.Join(f.dir, want))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("sample file: %v %v", info, err)
	}
	if !slices.Equal(f.limits, []time.Duration{time.Minute}) {
		t.Fatalf("sample limits = %v", f.limits)
	}
	logged := f.log.lines("daemon watchdog")
	if len(logged) != 1 || !strings.Contains(logged[0], "pid=4242") || !strings.Contains(logged[0], "silent_ticks=20") {
		t.Fatalf("log = %q", logged)
	}
}

// Row "its parent is no longer the process that started it": exit, never act.
func TestDaemonWatchdogAnotherParentEndsTheChildWithoutActing(t *testing.T) {
	f := newWatchdogRuleFixture(t)
	f.start()
	f.tick(19)
	f.beat()
	f.tick(20)
	f.beat()
	f.parent.Store(1)
	f.tick(1)
	f.exited()
	f.wantNothingDone()
}

func TestDaemonWatchdogParentChangedBeforeTheKillSendsNoSignal(t *testing.T) {
	f := newWatchdogRuleFixture(t)
	f.sample = func(context.Context, int, string) error {
		f.parent.Store(1) // after the count, before the kill
		return nil
	}
	f.start()
	f.tick(20)
	f.exited()
	if got := f.killed(); len(got) != 0 || f.samples.Load() != 1 {
		t.Fatalf("kills = %v, samples = %d", got, f.samples.Load())
	}
}

func TestDaemonWatchdogFailedOrHangingSampleStillKills(t *testing.T) {
	t.Run("failed", func(t *testing.T) {
		f := newWatchdogRuleFixture(t)
		f.sample = func(context.Context, int, string) error { return errors.New("no task port") }
		f.start()
		f.tick(20)
		f.exited()
		if got := f.killed(); !slices.Equal(got, []int{watchdogTestDaemonPID}) {
			t.Fatalf("kills = %v", got)
		}
		if !strings.Contains(f.sampleTextAtKill, "sample failed: no task port") {
			t.Fatalf("sample file = %q", f.sampleTextAtKill)
		}
	})
	t.Run("hanging", func(t *testing.T) {
		f := newWatchdogRuleFixture(t)
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		f.late = true
		f.sample = func(context.Context, int, string) error {
			<-release // ignores its context, as a sampler stuck in the kernel would
			return nil
		}
		f.start()
		f.tick(20)
		f.exited()
		if got := f.killed(); !slices.Equal(got, []int{watchdogTestDaemonPID}) {
			t.Fatalf("kills = %v", got)
		}
		if !strings.Contains(f.sampleTextAtKill, "did not end within 1m0s") {
			t.Fatalf("sample file = %q", f.sampleTextAtKill)
		}
	})
}

// A daemon that runs again while it is sampled was slow, not stuck.
func TestDaemonWatchdogByteDuringTheSampleCallsOffTheKill(t *testing.T) {
	t.Run("byte", func(t *testing.T) {
		f := newWatchdogRuleFixture(t)
		f.sample = func(context.Context, int, string) error {
			if f.samples.Load() == 1 {
				f.beats <- struct{}{}
			}
			return nil
		}
		f.start()
		f.tick(20)
		// The child goes on watching, from zero.
		f.tick(20)
		if got := f.killed(); len(got) != 0 {
			t.Fatalf("kills = %v", got)
		}
		f.tick(1)
		f.exited()
		if got := f.killed(); !slices.Equal(got, []int{watchdogTestDaemonPID}) || f.samples.Load() != 2 {
			t.Fatalf("kills = %v, samples = %d", got, f.samples.Load())
		}
	})
	t.Run("end of file", func(t *testing.T) {
		f := newWatchdogRuleFixture(t)
		f.sample = func(context.Context, int, string) error {
			f.endOnce.Do(func() { close(f.beats) })
			return nil
		}
		f.start()
		f.tick(20)
		f.exited()
		if got := f.killed(); len(got) != 0 {
			t.Fatalf("kills = %v", got)
		}
	})
}

func TestDaemonWatchdogKeepsTheNewestThreeSamples(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	rule := daemonWatchdogRule{
		pid: 7, dir: dir, now: func() time.Time { return now },
		after:  func(time.Duration) <-chan time.Time { return nil },
		sample: func(context.Context, int, string) error { return nil },
	}
	if err := os.WriteFile(filepath.Join(dir, daemonWatchdogLastStart), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var names []string
	for range 5 {
		path, err := rule.saveSample()
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, filepath.Base(path))
		now = now.Add(time.Hour)
	}
	if got := daemonWatchdogSamples(dir); !slices.Equal(got, names[2:]) {
		t.Fatalf("samples = %v, want %v", got, names[2:])
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 4 {
		t.Fatalf("directory = %v %v, want three samples and the last start", entries, err)
	}
}

// fakeWatchdogHost stands for the children a daemon starts and for its clock.
type fakeWatchdogHost struct {
	mu       sync.Mutex
	now      time.Time
	fail     int // launches left to fail
	launches int
	reads    []*os.File // the read end each child holds
	ends     []chan error
	delays   []time.Duration
	fire     chan time.Time
	ticks    chan time.Time
	log      *syncBuffer
}

func newFakeWatchdogHost(t *testing.T) *fakeWatchdogHost {
	t.Helper()
	h := &fakeWatchdogHost{
		now: time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC), fire: make(chan time.Time),
		ticks: make(chan time.Time), log: &syncBuffer{},
	}
	t.Cleanup(func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		for i, end := range h.ends {
			select {
			case end <- nil:
			default:
			}
			_ = h.reads[i].Close()
		}
	})
	return h
}

func (h *fakeWatchdogHost) deps() daemonWatchdogDeps {
	return daemonWatchdogDeps{
		launch: func(string) (daemonWatchdogChild, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.launches++
			if h.fail > 0 {
				h.fail--
				return daemonWatchdogChild{}, errors.New("no more processes")
			}
			read, write, err := os.Pipe()
			if err != nil {
				return daemonWatchdogChild{}, err
			}
			end := make(chan error, 1)
			h.reads, h.ends = append(h.reads, read), append(h.ends, end)
			return daemonWatchdogChild{pipe: write, wait: func() error { return <-end }}, nil
		},
		beats: func() (<-chan time.Time, func()) { return h.ticks, func() {} },
		after: func(delay time.Duration) <-chan time.Time {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.delays = append(h.delays, delay)
			return h.fire
		},
		now: func() time.Time {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.now
		},
		logger: slog.New(slog.NewTextHandler(h.log, nil)),
	}
}

func (h *fakeWatchdogHost) counts() (launches, children, delays int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.launches, len(h.ends), len(h.delays)
}

func (h *fakeWatchdogHost) elapse(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.now = h.now.Add(d)
}

// endChild ends the newest child and returns the wait before the next start.
func (h *fakeWatchdogHost) endChild(t *testing.T) time.Duration {
	t.Helper()
	_, _, before := h.counts()
	h.mu.Lock()
	end := h.ends[len(h.ends)-1]
	h.mu.Unlock()
	end <- errors.New("signal: killed")
	return h.nextDelay(t, before)
}

func (h *fakeWatchdogHost) nextDelay(t *testing.T, before int) time.Duration {
	t.Helper()
	eventually(t, 5*time.Second, "a restart wait", func() bool { _, _, n := h.counts(); return n > before })
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.delays[before]
}

// elapsed fires the pending restart wait and waits for the launch it causes.
func (h *fakeWatchdogHost) elapsed(t *testing.T) {
	t.Helper()
	before, _, _ := h.counts()
	select {
	case h.fire <- time.Time{}:
	case <-time.After(5 * time.Second):
		t.Fatal("nothing waits for the restart")
	}
	eventually(t, 5*time.Second, "a launch", func() bool { n, _, _ := h.counts(); return n > before })
}

// readEnd reads the pipe of child i until its end of file.
func (h *fakeWatchdogHost) readEnd(t *testing.T, i int) {
	t.Helper()
	h.mu.Lock()
	read := h.reads[i]
	h.mu.Unlock()
	if err := read.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(read); err != nil {
		t.Fatalf("child %d got no end of file: %v", i, err)
	}
}

func TestDaemonWatchdogRestartsTheChildAfterAMinuteAtMostOncePerTen(t *testing.T) {
	h := newFakeWatchdogHost(t)
	stop := superviseDaemonWatchdog(t.TempDir(), h.deps())
	defer stop()

	if delay := h.endChild(t); delay != time.Minute {
		t.Fatalf("first restart after %s, want 1m", delay)
	}
	h.elapse(time.Minute)
	h.elapsed(t)
	h.elapse(30 * time.Second)
	if delay := h.endChild(t); delay != 9*time.Minute+30*time.Second {
		t.Fatalf("restart 30 s after the last one waits %s, want 9m30s", delay)
	}
	h.elapse(9*time.Minute + 30*time.Second)
	h.elapsed(t)
	h.elapse(time.Hour)
	if delay := h.endChild(t); delay != time.Minute {
		t.Fatalf("restart an hour later waits %s, want 1m", delay)
	}

	// A restart that fails warns and is tried again ten minutes later.
	h.mu.Lock()
	h.fail = 1
	h.mu.Unlock()
	_, _, before := h.counts()
	h.elapsed(t)
	if delay := h.nextDelay(t, before); delay != 10*time.Minute {
		t.Fatalf("after a failed restart the wait is %s, want 10m", delay)
	}
	h.elapse(10 * time.Minute)
	h.elapsed(t)
	eventually(t, 5*time.Second, "a fourth child", func() bool { _, n, _ := h.counts(); return n == 4 })
	if warned := h.log.lines("not started again"); len(warned) != 1 {
		t.Fatalf("warnings = %q", warned)
	}
	stop()
	h.readEnd(t, 3)
}

func TestDaemonWatchdogThatCannotStartWarnsOnce(t *testing.T) {
	h := newFakeWatchdogHost(t)
	h.fail = 1
	stop := superviseDaemonWatchdog(t.TempDir(), h.deps())
	stop()
	stop()
	launches, _, delays := h.counts()
	if warned := h.log.lines("level=WARN"); len(warned) != 1 || launches != 1 || delays != 0 {
		t.Fatalf("warnings = %q, launches = %d, restart waits = %d", warned, launches, delays)
	}
}

// The child's wait never returns here: stop must not depend on it.
func TestDaemonWatchdogStopClosesThePipeAndWaitsForNothing(t *testing.T) {
	h := newFakeWatchdogHost(t)
	stop := superviseDaemonWatchdog(t.TempDir(), h.deps())
	stop()
	h.readEnd(t, 0)
}

func TestDaemonWatchdogStopDuringTheRestartWaitStartsNothing(t *testing.T) {
	h := newFakeWatchdogHost(t)
	stop := superviseDaemonWatchdog(t.TempDir(), h.deps())
	h.endChild(t)
	// Fixture pacing: let the supervisor park in its wait, so that the closed
	// stop is the only thing ready when it wakes.
	time.Sleep(50 * time.Millisecond)
	stop()
	// A window that proves nothing more happens.
	select {
	case h.fire <- time.Time{}:
		t.Fatal("the restart wait went on after stop")
	case <-time.After(100 * time.Millisecond):
	}
	if launches, _, _ := h.counts(); launches != 1 {
		t.Fatalf("launches after stop = %d", launches)
	}
}

// A child whose launch overlaps stop is ended at once.
func TestDaemonWatchdogStopDuringARestartClosesTheNewPipe(t *testing.T) {
	h := newFakeWatchdogHost(t)
	deps := h.deps()
	launch := deps.launch
	var stop atomic.Pointer[func()]
	deps.launch = func(dir string) (daemonWatchdogChild, error) {
		child, err := launch(dir)
		if running := stop.Load(); running != nil {
			(*running)()
		}
		return child, err
	}
	running := superviseDaemonWatchdog(t.TempDir(), deps)
	stop.Store(&running)
	h.endChild(t)
	h.elapsed(t)
	h.readEnd(t, 1)
}

func TestDaemonWatchdogHeartbeatWritesOneBytePerTick(t *testing.T) {
	h := newFakeWatchdogHost(t)
	stop := superviseDaemonWatchdog(t.TempDir(), h.deps())
	h.mu.Lock()
	read := h.reads[0]
	h.mu.Unlock()
	if err := read.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 8)
	for i := range 3 {
		select {
		case h.ticks <- time.Time{}:
		case <-time.After(5 * time.Second):
			t.Fatal("the heartbeat took no tick")
		}
		if n, err := read.Read(buffer); n != 1 || err != nil {
			t.Fatalf("tick %d wrote %d bytes, %v", i+1, n, err)
		}
	}
	stop()
	if rest, err := io.ReadAll(read); err != nil || len(rest) != 0 {
		t.Fatalf("bytes without a tick = %d %v", len(rest), err)
	}
}

func TestDaemonWatchdogHeartbeatNeverBlocksOnAFullPipe(t *testing.T) {
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	defer write.Close()
	raw, err := write.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	// Fill the pipe: nothing reads it.
	block := make([]byte, 1024)
	var full error
	if err := raw.Write(func(fd uintptr) bool {
		for _, size := range []int{len(block), 1} {
			for full = nil; full == nil; {
				_, full = syscall.Write(int(fd), block[:size])
			}
		}
		return true
	}); err != nil || !errors.Is(full, syscall.EAGAIN) {
		t.Fatalf("filling the pipe: %v %v", err, full)
	}
	ticks, done, ended := make(chan time.Time), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		writeDaemonWatchdogBeats(write, ticks, done)
	}()
	for i := range 10 {
		select {
		case ticks <- time.Time{}:
		case <-time.After(5 * time.Second):
			t.Fatalf("the heartbeat blocked before tick %d", i+1)
		}
	}
	close(done)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat blocked on the full pipe")
	}
}

func TestDaemonWatchdogOffSwitchAndLinuxStartNoChild(t *testing.T) {
	h := newFakeWatchdogHost(t)
	if daemonWatchdogStarter("linux", "", h.deps()) != nil {
		t.Fatal("Linux has a watchdog starter")
	}
	stop := daemonWatchdogStarter("darwin", "off", h.deps())(t.TempDir())
	stop()
	if launches, _, _ := h.counts(); launches != 0 {
		t.Fatalf("launches with the watchdog off = %d", launches)
	}
	for _, setting := range []string{"", "on"} {
		stop := daemonWatchdogStarter("darwin", setting, h.deps())(t.TempDir())
		stop()
	}
	if launches, _, _ := h.counts(); launches != 2 {
		t.Fatalf("launches = %d, want one per start with it on", launches)
	}
}

func TestDaemonWatchdogWarnsOnceForASampleNewerThanTheLastStart(t *testing.T) {
	state := t.TempDir()
	dir := filepath.Join(state, daemonWatchdogDirName)
	h := newFakeWatchdogHost(t)
	warnings := func() []string { return h.log.lines("a sample was taken") }
	start := func(setting string) {
		h.elapse(time.Hour)
		daemonWatchdogStarter("darwin", setting, h.deps())(state)()
	}

	start("")
	if got := warnings(); len(got) != 0 {
		t.Fatalf("warnings on a first start = %q", got)
	}
	taken := h.deps().now().Add(time.Minute)
	name := "sample-" + taken.Format(daemonWatchdogSampleStamp) + "-7.txt"
	if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	start("off")
	if got := warnings(); len(got) != 1 || !strings.Contains(got[0], filepath.Join(dir, name)) {
		t.Fatalf("warnings after a sample = %q", got)
	}
	start("")
	if got := warnings(); len(got) != 1 {
		t.Fatalf("the same sample was reported again: %q", got)
	}
}

// watchdogStartRecord stands for the watchdog in a real Daemon's start and stop.
type watchdogStartRecord struct {
	dirs  []string
	stops int
}

func (r *watchdogStartRecord) start(dir string) func() {
	r.dirs = append(r.dirs, dir)
	return func() { r.stops++ }
}

func TestDaemonStartsTheWatchdogWithItsStateDirectoryAndStopsIt(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	socket := filepath.Join(root, "s.sock")
	db := filepath.Join(dbRoot, "d.db")
	resolved, err := filepath.EvalSymlinks(dbRoot)
	if err != nil {
		t.Fatal(err)
	}
	record := &watchdogStartRecord{}
	d := NewDaemon(Config{SocketPath: socket, DBPath: db})
	d.watchdog = record.start
	if err := d.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	// A second daemon is refused before it starts a watchdog.
	refused := &watchdogStartRecord{}
	second := NewDaemon(Config{SocketPath: socket, DBPath: db})
	second.watchdog = refused.start
	if err := second.Start(context.Background()); !errors.Is(err, errDaemonAlreadyRunning) || len(refused.dirs) != 0 {
		t.Fatalf("second Start = %v, watchdog starts = %v", err, refused.dirs)
	}
	if err := d.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := d.Stop(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(record.dirs, []string{resolved}) || record.stops != 1 {
		t.Fatalf("watchdog starts = %v, stops = %d", record.dirs, record.stops)
	}
}

func TestDaemonFailedStartStopsTheWatchdog(t *testing.T) {
	root, dbRoot := daemonSingleInstancePaths(t)
	socket := filepath.Join(root, "s.sock")
	if err := os.MkdirAll(filepath.Join(socket, "occupied"), 0o700); err != nil {
		t.Fatal(err)
	}
	record := &watchdogStartRecord{}
	d := NewDaemon(Config{SocketPath: socket, DBPath: filepath.Join(dbRoot, "d.db")})
	d.watchdog = record.start
	if err := d.Start(context.Background()); err == nil {
		t.Fatal("Start succeeded with a directory at the socket path")
	}
	if len(record.dirs) != 1 || record.stops != 1 {
		t.Fatalf("watchdog starts = %v, stops = %d", record.dirs, record.stops)
	}
}
