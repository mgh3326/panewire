package devin

import (
	"context"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quota"
)

// fakeClock is virtual time driven by the test: Ticker's channel only fires
// when the test sends a tick, which also advances Now by one probe tick, and
// Timer fires once virtual time passes its deadline. Nothing here sleeps.
type fakeClock struct {
	mu       sync.Mutex
	now      time.Time
	start    time.Time
	ticks    chan time.Time
	timers   []*fakeTimer
	nowCalls chan struct{}
}

type fakeTimer struct {
	at time.Time
	c  chan time.Time
}

func newFakeClock() *fakeClock {
	start := time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	return &fakeClock{now: start, start: start, ticks: make(chan time.Time), nowCalls: make(chan struct{}, 64)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case c.nowCalls <- struct{}{}:
	default:
	}
	return c.now
}

func (c *fakeClock) Ticker(time.Duration) (<-chan time.Time, func()) { return c.ticks, func() {} }

func (c *fakeClock) Timer(d time.Duration) (<-chan time.Time, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{at: c.now.Add(d), c: make(chan time.Time, 1)}
	c.timers = append(c.timers, t)
	return t.c, func() {}
}

// advance moves virtual time on by d and fires the timers it passed.
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, t := range c.timers {
		if !t.at.After(c.now) {
			select {
			case t.c <- c.now:
			default:
			}
		}
	}
}

func (c *fakeClock) elapsed() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now.Sub(c.start)
}

// fakeTerminal is the devin TUI as the probe sees it: the test emits what the
// terminal draws, and script answers what the probe types.
type fakeTerminal struct {
	out     chan []byte
	closed  chan struct{}
	drained chan struct{}
	once    sync.Once

	mu     sync.Mutex
	writes []string
	script func(typed string, t *fakeTerminal)
}

func newFakeTerminal(script func(string, *fakeTerminal)) *fakeTerminal {
	return &fakeTerminal{out: make(chan []byte), closed: make(chan struct{}), drained: make(chan struct{}), script: script}
}

// emit draws chunk and returns once the probe's reader holds it.
func (f *fakeTerminal) emit(chunk string) {
	select {
	case f.out <- []byte(chunk):
	case <-f.closed:
	}
}

func (f *fakeTerminal) Read(p []byte) (int, error) {
	select {
	case chunk := <-f.out:
		return copy(p, chunk), nil
	case <-f.closed:
		close(f.drained)
		return 0, io.EOF
	}
}

func (f *fakeTerminal) Write(p []byte) (int, error) {
	f.mu.Lock()
	f.writes = append(f.writes, string(p))
	script := f.script
	f.mu.Unlock()
	if script != nil {
		script(string(p), f)
	}
	return len(p), nil
}

func (f *fakeTerminal) Close() error {
	f.once.Do(func() { close(f.closed) })
	return nil
}

// closeAndDrain ends the terminal and returns once the probe's reader has
// seen the exit. emit returns when the channel pairs, which can be before the
// reader goroutine runs; under a frozen test clock the probe's 35 s timeout
// can expire while that reader is still unscheduled, so a script that closes
// the terminal waits here for the exit to be read. The yield lets the reader
// finish closing the probe's chunk queue.
func (f *fakeTerminal) closeAndDrain() {
	_ = f.Close()
	<-f.drained
	runtime.Gosched()
}

func (f *fakeTerminal) typed() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.writes...)
}

// panelOnEnter draws the /usage panel once /usage has been typed and Enter
// sent, as devin does.
func panelOnEnter(panel string) func(string, *fakeTerminal) {
	var sawUsage bool
	return func(typed string, f *fakeTerminal) {
		switch typed {
		case "/usage":
			sawUsage = true
		case "\r":
			if sawUsage {
				f.emit(panel)
				// A second read means the first chunk has reached the probe queue.
				f.emit("")
			}
		}
	}
}

// probeRun is one probe over a fake terminal and virtual time.
type probeRun struct {
	text    string
	err     error
	elapsed time.Duration
	term    *fakeTerminal
}

// runProbe drives Config.drive: the boot screen is drawn, then virtual time
// advances 50 ms per tick until the probe finishes. A probe that waited out its
// 35 s shows as elapsed >= 35 s.
func runProbe(t *testing.T, boot string, script func(string, *fakeTerminal)) probeRun {
	t.Helper()
	return runProbeWithClock(t, newFakeClock(), boot, script)
}

func runProbeWithClock(t *testing.T, clock *fakeClock, boot string, script func(string, *fakeTerminal)) probeRun {
	t.Helper()
	term := newFakeTerminal(script)
	t.Cleanup(func() { _ = term.Close() })
	cfg := config(nil, nil)
	cfg.Clock = clock
	result := make(chan probeRun, 1)
	go func() {
		text, err := cfg.drive(t.Context(), term)
		result <- probeRun{text: text, err: err}
	}()
	<-clock.nowCalls // the probe started its clock
	if boot != "" {
		term.emit(boot)
		<-clock.nowCalls // and read the boot screen
	}
	for range 2000 { // 100 s of virtual time
		select {
		case r := <-result:
			r.elapsed, r.term = clock.elapsed(), term
			return r
		case clock.ticks <- clock.Now():
			clock.advance(probeTick)
		}
	}
	t.Fatal("probe did not finish in 100 s of virtual time")
	return probeRun{}
}

const panelWeekly = "Usage\r\nWeekly: 62% used · resets in 6d 2h\r\n"

// pacelever#57: devin draws its prompt with U+276D. The probe must see it as
// ready, type /usage, then Enter in a separate write, and parse the panel —
// well inside the 35 s timeout (virtual time here).
func TestProbeTypesUsageAtTheU276DPrompt(t *testing.T) {
	run := runProbe(t, fixture(t, "tui_prompt_u276d.txt"), panelOnEnter(panelWeekly))
	if run.err != nil {
		t.Fatalf("probe failed after %s: %v", run.elapsed, run.err)
	}
	if got := run.term.typed(); len(got) != 2 || got[0] != "/usage" || got[1] != "\r" {
		t.Fatalf("typed %q, want /usage then Enter in separate writes", got)
	}
	o, err := ParseScreen(run.text, testNow)
	if err != nil {
		t.Fatal(err)
	}
	checkBuckets(t, o.Buckets, []wantBucket{{"7d", 62, "2026-11-12T14:00:00Z"}})
	if run.elapsed >= ProbeTimeout-time.Second {
		t.Fatalf("probe took %s of virtual time, expected well inside %s", run.elapsed, ProbeTimeout)
	}
}

// The older prompt glyph is ready too.
func TestProbeTypesUsageAtTheOldPrompt(t *testing.T) {
	run := runProbe(t, fixture(t, "tui_prompt_u276f.txt"), panelOnEnter(panelWeekly))
	if run.err != nil || len(run.term.typed()) != 2 || run.elapsed >= ProbeTimeout-time.Second {
		t.Fatalf("probe err=%v typed=%q elapsed=%s", run.err, run.term.typed(), run.elapsed)
	}
}

// Every prompt the probe knows is ready; a banner without one is not.
func TestProbeReady(t *testing.T) {
	for _, test := range []struct {
		name, screen string
		want         bool
	}{
		{"U+276D", fixture(t, "tui_prompt_u276d.txt"), true},
		{"U+276F", fixture(t, "tui_prompt_u276f.txt"), true},
		{"single angle", "› ", true},
		{"greater-than", "> ", true},
		{"hint line", "Shift+Tab to cycle", true},
		{"boot banner", fixture(t, "tui_boot.txt"), false},
		{"loading", fixture(t, "tui_no_prompt.txt"), false},
	} {
		if got := probeReady(cleanScreen(test.screen)); got != test.want {
			t.Errorf("%s: probeReady = %t, want %t", test.name, got, test.want)
		}
	}
}

// Without a prompt the probe never types and ends at its timeout, naming the
// stage — this is the failure pacelever#57 fixed for devin's glyph.
func TestProbeWithoutAPromptTimesOutAfter35Seconds(t *testing.T) {
	run := runProbe(t, fixture(t, "tui_no_prompt.txt"), panelOnEnter(panelWeekly))
	if run.err == nil || !strings.Contains(run.err.Error(), "probe timeout stage=no-prompt") {
		t.Fatalf("err = %v", run.err)
	}
	if len(run.term.typed()) != 0 {
		t.Fatalf("typed %q without a prompt", run.term.typed())
	}
	if run.elapsed < ProbeTimeout || run.elapsed > ProbeTimeout+time.Second {
		t.Fatalf("timed out after %s of virtual time, want %s", run.elapsed, ProbeTimeout)
	}
}

func TestProbeTimeoutNamesTheStage(t *testing.T) {
	for name, test := range map[string]struct {
		boot, stage string
		script      func(string, *fakeTerminal)
	}{
		"silent terminal":   {"", "no-output", nil},
		"panel never comes": {fixture(t, "tui_prompt_u276d.txt"), "no-panel", nil},
	} {
		t.Run(name, func(t *testing.T) {
			run := runProbe(t, test.boot, test.script)
			if run.err == nil || !strings.HasSuffix(run.err.Error(), "stage="+test.stage) {
				t.Fatalf("err = %v, want stage %s", run.err, test.stage)
			}
		})
	}
}

func TestProbeRefusesAWorkspaceTrustPrompt(t *testing.T) {
	run := runProbe(t, "Do you trust the contents of this folder?\r\n❭ ", nil)
	if run.err == nil || !strings.Contains(run.err.Error(), "workspace trust") || len(run.term.typed()) != 0 {
		t.Fatalf("err = %v typed=%q", run.err, run.term.typed())
	}
}

func TestProbeEndsWhenDevinExitsBeforeThePanel(t *testing.T) {
	clock := newFakeClock()
	term := newFakeTerminal(nil)
	cfg := config(nil, nil)
	cfg.Clock = clock
	done := make(chan error, 1)
	go func() { _, err := cfg.drive(t.Context(), term); done <- err }()
	<-clock.nowCalls
	term.emit(fixture(t, "tui_boot.txt"))
	<-clock.nowCalls
	_ = term.Close() // devin exits
	if err := <-done; err == nil || !strings.Contains(err.Error(), "exited before complete usage panel") {
		t.Fatalf("err = %v", err)
	}
}

// A cancelled caller stops the probe at once.
func TestProbeStopsWhenTheCallerCancels(t *testing.T) {
	clock := newFakeClock()
	term := newFakeTerminal(nil)
	cfg := config(nil, nil)
	cfg.Clock = clock
	done := make(chan error, 1)
	cctx, stop := context.WithCancel(t.Context())
	go func() { _, err := cfg.drive(cctx, term); done <- err }()
	<-clock.nowCalls
	stop()
	if err := <-done; err == nil || !strings.Contains(err.Error(), "probe cancelled") {
		t.Fatalf("err = %v", err)
	}
}

// fetchProbe is probe_error for every failure, with a fixed sentence, and the
// terminal is always closed.
func TestFetchProbeFailureIsProbeErrorAndClosesTheTerminal(t *testing.T) {
	clock := newFakeClock()
	term := newFakeTerminal(nil)
	cfg := config(nil, nil)
	cfg.Clock = clock
	cfg.ProbeTimeout = time.Second
	cfg.StartProbe = func(_ context.Context, binary, dir string, args []string) (Terminal, error) {
		if binary != "devin" || strings.Join(args, " ") != "--respect-workspace-trust false" || dir == "" {
			t.Errorf("started %q %q in %q", binary, args, dir)
		}
		return term, nil
	}
	go func() {
		for range 2000 {
			select {
			case clock.ticks <- clock.Now():
				clock.advance(probeTick)
			case <-term.closed:
				return
			}
		}
	}()
	_, err := cfg.fetchProbe(t.Context(), "devin")
	if kindOf(err) != quota.ErrKindProbe || !strings.Contains(err.Error(), "probe timeout") {
		t.Fatalf("err = %v", err)
	}
	select {
	case <-term.closed:
	default:
		t.Fatal("the terminal was not closed")
	}
}

func TestFetchProbeStartFailureIsProbeError(t *testing.T) {
	cfg := config(nil, nil)
	cfg.StartProbe = func(context.Context, string, string, []string) (Terminal, error) { return nil, io.ErrClosedPipe }
	if _, err := cfg.fetchProbe(t.Context(), "devin"); kindOf(err) != quota.ErrKindProbe {
		t.Fatalf("err = %v", err)
	}
}

// A read can end in the middle of a line. The panel is accepted only after the
// screen has been quiet, so "Daily: 40%" followed by " left" is 60% used, not
// 40%, and a weekly line that arrives with the next read is not lost. The test
// is the only sender of ticks and of output, so the order is exact: a chunk is
// drawn, the probe is seen to have read it, and only then does time move.
func TestProbeWaitsForTheScreenToSettleBeforeParsing(t *testing.T) {
	clock := newFakeClock()
	submitted := make(chan struct{})
	var sawUsage bool
	term := newFakeTerminal(func(typed string, _ *fakeTerminal) {
		switch typed {
		case "/usage":
			sawUsage = true
		case "\r":
			if sawUsage {
				close(submitted)
			}
		}
	})
	cfg := config(nil, nil)
	cfg.Clock = clock
	type result struct {
		text string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		text, err := cfg.drive(t.Context(), term)
		done <- result{text, err}
	}()
	tick := func() {
		select {
		case clock.ticks <- clock.Now():
			clock.advance(probeTick)
		case r := <-done:
			t.Fatalf("probe ended early: %q %v", r.text, r.err)
		}
	}
	read := func(chunk string) { // draw chunk and wait until the probe has read it
		for len(clock.nowCalls) > 0 {
			<-clock.nowCalls
		}
		term.emit(chunk)
		<-clock.nowCalls
	}
	<-clock.nowCalls // the probe started its clock
	read(fixture(t, "tui_prompt_u276d.txt"))
	for { // type /usage, settle, press Enter
		select {
		case <-submitted:
		default:
			tick()
			continue
		}
		break
	}
	read("Usage\r\nDaily: 40%") // the first read ends mid-line and already parses
	for range 4 {               // 200 ms of silence, short of the 250 ms the probe waits for
		tick()
	}
	select {
	case r := <-done:
		t.Fatalf("a panel read mid-line was accepted: %q %v", r.text, r.err)
	default:
	}
	read(" left \u00b7 resets in 3h 5m\r\n")
	read("Weekly: 70% left \u00b7 resets in 2 days 4 hours\r\n")
	var r result
loop:
	for range 100 {
		select {
		case r = <-done:
			break loop
		case clock.ticks <- clock.Now():
			clock.advance(probeTick)
		}
	}
	if r.err != nil {
		t.Fatalf("probe failed: %v", r.err)
	}
	o, err := ParseScreen(r.text, testNow)
	if err != nil {
		t.Fatal(err)
	}
	checkBuckets(t, o.Buckets, []wantBucket{{"1d", 60, "2026-11-06T15:05:00Z"}, {"7d", 30, "2026-11-08T16:00:00Z"}})
}

// devin draws its status line on the boot screen, before /usage is sent. It
// names no window; ParseScreen reads it as the plan line.
const statusLineBoot = "Devin CLI\r\nv3000.17.16\r\n\r\n❭ \r\n\r\n Pro · 50% remaining (resets in 5d 23h)\r\n"

// The /usage panel as devin drew it after Enter: Daily is 0% used, Weekly 50%.
const usagePanel = "Usage\r\n" +
	" Daily   ■■■■■■■■■■■■■■■■■■■■  0% used · resets in 23h 45m\r\n" +
	" Weekly  ■■■■■■■■■■■■■■■■■■■■  50% used · resets in 5d 23h\r\n" +
	" No usage yet in this session.\r\n"

type probeOutcome struct {
	text string
	err  error
}

// hk 9024: the capture's order (devin CLI v3000.17.16, 2026-12-14). The status
// line is on screen before /usage is sent, then "Fetching account usage…", a
// quiet gap, then the Daily/Weekly panel. The probe must not return during that
// gap on the status line: that reading is one 7d bucket, the wrong window. The
// test is the only sender of ticks and of output, so the order is exact.
func TestProbeWaitsForThePanelNotTheStatusLine(t *testing.T) {
	clock := newFakeClock()
	submitted := make(chan struct{})
	var sawUsage bool
	term := newFakeTerminal(func(typed string, _ *fakeTerminal) {
		switch typed {
		case "/usage":
			sawUsage = true
		case "\r":
			if sawUsage {
				close(submitted)
			}
		}
	})
	cfg := config(nil, nil)
	cfg.Clock = clock
	done := make(chan probeOutcome, 1)
	go func() {
		text, err := cfg.drive(t.Context(), term)
		done <- probeOutcome{text, err}
	}()
	var outcome *probeOutcome // set once the probe has returned
	tick := func() {
		if outcome != nil {
			return
		}
		select {
		case clock.ticks <- clock.Now():
			clock.advance(probeTick)
		case r := <-done:
			outcome = &r
		}
	}
	read := func(chunk string) { // draw chunk and wait until the probe has read it
		if outcome != nil {
			return // the probe has returned, and nothing reads the terminal now
		}
		for len(clock.nowCalls) > 0 {
			<-clock.nowCalls
		}
		term.emit(chunk)
		<-clock.nowCalls
	}
	untilSubmitted := func() { // type /usage, settle, press Enter
		for range 2000 {
			select {
			case <-submitted:
				return
			default:
			}
			tick()
		}
		t.Fatal("/usage was not submitted in 100 s of virtual time")
	}
	<-clock.nowCalls // the probe started its clock
	read(statusLineBoot)
	untilSubmitted()
	read("Fetching account usage…\r\n")
	for range 10 { // 500 ms of quiet, longer than probeQuiet
		tick()
	}
	read(usagePanel)
	for range 100 { // until the probe returns
		tick()
	}
	if outcome == nil {
		t.Fatal("probe did not return within 100 ticks of the panel")
	}
	if outcome.err != nil {
		t.Fatalf("probe failed: %v", outcome.err)
	}
	o, err := ParseScreen(outcome.text, testNow)
	if err != nil {
		t.Fatal(err)
	}
	checkBuckets(t, o.Buckets, []wantBucket{
		{"1d", 0, resetAt(23*time.Hour + 45*time.Minute)},
		{"7d", 50, resetAt(5*24*time.Hour + 23*time.Hour)},
	})
}

// hk 9024: an older devin draws no usage panel after /usage, only the status
// line. The probe returns that screen when its timer expires, as one 7d bucket
// from the plan line, not as an error.
func TestProbeReturnsTheStatusLineWhenNoPanelComes(t *testing.T) {
	run := runProbe(t, statusLineBoot, nil)
	if run.err != nil {
		t.Fatalf("probe failed after %s: %v", run.elapsed, run.err)
	}
	if got := run.term.typed(); len(got) != 2 || got[0] != "/usage" || got[1] != "\r" {
		t.Fatalf("typed %q, want /usage then Enter", got)
	}
	o, err := ParseScreen(run.text, testNow)
	if err != nil {
		t.Fatal(err)
	}
	checkBuckets(t, o.Buckets, []wantBucket{{"7d", 50, resetAt(5*24*time.Hour + 23*time.Hour)}})
	if run.elapsed < ProbeTimeout || run.elapsed > ProbeTimeout+time.Second {
		t.Fatalf("returned after %s of virtual time, want the %s timeout", run.elapsed, ProbeTimeout)
	}
}

// hk 9024: the capture's full screen, status line first, parses to the panel's
// two windows. The plan line adds no bucket of its own.
func TestParseScreenReadsTheCapturePanelWindows(t *testing.T) {
	o, err := ParseScreen(statusLineBoot+"Fetching account usage…\r\n"+usagePanel, testNow)
	if err != nil {
		t.Fatal(err)
	}
	checkBuckets(t, o.Buckets, []wantBucket{
		{"1d", 0, resetAt(23*time.Hour + 45*time.Minute)},
		{"7d", 50, resetAt(5*24*time.Hour + 23*time.Hour)},
	})
}
