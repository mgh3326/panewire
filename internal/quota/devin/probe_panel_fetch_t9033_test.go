package devin

import (
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// hk 9033: devin printed "Fetching account usage…" after /usage and then went
// quiet, and no panel came. The status line on the screen names whichever
// window binds, so it is not a reading of the panel the fetch was for. The probe
// must fail with a fixed sentence, not return that status line.
func TestProbeFailsWhenAFetchStartsAndNoPanelComes(t *testing.T) {
	for _, phrase := range []string{"Fetching account usage…", "fetching ACCOUNT usage…"} {
		t.Run(phrase, func(t *testing.T) {
			run := runProbe(t, statusLineBoot, panelOnEnter(phrase+"\r\n"))
			if run.err == nil || run.err.Error() != "probe timeout stage=panel-fetch" {
				t.Fatalf("err = %v, want the panel-fetch timeout and no screen text", run.err)
			}
			if run.elapsed < ProbeTimeout || run.elapsed > ProbeTimeout+time.Second {
				t.Fatalf("failed after %s of virtual time, want the %s timeout", run.elapsed, ProbeTimeout)
			}
		})
	}
}

// hk 9033: the early-exit path. devin prints the fetch line and exits before a
// panel, so the probe fails with the same rule as the timer path.
func TestProbeFailsWhenDevinExitsAfterAFetchStarts(t *testing.T) {
	run := runProbe(t, statusLineBoot, func(typed string, f *fakeTerminal) {
		if typed == "\r" {
			f.emit("Fetching account usage…\r\n")
			_ = f.Close() // devin exits before the panel
		}
	})
	if run.err == nil || run.err.Error() != "probe exited before complete usage panel stage=panel-fetch" {
		t.Fatalf("err = %v, want the panel-fetch exit and no screen text", run.err)
	}
}

// hk 9033: a fetch that started and then drew its panel is read as before: the
// 1d and 7d buckets, accepted once the screen has been quiet.
func TestProbeReadsThePanelAfterAFetchStarts(t *testing.T) {
	run := runProbe(t, statusLineBoot, panelOnEnter("Fetching account usage…\r\n"+usagePanel))
	if run.err != nil {
		t.Fatalf("probe failed after %s: %v", run.elapsed, run.err)
	}
	if run.elapsed >= ProbeTimeout-time.Second {
		t.Fatalf("probe took %s of virtual time, expected well inside %s", run.elapsed, ProbeTimeout)
	}
	o, err := ParseScreen(run.text, testNow)
	if err != nil {
		t.Fatal(err)
	}
	checkBuckets(t, o.Buckets, []wantBucket{
		{"1d", 0, resetAt(23*time.Hour + 45*time.Minute)},
		{"7d", 50, resetAt(5*24*time.Hour + 23*time.Hour)},
	})
}

// The fetch line and the timeout are both ready when drive returns from
// sending Enter. Either select ordering must reject the status line.
func TestProbeRejectsAQueuedFetchAtTimeout(t *testing.T) {
	// Repeat because select can receive the queued line before the timer.
	for range 32 {
		clock := newFakeClock()
		draw := panelOnEnter("Fetching account usage…\r\n")
		run := runProbeWithClock(t, clock, statusLineBoot, func(typed string, f *fakeTerminal) {
			draw(typed, f)
			if typed == "\r" {
				clock.advance(ProbeTimeout - clock.elapsed())
			}
		})
		if run.text != "" || run.err == nil || run.err.Error() != "probe timeout stage=panel-fetch" {
			t.Fatalf("text = %q, err = %v, want the panel-fetch timeout and no screen text", run.text, run.err)
		}
	}
}

// The reader has returned from Read and holds the hand-off mutex in the gap
// before it copies and publishes the fetch marker. The timeout fires while it
// is held there; the timeout reading must wait for that completed read and
// include its marker, not classify the stale status line as a reading.
func TestProbeTimeoutIncludesAReaderHeldFetchAtTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := newFakeClock()
		held := make(chan struct{})
		release := make(chan struct{})
		enterSeen := make(chan struct{})
		var enterOnce sync.Once
		var reads int
		term := newFakeTerminal(func(typed string, f *fakeTerminal) {
			if typed != "\r" {
				return
			}
			enterOnce.Do(func() { close(enterSeen) })
			// drive is still in Write. Eight chunks fill its queue; the
			// ninth Read has returned the fetch marker and is held in the
			// seam while it holds the hand-off mutex.
			for range 8 {
				f.emit("\r\n")
			}
			f.emit("Fetching account usage…\r\n")
			<-held
			clock.advance(ProbeTimeout - clock.elapsed())
		})
		cfg := config(nil, nil)
		cfg.Clock = clock
		cfg.afterRead = func() {
			reads++
			if reads == 10 { // boot, eight queued chunks, the fetch marker
				close(held)
				<-release
			}
		}
		result := make(chan probeRun, 1)
		go func() {
			text, err := cfg.drive(t.Context(), term)
			result <- probeRun{text: text, err: err}
		}()
		t.Cleanup(func() { _ = term.Close() })
		<-clock.nowCalls
		term.emit(statusLineBoot)
		<-clock.nowCalls
	enter:
		for {
			select {
			case <-enterSeen:
				break enter
			case clock.ticks <- clock.Now():
				clock.advance(probeTick)
			}
		}
		// The timeout has fired and drive's timeout handler is waiting for the
		// held reader; only then is the reader released to publish.
		synctest.Wait()
		close(release)
		run := <-result
		if run.text != "" || run.err == nil || run.err.Error() != "probe timeout stage=panel-fetch" {
			t.Fatalf("text = %q, err = %v, want the panel-fetch timeout with the ninth chunk's marker included", run.text, run.err)
		}
	})
}

// The full queue and the timeout are both ready when drive returns from
// sending Enter. The ninth Read has completed and published its fetch marker
// into the reserved slot; the timeout handler runs before any normal receive,
// so cutting the reserved slot (the pre-PR-#1100 hand-off) leaves the marker
// out and the stale status line is returned instead.
func TestProbeRejectsAFullQueueFetchAtTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := newFakeClock()
		run := runProbeWithClock(t, clock, statusLineBoot, func(typed string, f *fakeTerminal) {
			if typed != "\r" {
				return
			}
			// drive is still in Write. Eight chunks fill its queue, and
			// the ninth reaches the reader before the deadline fires.
			for range 8 {
				f.emit("\r\n")
			}
			f.emit("Fetching account usage…\r\n")
			synctest.Wait()
			clock.advance(ProbeTimeout - clock.elapsed())
		})
		if run.text != "" || run.err == nil || run.err.Error() != "probe timeout stage=panel-fetch" {
			t.Fatalf("text = %q, err = %v, want the panel-fetch timeout and no screen text", run.text, run.err)
		}
		if run.elapsed < ProbeTimeout || run.elapsed > ProbeTimeout+probeTick {
			t.Fatalf("elapsed = %s, want within %s of the %s timeout", run.elapsed, probeTick, ProbeTimeout)
		}
	})
}

// liveClock advances Now with wall time independently of the probe's tick
// receives, while Ticker and Timer stay driven by the test.
type liveClock struct {
	*fakeClock
	anchor time.Time
}

func newLiveClock() *liveClock {
	return &liveClock{fakeClock: newFakeClock(), anchor: time.Now()}
}

func (c *liveClock) Now() time.Time {
	c.mu.Lock()
	base := c.now
	c.mu.Unlock()
	select {
	case c.nowCalls <- struct{}{}:
	default:
	}
	return base.Add(time.Since(c.anchor))
}

// continuousTerminal keeps accepting produced output after the probe stops
// reading, so the writer is not blocked on its first post-expiry send.
type continuousTerminal struct {
	out    chan []byte
	closed chan struct{}
	once   sync.Once

	mu     sync.Mutex
	writes []string
	script func(string, *continuousTerminal)

	lateMu    sync.Mutex
	late      [][]byte
	lateReady chan struct{}
	produced  atomic.Int64
}

func newContinuousTerminal(script func(string, *continuousTerminal)) *continuousTerminal {
	return &continuousTerminal{
		out:       make(chan []byte),
		closed:    make(chan struct{}),
		script:    script,
		lateReady: make(chan struct{}, 1),
	}
}

func (f *continuousTerminal) emit(chunk string) {
	select {
	case f.out <- []byte(chunk):
	case <-f.closed:
	}
}

func (f *continuousTerminal) produce(chunk []byte) {
	f.lateMu.Lock()
	f.late = append(f.late, chunk)
	f.lateMu.Unlock()
	f.produced.Add(1)
	select {
	case f.lateReady <- struct{}{}:
	default:
	}
}

func (f *continuousTerminal) takeLate() []byte {
	f.lateMu.Lock()
	defer f.lateMu.Unlock()
	if len(f.late) == 0 {
		return nil
	}
	chunk := f.late[0]
	f.late = f.late[1:]
	return chunk
}

func (f *continuousTerminal) Read(p []byte) (int, error) {
	for {
		if chunk := f.takeLate(); chunk != nil {
			return copy(p, chunk), nil
		}
		select {
		case chunk := <-f.out:
			return copy(p, chunk), nil
		case <-f.lateReady:
		case <-f.closed:
			return 0, io.EOF
		}
	}
}

func (f *continuousTerminal) Write(p []byte) (int, error) {
	f.mu.Lock()
	f.writes = append(f.writes, string(p))
	script := f.script
	f.mu.Unlock()
	if script != nil {
		script(string(p), f)
	}
	return len(p), nil
}

func (f *continuousTerminal) Close() error {
	f.once.Do(func() { close(f.closed) })
	return nil
}

// The writer keeps producing after expiry independently of drive and of the
// probe's tick receives. The post-expiry panel is produced but must not join
// the reading, and the time from expiry to return is measured on the live
// clock, not on ticks the probe happens to receive.
func TestProbeTimeoutIsBoundedWithContinuousOutput(t *testing.T) {
	const postExpiryChunks = 16
	clock := newLiveClock()
	held := make(chan struct{})
	release := make(chan struct{})
	produced := make(chan struct{})
	enterSeen := make(chan struct{})
	var enterOnce sync.Once
	var reads int
	var expiryAt time.Time
	var term *continuousTerminal
	term = newContinuousTerminal(func(typed string, f *continuousTerminal) {
		if typed != "\r" {
			return
		}
		enterOnce.Do(func() { close(enterSeen) })
		// drive is still in Write. Fill the queue and let the ninth Read
		// return the fetch marker into the seam holding the hand-off mutex.
		for range 8 {
			f.emit("\r\n")
		}
		f.emit("Fetching account usage…\r\n")
		<-held
		clock.advance(ProbeTimeout - clock.elapsed())
		expiryAt = clock.Now()
		go func() {
			for range postExpiryChunks {
				f.produce([]byte(usagePanel))
			}
			close(produced)
		}()
		<-produced
		close(release)
	})
	cfg := config(nil, nil)
	cfg.Clock = clock
	cfg.afterRead = func() {
		reads++
		if reads == 10 { // boot, eight queued chunks, the fetch marker
			close(held)
			<-release
		}
	}
	result := make(chan probeRun, 1)
	go func() {
		text, err := cfg.drive(t.Context(), term)
		result <- probeRun{text: text, err: err}
	}()
	t.Cleanup(func() { _ = term.Close() })
	<-clock.nowCalls
	term.emit(statusLineBoot)
	<-clock.nowCalls
enter:
	for {
		select {
		case <-enterSeen:
			break enter
		case clock.ticks <- clock.Now():
			clock.advance(probeTick)
		}
	}
	run := <-result
	returnedAt := clock.Now()
	if run.text != "" || run.err == nil || run.err.Error() != "probe timeout stage=panel-fetch" {
		t.Fatalf("text = %q, err = %v, want the panel-fetch timeout and no post-expiry panel in the reading", run.text, run.err)
	}
	if got := term.produced.Load(); got != postExpiryChunks {
		t.Fatalf("post-expiry output produced = %d, want %d", got, postExpiryChunks)
	}
	elapsed := returnedAt.Sub(expiryAt)
	if elapsed < 0 || elapsed > probeTick {
		t.Fatalf("probe returned %s after expiry, want within %s measured on the live clock", elapsed, probeTick)
	}
	t.Logf("probe returned %s after expiry on the live clock (%d post-expiry chunks produced)", elapsed, postExpiryChunks)
}
