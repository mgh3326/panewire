package devin

import (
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
			f.closeAndDrain() // devin exits before the panel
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

func TestProbeRejectsAReaderHeldFetchAtTimeout(t *testing.T) {
	checkReaderHeldFetchAtTimeout(t, false)
}

func TestProbeTimeoutIsBoundedWithContinuousOutput(t *testing.T) {
	checkReaderHeldFetchAtTimeout(t, true)
}

func checkReaderHeldFetchAtTimeout(t *testing.T, continuous bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		clock := newFakeClock()
		stopOutput := make(chan struct{})
		defer close(stopOutput)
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
			if continuous {
				go func() {
					for {
						select {
						case f.out <- []byte("\r\n"):
						case <-stopOutput:
							return
						}
					}
				}()
			}
			synctest.Wait()
			clock.advance(ProbeTimeout - clock.elapsed())
		})
		if run.text != "" || run.err == nil || run.err.Error() != "probe timeout stage=panel-fetch" {
			t.Fatalf("text = %q, err = %v, want the panel-fetch timeout and no screen text", run.text, run.err)
		}
		t.Logf("probe returned after %s of virtual time (%s after expiry)", run.elapsed, run.elapsed-ProbeTimeout)
		if run.elapsed < ProbeTimeout || run.elapsed > ProbeTimeout+probeTick {
			t.Fatalf("elapsed = %s, want within %s of the %s timeout", run.elapsed, probeTick, ProbeTimeout)
		}
	})
}
