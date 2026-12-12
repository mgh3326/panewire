package panewire

import (
	"context"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const (
	storeLockMonitorPoll      = time.Second
	storeLockMonitorWarnAfter = 5 * time.Second
	storeLockMonitorRewarn    = time.Minute
)

// storeLockHold is the immutable snapshot of one acquisition. Since keeps the
// monotonic clock reading, so hold ages never depend on wall-clock steps. Seq
// identifies the acquisition: it is unique per storeMutex, never reused.
type storeLockHold struct {
	Holder string
	Since  time.Time
	Seq    uint64
}

// storeLockRelease records a hold that lasted at least the long-hold threshold
// and was then released.
type storeLockRelease struct {
	Holder  string
	Seq     uint64
	HeldFor time.Duration
}

// storeMutex publishes the snapshot of its current holder and, for holds at or
// past the long-hold threshold, a record of the release.
type storeMutex struct {
	mu       sync.Mutex
	hold     atomic.Pointer[storeLockHold]
	seq      atomic.Uint64
	longHold atomic.Int64 // nanoseconds; 0 records nothing
	lastLong atomic.Pointer[storeLockRelease]
}

func (m *storeMutex) Lock() {
	m.mu.Lock()
	holder := "unknown"
	pc, _, _, ok := runtime.Caller(1)
	if ok {
		if fn := runtime.FuncForPC(pc); fn != nil {
			holder = fn.Name()
		}
	}
	m.hold.Store(&storeLockHold{Holder: holder, Since: time.Now(), Seq: m.seq.Add(1)})
}

func (m *storeMutex) Unlock() {
	if hold := m.hold.Load(); hold != nil {
		heldFor := time.Since(hold.Since)
		if threshold := m.longHold.Load(); threshold > 0 && heldFor >= time.Duration(threshold) {
			m.lastLong.Store(&storeLockRelease{Holder: hold.Holder, Seq: hold.Seq, HeldFor: heldFor})
		}
	}
	m.hold.Store(nil)
	m.mu.Unlock()
}

// Held returns the snapshot of the active acquisition, if any.
func (m *storeMutex) Held() (storeLockHold, bool) {
	hold := m.hold.Load()
	if hold == nil {
		return storeLockHold{}, false
	}
	return *hold, true
}

// LastLongRelease returns the most recent long-hold release record, if any.
func (m *storeMutex) LastLongRelease() (storeLockRelease, bool) {
	release := m.lastLong.Load()
	if release == nil {
		return storeLockRelease{}, false
	}
	return *release, true
}

// SetLongHold sets the hold duration from which releases are recorded. Zero
// records nothing.
func (m *storeMutex) SetLongHold(d time.Duration) {
	m.longHold.Store(int64(d))
}

func (d *Daemon) runStoreLockMonitor(ctx context.Context, poll, warnAfter, rewarnEvery time.Duration) {
	d.store.mu.SetLongHold(warnAfter)
	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	// seen is the acquisition this monitor last observed active. It is tracked
	// by Seq, never by start time.
	var (
		seen         storeLockHold
		seenAge      time.Duration
		seenWarned   bool
		seenReleased bool
		rewarnAt     time.Time
		reported     uint64
	)

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			// Read the active hold before the release record: a release is stored
			// before the mutex is freed, so the release that ended the hold seen
			// here is visible to the read below.
			hold, held := d.store.mu.Held()
			release, haveRelease := d.store.mu.LastLongRelease()
			if haveRelease && release.Seq > reported {
				reported = release.Seq
				if release.Seq == seen.Seq {
					seenReleased = true
				}
				if release.Seq != seen.Seq || !seenWarned {
					d.cfg.Logger.Warn("store lock held", "holder", release.Holder, "held_for", math.Round(release.HeldFor.Seconds()))
				}
				d.logStoreLockReleased(release.Holder, release.HeldFor)
			}

			if !held || hold.Seq != seen.Seq {
				// A warned hold that ended with no release record was overwritten by a
				// later long hold; report it with the last age observed.
				if seen.Seq != 0 && seenWarned && !seenReleased {
					d.logStoreLockReleased(seen.Holder, seenAge)
				}
				seen = hold
				seenAge, seenWarned, seenReleased, rewarnAt = 0, false, false, time.Time{}
				// The release block above matched the previous seen. If the hold just
				// adopted was already released, its release was reported there: do not
				// track it as active, or it would warn and release again.
				if seen.Seq != 0 && haveRelease && release.Seq == seen.Seq {
					seenReleased = true
				}
			}
			if seen.Seq == 0 || seenReleased {
				continue
			}

			seenAge = time.Since(seen.Since)
			if seenAge >= warnAfter && (!seenWarned || !now.Before(rewarnAt)) {
				d.cfg.Logger.Warn("store lock held", "holder", seen.Holder, "held_for", math.Round(seenAge.Seconds()))
				seenWarned = true
				rewarnAt = now.Add(rewarnEvery)
			}
		}
	}
}

func (d *Daemon) logStoreLockReleased(holder string, heldFor time.Duration) {
	d.cfg.Logger.Info("store lock released", "holder", holder, "held_for", math.Round(heldFor.Seconds()))
}

var _ sync.Locker = (*storeMutex)(nil)
