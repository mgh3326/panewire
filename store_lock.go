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

// storeMutex publishes the caller and start time of its current holder.
type storeMutex struct {
	mu     sync.Mutex
	since  atomic.Int64
	holder atomic.Pointer[string]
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
	m.holder.Store(&holder)
	m.since.Store(time.Now().UnixNano())
}

func (m *storeMutex) Unlock() {
	m.since.Store(0)
	m.holder.Store(nil)
	m.mu.Unlock()
}

// Held returns a consistent lock-free snapshot of the active acquisition.
func (m *storeMutex) Held() (holder string, since time.Time, ok bool) {
	for {
		started := m.since.Load()
		if started == 0 {
			return "", time.Time{}, false
		}
		name := m.holder.Load()
		if started != m.since.Load() {
			continue
		}
		if name == nil {
			return "", time.Time{}, false
		}
		return *name, time.Unix(0, started), true
	}
}

func (d *Daemon) runStoreLockMonitor(ctx context.Context, poll, warnAfter, rewarnEvery time.Duration) {
	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	var activeSince time.Time
	var activeHolder string
	var lastHeldFor time.Duration
	var warned bool
	var rewarnAt time.Time

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			holder, since, held := d.store.mu.Held()
			if held {
				if !activeSince.IsZero() && !since.Equal(activeSince) {
					if warned {
						d.logStoreLockReleased(activeHolder, lastHeldFor)
					}
					activeSince = time.Time{}
					warned = false
				}
				if activeSince.IsZero() {
					activeSince = since
					activeHolder = holder
				}
				lastHeldFor = now.Sub(since)
				if lastHeldFor >= warnAfter {
					if !warned || !now.Before(rewarnAt) {
						d.cfg.Logger.Warn("store lock held", "holder", activeHolder, "held_for", math.Round(lastHeldFor.Seconds()))
						warned = true
						rewarnAt = now.Add(rewarnEvery)
					}
				}
				continue
			}
			if !activeSince.IsZero() && warned {
				d.logStoreLockReleased(activeHolder, lastHeldFor)
			}
			activeSince = time.Time{}
			activeHolder = ""
			lastHeldFor = 0
			warned = false
		}
	}
}

func (d *Daemon) logStoreLockReleased(holder string, heldFor time.Duration) {
	d.cfg.Logger.Info("store lock released", "holder", holder, "held_for", math.Round(heldFor.Seconds()))
}

var _ sync.Locker = (*storeMutex)(nil)
