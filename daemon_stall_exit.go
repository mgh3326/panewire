package panewire

import (
	"context"
	"math"
	"os"
	"time"
)

// runStoreStallExit captures a dump and exits without waiting for the Store lock.
// The supervisor restarts the daemon as described in docs/config.md.
func (d *Daemon) runStoreStallExit(ctx context.Context, poll, limit time.Duration, exit func(int)) {
	if exit == nil {
		exit = os.Exit
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hold, held := d.store.mu.Held()
			if !held {
				continue
			}
			age := time.Since(hold.Since)
			if age < limit {
				continue
			}
			if current, held := d.store.mu.Held(); !held || current.Seq != hold.Seq {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			d.cfg.Logger.Error("node daemon stalled: store lock held past limit; exiting for restart",
				"holder", hold.Holder, "held_for", math.Round(age.Seconds()), "seq", hold.Seq, "limit", limit)
			path, err := d.writeGoroutineDump(time.Now())
			if err != nil {
				d.cfg.Logger.Warn("goroutine dump failed", "err", err)
			} else {
				d.cfg.Logger.Info("goroutine dump written", "path", path)
			}
			exit(ExitInternal)
			return
		}
	}
}
