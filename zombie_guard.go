package panewire

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/mgh3326/panewire/internal/zombies"
)

const (
	// zombieWarnThreshold is how many defunct children the daemon may hold
	// before the guard warns. A healthy daemon holds none for longer than a
	// scheduling tick; hk 7992 found 4779 on a host limited to 5333 processes.
	zombieWarnThreshold = 50
	// zombieWarnInterval is the least time between two warnings.
	zombieWarnInterval = time.Hour
	// zombieCheckInterval is how often the guard counts. It counts far more
	// often than it warns so a burst is seen within the minute.
	zombieCheckInterval = time.Minute
)

// zombieGuard warns when the daemon's own defunct children pile up: children
// that exited and were never waited on. It only warns; it never signals or
// reaps anything. The count and the warning never carry a command line.
type zombieGuard struct {
	count     func() (int, error)
	now       func() time.Time
	logger    *slog.Logger
	every     time.Duration
	threshold int
	interval  time.Duration
	lastWarn  time.Time
}

func newZombieGuard(logger *slog.Logger) *zombieGuard {
	pid := os.Getpid()
	return &zombieGuard{
		count:     func() (int, error) { return zombies.Children(pid) },
		now:       time.Now,
		logger:    logger,
		every:     zombieCheckInterval,
		threshold: zombieWarnThreshold,
		interval:  zombieWarnInterval,
	}
}

// check counts once and warns when the count exceeds the threshold and no
// warning was logged in the last interval.
func (g *zombieGuard) check() {
	n, err := g.count()
	if err != nil {
		g.logger.Debug("zombie child count unavailable", "error", err)
		return
	}
	if n <= g.threshold {
		return
	}
	now := g.now()
	if !g.lastWarn.IsZero() && now.Sub(g.lastWarn) < g.interval {
		return
	}
	g.lastWarn = now
	g.logger.Warn("daemon has unreaped defunct children", "count", n, "threshold", g.threshold)
}

// Run checks every g.every until ctx ends.
func (g *zombieGuard) Run(ctx context.Context) {
	ticker := time.NewTicker(g.every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.check()
		}
	}
}
