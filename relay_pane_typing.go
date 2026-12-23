package panewire

import (
	"sync"
	"time"
)

// relayPaneTyping is what the relay is typing into panes, which its journals
// hold only once the submission is over. The pane sweep reads it before it
// completes a consult from its report (docs/pane-sweep.md, "A consult that
// left its report"). It is held in memory: that sweep runs in this process.
type relayPaneTyping struct {
	mu    sync.Mutex
	open  map[string]int
	typed map[string]time.Time
}

// begin marks a delivery to pane as in flight until the returned func runs,
// which must be after the delivery's journal row is written.
func (t *relayPaneTyping) begin(pane string) func() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open == nil {
		t.open = map[string]int{}
	}
	t.open[pane]++
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.open[pane]--; t.open[pane] <= 0 {
			delete(t.open, pane)
		}
	}
}

// mark records that text may have reached pane at at, proven or not.
func (t *relayPaneTyping) mark(pane string, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.typed == nil {
		t.typed = map[string]time.Time{}
	}
	t.typed[pane] = at
}

func (t *relayPaneTyping) read(pane string) (inFlight bool, typed time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.open[pane] > 0, t.typed[pane]
}
