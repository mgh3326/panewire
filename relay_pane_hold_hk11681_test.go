package panewire

import (
	"testing"
	"time"
)

// The pane sweep holds a pane across its last delivery read and its close, so
// no relayed delivery starts in between (hk 11681).
func TestRelayPaneHoldKeepsADeliveryFromStarting_hk11681(t *testing.T) {
	client := &HubClient{}
	hold := client.nodeTaskPaneSweeper().PaneHold
	if hold == nil {
		t.Fatal("the node's sweeper holds no pane")
	}
	done := client.paneTyping.begin("p")
	if _, ok := hold("p"); ok {
		t.Fatal("held a pane a delivery is typing into")
	}
	done()
	release, ok := hold("p")
	if !ok {
		t.Fatal("a free pane was not held")
	}
	if inFlight, _ := client.paneTyping.read("p"); inFlight {
		t.Fatal("the hold reads as a delivery in flight")
	}
	started := make(chan struct{})
	go func() {
		end := client.paneTyping.begin("p")
		close(started)
		end()
	}()
	client.paneTyping.begin("other")() // another pane is not held
	select {
	case <-started:
		t.Fatal("a delivery started on a held pane")
	case <-time.After(100 * time.Millisecond): // a window that proves nothing starts
	}
	release()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the delivery did not start after the release")
	}
}
