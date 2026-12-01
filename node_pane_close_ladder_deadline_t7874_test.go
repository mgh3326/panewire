package panewire

import (
	"context"
	"encoding/json"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The ladder close's optional act_before_ms (hk 7874): strict wire shapes, the
// final first-close admission gate under the ownership lock, the clock-lag
// bound, and the capability that is advertised only where the gate runs.

var ladderTestBase = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// ladderTestClock is the node's injected clock; a test steps it at a guard or
// while a command queues.
type ladderTestClock struct{ ms atomic.Int64 }

func (clock *ladderTestClock) set(at time.Time) { clock.ms.Store(at.UnixMilli()) }
func (clock *ladderTestClock) now() time.Time   { return time.UnixMilli(clock.ms.Load()).UTC() }

// ladderTimedArgs is ladderArgs with the cutoff field.
func ladderTimedArgs(id string, at time.Time) map[string]any {
	args := ladderArgs(id)
	args["act_before_ms"] = at.UnixMilli()
	return args
}

// oldLadderCloseArgs is the pre-hk-7874 decoder shape: a node that predates
// the field refuses the extended request rather than ignoring it.
type oldLadderCloseArgs struct {
	RequestID    string `json:"request_id"`
	Job          string `json:"job"`
	Node         string `json:"node"`
	Epoch        uint64 `json:"epoch"`
	Attempt      string `json:"attempt"`
	PaneID       string `json:"pane_id"`
	Name         string `json:"name"`
	AgentStatus  string `json:"agent_status"`
	Cwd          string `json:"cwd"`
	AllowUnnamed bool   `json:"allow_unnamed"`
}

// Strict wire fixtures round-trip the legacy and timed shapes; a missing
// legacy field, a null, malformed or out-of-range cutoff and an extra field
// all fail, and the legacy decoder rejects the timed shape.
func TestNodeLadderCloseDeadlineWireFixtures(t *testing.T) {
	legacy, err := json.Marshal(ladderArgs(ladderRequest))
	if err != nil {
		t.Fatal(err)
	}
	decoded, valid := decodeNodeCommandArgs(nodeCommandLadderClose, legacy)
	if args, ok := decoded.(nodeLadderCloseArgs); !valid || !ok || args.ActBeforeMS != nil {
		t.Fatalf("legacy shape refused: valid=%v args=%+v", valid, decoded)
	}
	timedRaw, err := json.Marshal(ladderTimedArgs(ladderRequest, ladderTestBase))
	if err != nil {
		t.Fatal(err)
	}
	decoded, valid = decodeNodeCommandArgs(nodeCommandLadderClose, timedRaw)
	timed, ok := decoded.(nodeLadderCloseArgs)
	if !valid || !ok || timed.ActBeforeMS == nil || *timed.ActBeforeMS != ladderTestBase.UnixMilli() {
		t.Fatalf("timed shape refused: valid=%v args=%+v", valid, decoded)
	}
	round, err := json.Marshal(timed)
	if err != nil {
		t.Fatal(err)
	}
	decoded, valid = decodeNodeCommandArgs(nodeCommandLadderClose, round)
	if again, ok := decoded.(nodeLadderCloseArgs); !valid || !ok || again.ActBeforeMS == nil || *again.ActBeforeMS != *timed.ActBeforeMS {
		t.Fatalf("timed shape did not round-trip: valid=%v args=%+v", valid, decoded)
	}
	var old oldLadderCloseArgs
	if decodeNodeCommandStrict(timedRaw, &old) {
		t.Fatal("the legacy decoder accepted act_before_ms")
	}

	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{name: "missing legacy field", mutate: func(a map[string]any) { delete(a, "cwd") }},
		{name: "null cutoff", mutate: func(a map[string]any) { a["act_before_ms"] = nil }},
		{name: "malformed cutoff", mutate: func(a map[string]any) { a["act_before_ms"] = "soon" }},
		{name: "zero cutoff", mutate: func(a map[string]any) { a["act_before_ms"] = 0 }},
		{name: "negative cutoff", mutate: func(a map[string]any) { a["act_before_ms"] = -1 }},
		{name: "out-of-range cutoff", mutate: func(a map[string]any) { a["act_before_ms"] = int64(ladderActBeforeMaxMS) + 1 }},
		{name: "extra field", mutate: func(a map[string]any) { a["act_before"] = 1 }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			args := ladderTimedArgs(ladderRequest, ladderTestBase)
			test.mutate(args)
			raw, err := json.Marshal(args)
			if err != nil {
				t.Fatal(err)
			}
			if _, valid := decodeNodeCommandArgs(nodeCommandLadderClose, raw); valid {
				t.Fatalf("%s: accepted %s", test.name, raw)
			}
		})
	}
}

// At equality with nowUTC plus the bound the final gate refuses before the
// runner; one millisecond later it passes and the pane closes once.
func TestNodeLadderCloseDeadlineEqualityRefuses(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	client := ladderNode(t, fake, root)
	client.now = clock.now
	atEquality := ladderTestBase.Add(ladderActBeforeClockBound)
	result, code := nodeRun(t, client, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, atEquality))
	if code != "" || result["state"] != nodeLadderRefused || result["reason"] != ladderDeadlinePassed {
		t.Fatalf("equality code=%q result=%v", code, result)
	}
	if fake.called("pane", "close") != 0 {
		t.Fatalf("equality closed the pane: %v", fake.calls)
	}
	if names := ladderRecords(t, root); len(names) != 0 {
		t.Fatalf("equality left a record: %v", names)
	}

	before := atEquality.Add(time.Millisecond)
	beforeRoot := t.TempDir()
	beforeFake := idlePaneHerdr()
	beforeClient := ladderNode(t, beforeFake, beforeRoot)
	beforeClient.now = clock.now
	result, code = nodeRun(t, beforeClient, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, before))
	wantLadder(t, result, code, nodeLadderClosed, false)
	if beforeFake.called("pane", "close") != 1 {
		t.Fatalf("a pre-cutoff request did not close once: %v", beforeFake.calls)
	}
}

// The gate reads the clock after the final pane guards: a clock stepped past
// the cutoff during those reads refuses, with zero first close calls.
func TestNodeLadderCloseDeadlineClockStepsAtFinalGuard(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	base := fake.run
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	cutoff := ladderTestBase.Add(ladderActBeforeClockBound).Add(time.Minute)
	client := ladderNode(t, fake, root)
	client.now = clock.now
	client.nodeHerdr = func(ctx context.Context, args ...string) ([]byte, error) {
		if len(args) >= 2 && args[0] == "pane" && args[1] == "read" {
			// Simulated latency: the final guards ran while the wall clock
			// advanced to the cutoff's refusal point (cutoff minus the bound).
			clock.set(cutoff.Add(-ladderActBeforeClockBound))
		}
		return base(ctx, args...)
	}
	result, code := nodeRun(t, client, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, cutoff))
	if code != "" || result["state"] != nodeLadderRefused || result["reason"] != ladderDeadlinePassed {
		t.Fatalf("stepped clock code=%q result=%v", code, result)
	}
	if fake.called("pane", "close") != 0 {
		t.Fatalf("a stepped clock still closed: %v", fake.calls)
	}
}

// A frame delivered before the cutoff but queued behind the node's acting
// lock until after it is refused: the gate runs when the runner is entered,
// not when the command is delivered.
func TestNodeLadderCloseDeadlineQueuedFrameIsRefused(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	client := ladderNode(t, fake, root)
	client.now = clock.now
	cutoff := ladderTestBase.Add(ladderActBeforeClockBound).Add(time.Minute)
	raw, err := json.Marshal(ladderTimedArgs(ladderRequest, cutoff))
	if err != nil {
		t.Fatal(err)
	}
	client.nodeCommandMu.Lock()
	done := make(chan struct{})
	var result any
	var code string
	go func() {
		defer close(done)
		result, code = client.runNodeCommand(context.Background(), nodeCommandLadderClose, raw)
	}()
	// Simulated node queueing: the command waits on the acting lock while the
	// clock passes the cutoff.
	time.Sleep(20 * time.Millisecond)
	clock.set(cutoff.Add(-ladderActBeforeClockBound))
	client.nodeCommandMu.Unlock()
	<-done
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if code != "" || decoded["state"] != nodeLadderRefused || decoded["reason"] != ladderDeadlinePassed {
		t.Fatalf("queued frame code=%q result=%v", code, decoded)
	}
	if fake.called("pane", "close") != 0 {
		t.Fatalf("a queued frame closed after the cutoff: %v", fake.calls)
	}
}

// A settled K answers before the gate: a closed recorded before the cutoff
// still replays after it.
func TestNodeLadderCloseDeadlineReplaysSettledK(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	client := ladderNode(t, fake, root)
	client.now = clock.now
	cutoff := ladderTestBase.Add(time.Hour)
	result, code := nodeRun(t, client, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, cutoff))
	wantLadder(t, result, code, nodeLadderClosed, false)
	clock.set(cutoff.Add(time.Hour))
	result, code = nodeRun(t, client, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, cutoff))
	wantLadder(t, result, code, nodeLadderClosed, true)
	if fake.called("pane", "close") != 1 {
		t.Fatalf("a post-cutoff replay closed again: %v", fake.calls)
	}
}

// A record left closing is settled unknown on replay, even with a cutoff that
// has already passed: the cutoff never runs before the journal lookup.
func TestNodeLadderCloseDeadlineSettlesRecoveredClosing(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	client := ladderNode(t, fake, root)
	client.now = clock.now
	store, err := client.openLadderStore()
	if err != nil {
		t.Fatal(err)
	}
	args := nodeLadderCloseArgs{Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1"}
	record := nodeLadderRecord{Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1", State: nodeLadderClosing}
	if err := store.write(ladderKName(ladderKey(args)), record); err != nil {
		t.Fatal(err)
	}
	store.close()
	expired := ladderTestBase.Add(-time.Hour)
	result, code := nodeRun(t, client, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, expired))
	wantLadder(t, result, code, nodeLadderUnknown, true)
	if fake.called("pane", "close") != 0 {
		t.Fatalf("a recovered closing ran after expiry: %v", fake.calls)
	}
}

// The gate adds the clock-lag bound, so a wider bound refuses earlier. The same
// cutoff passes under the production bound and refuses under a wider one, so
// dropping the bound from the comparison is observable.
func TestNodeLadderCloseDeadlineUsesTheClockBound(t *testing.T) {
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	cutoff := ladderTestBase.Add(30 * time.Minute)

	defaultRoot := t.TempDir()
	defaultFake := idlePaneHerdr()
	defaultClient := ladderNode(t, defaultFake, defaultRoot)
	defaultClient.now = clock.now
	result, code := nodeRun(t, defaultClient, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, cutoff))
	wantLadder(t, result, code, nodeLadderClosed, false)
	if defaultFake.called("pane", "close") != 1 {
		t.Fatalf("production bound did not close: %v", defaultFake.calls)
	}

	wideRoot := t.TempDir()
	wideFake := idlePaneHerdr()
	wideClient := ladderNode(t, wideFake, wideRoot)
	wideClient.now = clock.now
	wideClient.ladderClockBound = func() (time.Duration, bool) { return time.Hour, true }
	result, code = nodeRun(t, wideClient, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, cutoff))
	if code != "" || result["state"] != nodeLadderRefused || result["reason"] != ladderDeadlinePassed {
		t.Fatalf("wide bound code=%q result=%v", code, result)
	}
	if wideFake.called("pane", "close") != 0 {
		t.Fatalf("wide bound closed: %v", wideFake.calls)
	}
}

// Without a usable bound the node declines timed admission: it refuses, and
// never falls back to an untimed close, even with a future cutoff.
func TestNodeLadderCloseDeadlineDeclinesWithoutBound(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	client := ladderNode(t, fake, root)
	client.ladderClockBound = func() (time.Duration, bool) { return 0, false }
	result, code := nodeRun(t, client, nodeCommandLadderClose, ladderTimedArgs(ladderRequest, ladderTestBase.Add(time.Hour)))
	if code != "" || result["state"] != nodeLadderRefused || result["reason"] != ladderDeadlinePassed {
		t.Fatalf("no bound code=%q result=%v", code, result)
	}
	if fake.called("pane", "close") != 0 {
		t.Fatalf("no bound fell back to an untimed close: %v", fake.calls)
	}
}

// The deadline capability is advertised only where the gate runs and a bound
// is available. A node without close ops never advertises it.
func TestNodeLadderCloseDeadlineCapability(t *testing.T) {
	client := &HubClient{nodeHubClose: &fakeHubClose{watcher: fleet.HubCloseWatcherAware}}
	capabilities := client.spawnHelloCapabilities(t.Context())
	if !slices.Contains(capabilities, hubCapabilityLadderDeadline) {
		t.Fatalf("capabilities %v lack %s", capabilities, hubCapabilityLadderDeadline)
	}
	client.ladderClockBound = func() (time.Duration, bool) { return 0, false }
	capabilities = client.spawnHelloCapabilities(t.Context())
	if slices.Contains(capabilities, hubCapabilityLadderDeadline) {
		t.Fatalf("capabilities %v advertise the deadline without a usable bound", capabilities)
	}
	unready := &HubClient{nodeHubClose: &fakeHubClose{watcher: fleet.HubCloseWatcherAware, notReady: true}}
	if slices.Contains(unready.spawnHelloCapabilities(t.Context()), hubCapabilityLadderDeadline) {
		t.Fatal("an unready node advertised the deadline capability")
	}
}
