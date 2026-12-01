package panewire

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The request-scoped ladder close fence (hk 7875): strict wire shapes, a
// durable tombstone for one request only, the K verdict answered before it, and
// legacy calls keeping the K-wide fence.

// requestFenceMap is the extended wire shape: request_only:true with the full K.
func requestFenceMap(id string) map[string]any {
	return map[string]any{"request_id": id, "job": closeOpJob, "node": "machine-a", "epoch": 1, "attempt": closeOpAttempt, "pane_id": "w1:p1", "request_only": true}
}

// oldLadderFenceArgs is the pre-hk-7875 decoder shape: a node that predates the
// field refuses the extended request rather than ignoring it.
type oldLadderFenceArgs struct {
	RequestID string `json:"request_id"`
	Job       string `json:"job"`
	Node      string `json:"node"`
	Epoch     uint64 `json:"epoch"`
	Attempt   string `json:"attempt"`
	PaneID    string `json:"pane_id"`
}

func decodeLadderFence(t *testing.T, args map[string]any) (nodeLadderFenceArgs, bool) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	decoded, valid := decodeNodeCommandArgs(nodeCommandLadderFence, raw)
	fence, ok := decoded.(nodeLadderFenceArgs)
	if !valid || !ok {
		return fence, false
	}
	return fence, true
}

// Strict fixtures cover the request-id-only legacy fence, the full-K legacy
// fence, and the extended shape; the extended shape requires request_only:true
// with the complete K and is refused by an old decoder.
func TestNodeLadderFenceRequestOnlyWireFixtures(t *testing.T) {
	legacyID := map[string]any{"request_id": ladderRequest}
	fence, valid := decodeLadderFence(t, legacyID)
	if !valid || fence.RequestOnly != nil || fence.Job != "" {
		t.Fatalf("request-id-only shape: valid=%v args=%+v", valid, fence)
	}
	legacyK := map[string]any{"request_id": ladderRequest, "job": closeOpJob, "node": "machine-a", "epoch": 1, "attempt": closeOpAttempt, "pane_id": "w1:p1"}
	fence, valid = decodeLadderFence(t, legacyK)
	if !valid || fence.RequestOnly != nil || fence.PaneID != "w1:p1" {
		t.Fatalf("full-K shape: valid=%v args=%+v", valid, fence)
	}
	extended := requestFenceMap(ladderRequest)
	fence, valid = decodeLadderFence(t, extended)
	if !valid || fence.RequestOnly == nil || !*fence.RequestOnly || fence.Job != closeOpJob || fence.Epoch != 1 {
		t.Fatalf("extended shape: valid=%v args=%+v", valid, fence)
	}
	round, err := json.Marshal(fence)
	if err != nil {
		t.Fatal(err)
	}
	var old oldLadderFenceArgs
	if decodeNodeCommandStrict(round, &old) {
		t.Fatal("the legacy decoder accepted request_only")
	}
	decoded, valid := decodeNodeCommandArgs(nodeCommandLadderFence, round)
	if again, ok := decoded.(nodeLadderFenceArgs); !valid || !ok || again.RequestOnly == nil || !*again.RequestOnly || again.PaneID != "w1:p1" {
		t.Fatalf("extended shape did not round-trip: valid=%v args=%+v", valid, decoded)
	}

	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{name: "request only without K", mutate: func(a map[string]any) {
			for _, key := range []string{"job", "node", "epoch", "attempt", "pane_id"} {
				delete(a, key)
			}
		}},
		{name: "request only false", mutate: func(a map[string]any) { a["request_only"] = false }},
		{name: "null request only", mutate: func(a map[string]any) { a["request_only"] = nil }},
		{name: "malformed request only", mutate: func(a map[string]any) { a["request_only"] = "yes" }},
		{name: "extended without a K field", mutate: func(a map[string]any) { delete(a, "pane_id") }},
		{name: "extra field", mutate: func(a map[string]any) { a["k_wide"] = true }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			args := requestFenceMap(ladderRequest)
			test.mutate(args)
			if _, valid := decodeLadderFence(t, args); valid {
				t.Fatalf("%s: accepted the extended shape", test.name)
			}
		})
	}
	// A repeated name decodes to its last value, so the extended object must
	// refuse duplicates rather than silently select one.
	for name, raw := range map[string]json.RawMessage{
		"duplicate request_only": json.RawMessage(`{"request_id":"` + ladderRequest + `","job":"` + closeOpJob + `","node":"machine-a","epoch":1,"attempt":"` + closeOpAttempt + `","pane_id":"w1:p1","request_only":false,"request_only":true}`),
		"duplicate pane":         json.RawMessage(`{"request_id":"` + ladderRequest + `","job":"` + closeOpJob + `","node":"machine-a","epoch":1,"attempt":"` + closeOpAttempt + `","pane_id":"w1:p2","pane_id":"w1:p1","request_only":true}`),
	} {
		if _, valid := decodeNodeCommandArgs(nodeCommandLadderFence, raw); valid {
			t.Fatalf("%s: accepted a duplicate field: %s", name, raw)
		}
	}
}

// The request tombstone validates or binds the request index: reusing a request
// id for another K is refused on both the fence and the close.
func TestNodeLadderRequestFenceRefusesAnotherK(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	client := ladderNode(t, fake, root)
	result, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest))
	wantLadder(t, result, code, nodeLadderFenced, false)
	other := requestFenceMap(ladderRequest)
	other["epoch"] = 2
	if _, code := nodeRun(t, client, nodeCommandLadderFence, other); code != "invalid_args" {
		t.Fatalf("mismatched K fence code=%q", code)
	}
	closeArgs := ladderArgs(ladderRequest)
	closeArgs["epoch"] = 2
	if _, code := nodeRun(t, client, nodeCommandLadderClose, closeArgs); code != "invalid_args" {
		t.Fatalf("mismatched K close code=%q", code)
	}
	if fake.called("pane", "close") != 0 {
		t.Fatalf("a mismatched K acted: %v", fake.calls)
	}
}

// A request fenced before delivery stays inert across a node restart, and a
// later request for the same K still closes exactly once. The request tombstone
// never overrides the K verdict an earlier close wrote.
func TestNodeLadderRequestFenceOrdersDelayedRequests(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	client := ladderNode(t, fake, root)
	result, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest))
	wantLadder(t, result, code, nodeLadderFenced, false)

	restarted := ladderNode(t, fake, root)
	result, code = nodeRun(t, restarted, nodeCommandLadderClose, ladderArgs(ladderRequest))
	wantLadder(t, result, code, nodeLadderFenced, true)
	if fake.called("pane", "close") != 0 {
		t.Fatalf("a fenced request closed the pane: %v", fake.calls)
	}
	result, code = nodeRun(t, restarted, nodeCommandLadderClose, ladderArgs(ladderRequest2))
	wantLadder(t, result, code, nodeLadderClosed, false)
	if fake.called("pane", "close") != 1 {
		t.Fatalf("the successor request did not close once: %v", fake.calls)
	}
	// The K now has a verdict: the delayed request answers it, not its own
	// tombstone.
	result, code = nodeRun(t, restarted, nodeCommandLadderClose, ladderArgs(ladderRequest))
	wantLadder(t, result, code, nodeLadderClosed, true)
	// A retried request-scoped fence also answers the K verdict, even though
	// A's own tombstone is still stored.
	result, code = nodeRun(t, restarted, nodeCommandLadderFence, requestFenceMap(ladderRequest))
	wantLadder(t, result, code, nodeLadderClosed, true)
	if fake.called("pane", "close") != 1 {
		t.Fatalf("a replayed request closed again: %v", fake.calls)
	}
}

// A close that won is answered by the fence, and the request-scoped fence never
// replaces the final K record.
func TestNodeLadderRequestFenceAfterCloseReturnsTheKResult(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	client := ladderNode(t, fake, root)
	result, code := nodeRun(t, client, nodeCommandLadderClose, ladderArgs(ladderRequest))
	wantLadder(t, result, code, nodeLadderClosed, false)
	result, code = nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest))
	wantLadder(t, result, code, nodeLadderClosed, true)
	store, err := client.openLadderStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	var k nodeLadderRecord
	if found, err := store.read(ladderKName(ladderKey(ladderCloseArgsFromMap(t, ladderArgs(ladderRequest)))), &k); err != nil || !found || k.State != nodeLadderClosed {
		t.Fatalf("K record found=%v state=%q err=%v", found, k.State, err)
	}
	var request nodeLadderRecord
	if found, err := store.read(ladderRequestName(ladderRequest), &request); err != nil || !found || request.State == nodeLadderFenced {
		t.Fatalf("request record found=%v state=%q err=%v", found, request.State, err)
	}
}

// A fence after an interrupted intent settles it unknown; the fence never
// writes a tombstone over an intent that may have acted.
func TestNodeLadderRequestFenceSettlesInterruptedIntent(t *testing.T) {
	root := t.TempDir()
	client := ladderNode(t, idlePaneHerdr(), root)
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
	result, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest))
	wantLadder(t, result, code, nodeLadderUnknown, true)
	if len(ladderRecords(t, root)) != 1 {
		t.Fatalf("records=%v", ladderRecords(t, root))
	}
}

// A legacy K-wide tombstone is the K verdict: the request-scoped fence answers
// it and writes no request tombstone.
func TestNodeLadderRequestFenceHonorsAnOldKTombstone(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	client := ladderNode(t, fake, root)
	legacy := map[string]any{"request_id": ladderRequest, "job": closeOpJob, "node": "machine-a", "epoch": 1, "attempt": closeOpAttempt, "pane_id": "w1:p1"}
	result, code := nodeRun(t, client, nodeCommandLadderFence, legacy)
	wantLadder(t, result, code, nodeLadderFenced, false)
	result, code = nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest2))
	store, err := client.openLadderStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	var request nodeLadderRecord
	if found, err := store.read(ladderRequestName(ladderRequest2), &request); err != nil || !found || request.State != "" {
		t.Fatalf("request tombstone was written over a K verdict: found=%v state=%q err=%v", found, request.State, err)
	}
	wantLadder(t, result, code, nodeLadderFenced, true)
	result, code = nodeRun(t, client, nodeCommandLadderClose, ladderArgs(ladderRequest2))
	wantLadder(t, result, code, nodeLadderFenced, true)
	if fake.called("pane", "close") != 0 {
		t.Fatalf("the K tombstone was ignored: %v", fake.calls)
	}
}

// A fenced answer names what it settled: the request id or the K. The hub
// restages only a request tombstone.
func TestNodeLadderFenceNamesItsScope(t *testing.T) {
	root := t.TempDir()
	fake := idlePaneHerdr()
	client := ladderNode(t, fake, root)
	result, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest2))
	if code != "" || result["state"] != nodeLadderFenced || result["scope"] != nodeLadderFenceScopeRequest || result["replayed"] == true {
		t.Fatalf("fresh request fence: code=%q result=%v", code, result)
	}
	result, code = nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest2))
	if code != "" || result["scope"] != nodeLadderFenceScopeRequest || result["replayed"] != true {
		t.Fatalf("replayed request fence: code=%q result=%v", code, result)
	}
	legacy := map[string]any{"request_id": ladderRequest, "job": closeOpJob, "node": "machine-a", "epoch": 1, "attempt": closeOpAttempt, "pane_id": "w1:p1"}
	if result, code = nodeRun(t, client, nodeCommandLadderFence, legacy); code != "" {
		t.Fatalf("K-wide fence: code=%q result=%v", code, result)
	}
	result, code = nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest2))
	if code != "" || result["state"] != nodeLadderFenced || result["scope"] != nodeLadderFenceScopeKey {
		t.Fatalf("request fence over an existing K tombstone: code=%q result=%v", code, result)
	}
}

// An unreadable journal is an error, never a conclusive fence.
func TestNodeLadderRequestFenceJournalFailuresAreErrors(t *testing.T) {
	root := t.TempDir()
	client := ladderNode(t, idlePaneHerdr(), root)
	dir := filepath.Join(root, ladderCloseDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	kArgs := nodeLadderCloseArgs{Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1"}
	if err := os.WriteFile(filepath.Join(dir, ladderKName(ladderKey(kArgs))), []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest)); code != "journal_failed" {
		t.Fatalf("unreadable K code=%q", code)
	}
	other := t.TempDir()
	otherClient := ladderNode(t, idlePaneHerdr(), other)
	otherDir := filepath.Join(other, ladderCloseDir)
	if err := os.MkdirAll(otherDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(otherDir, ladderRequestName(ladderRequest)), []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, code := nodeRun(t, otherClient, nodeCommandLadderFence, requestFenceMap(ladderRequest)); code != "journal_failed" {
		t.Fatalf("unreadable request index code=%q", code)
	}
	if len(ladderRecords(t, other)) != 0 {
		t.Fatalf("an unreadable index left a K record: %v", ladderRecords(t, other))
	}
}

// A failed durable write is not acknowledged as a fence.
func TestNodeLadderRequestFenceFailedWriteIsAnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a read-only directory does not stop root")
	}
	root := t.TempDir()
	client := ladderNode(t, idlePaneHerdr(), root)
	store, err := client.openLadderStore()
	if err != nil {
		t.Fatal(err)
	}
	binding := nodeLadderRecord{Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1"}
	if _, same, err := store.bindRequest(ladderRequest, binding); err != nil || !same {
		t.Fatalf("binding the request index: same=%v err=%v", same, err)
	}
	store.close()
	dir := filepath.Join(root, ladderCloseDir)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o700)
	if _, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest)); code != "journal_failed" {
		t.Fatalf("request tombstone write code=%q", code)
	}
	legacy := map[string]any{"request_id": ladderRequest2, "job": closeOpJob, "node": "machine-a", "epoch": 1, "attempt": closeOpAttempt, "pane_id": "w1:p1"}
	if _, code := nodeRun(t, client, nodeCommandLadderFence, legacy); code != "journal_failed" {
		t.Fatalf("K tombstone write code=%q", code)
	}
}

// The recovery capability is advertised with close ops whether or not the
// deadline capability is usable, and a node with an unusable clock bound still
// fences one request.
func TestNodeLadderRequestFenceCapabilityIsIndependent(t *testing.T) {
	client := &HubClient{nodeHubClose: &fakeHubClose{watcher: fleet.HubCloseWatcherAware}}
	capabilities := client.spawnHelloCapabilities(t.Context())
	if !slices.Contains(capabilities, hubCapabilityLadderRecovery) || !slices.Contains(capabilities, hubCapabilityLadderDeadline) {
		t.Fatalf("capabilities %v lack the ladder extensions", capabilities)
	}
	client.ladderClockBound = func() (time.Duration, bool) { return 0, false }
	capabilities = client.spawnHelloCapabilities(t.Context())
	if !slices.Contains(capabilities, hubCapabilityLadderRecovery) {
		t.Fatalf("capabilities %v lack %s without a usable clock bound", capabilities, hubCapabilityLadderRecovery)
	}
	if slices.Contains(capabilities, hubCapabilityLadderDeadline) {
		t.Fatalf("capabilities %v advertise the deadline without a usable bound", capabilities)
	}
	unready := &HubClient{nodeHubClose: &fakeHubClose{watcher: fleet.HubCloseWatcherAware, notReady: true}}
	capabilities = unready.spawnHelloCapabilities(t.Context())
	if slices.Contains(capabilities, hubCapabilityLadderRecovery) {
		t.Fatalf("capabilities %v advertise recovery without close ops", capabilities)
	}

	root := t.TempDir()
	fake := idlePaneHerdr()
	fenceClient := ladderNode(t, fake, root)
	fenceClient.ladderClockBound = func() (time.Duration, bool) { return 0, false }
	result, code := nodeRun(t, fenceClient, nodeCommandLadderFence, requestFenceMap(ladderRequest))
	wantLadder(t, result, code, nodeLadderFenced, false)
	result, code = nodeRun(t, fenceClient, nodeCommandLadderClose, ladderArgs(ladderRequest))
	wantLadder(t, result, code, nodeLadderFenced, true)
	if fake.called("pane", "close") != 0 {
		t.Fatalf("the fence depended on the deadline capability: %v", fake.calls)
	}
}

// A parseable request index with a state outside the schema is unreadable: the
// close and the fence fail instead of treating it as an unfenced binding.
func TestNodeLadderRequestFenceRejectsAnUnreadableIndex(t *testing.T) {
	for _, state := range []string{nodeLadderClosing, "fence"} {
		t.Run(state, func(t *testing.T) {
			root := t.TempDir()
			fake := idlePaneHerdr()
			client := ladderNode(t, fake, root)
			store, err := client.openLadderStore()
			if err != nil {
				t.Fatal(err)
			}
			record := nodeLadderRecord{Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1", State: state}
			if err := store.write(ladderRequestName(ladderRequest), record); err != nil {
				t.Fatal(err)
			}
			store.close()
			if _, code := nodeRun(t, client, nodeCommandLadderClose, ladderArgs(ladderRequest)); code != "journal_failed" {
				t.Fatalf("close code=%q", code)
			}
			if _, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest)); code != "journal_failed" {
				t.Fatalf("extended fence code=%q", code)
			}
			if _, code := nodeRun(t, client, nodeCommandLadderFence, map[string]any{"request_id": ladderRequest}); code != "journal_failed" {
				t.Fatalf("request-id fence code=%q", code)
			}
			if fake.called("pane", "close") != 0 {
				t.Fatalf("an unreadable index reached the close: %v", fake.calls)
			}
		})
	}
}

// A K record whose embedded binding or state is wrong is not a verdict for the
// requested K: the fence answers an error, never a conclusive state.
func TestNodeLadderRequestFenceRejectsAForeignKRecord(t *testing.T) {
	for name, record := range map[string]nodeLadderRecord{
		"another pane":  {Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p2", State: nodeLadderClosed},
		"another epoch": {Job: closeOpJob, Node: "machine-a", Epoch: 2, Attempt: closeOpAttempt, PaneID: "w1:p1", State: nodeLadderClosed},
		"invalid state": {Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1", State: nodeLadderRefused},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			client := ladderNode(t, idlePaneHerdr(), root)
			store, err := client.openLadderStore()
			if err != nil {
				t.Fatal(err)
			}
			args := nodeLadderCloseArgs{Job: closeOpJob, Node: "machine-a", Epoch: 1, Attempt: closeOpAttempt, PaneID: "w1:p1"}
			if err := store.write(ladderKName(ladderKey(args)), record); err != nil {
				t.Fatal(err)
			}
			store.close()
			if _, code := nodeRun(t, client, nodeCommandLadderFence, requestFenceMap(ladderRequest)); code != "journal_failed" {
				t.Fatalf("fence code=%q", code)
			}
		})
	}
}

// Both orders run through the shared acting lock: while one command is inside
// its critical section the other cannot act, answer, or write its journal.
type ladderRunOutcome struct {
	result map[string]any
	code   string
	err    error
}

func runLadderCommandRaw(client *HubClient, op string, args map[string]any) ladderRunOutcome {
	raw, err := json.Marshal(args)
	if err != nil {
		return ladderRunOutcome{err: err}
	}
	result, code := client.runNodeCommand(context.Background(), op, raw)
	if code != "" || result == nil {
		return ladderRunOutcome{code: code}
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return ladderRunOutcome{err: err}
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		return ladderRunOutcome{err: err}
	}
	return ladderRunOutcome{result: decoded}
}

func readRequestRecord(t *testing.T, client *HubClient, id string) (nodeLadderRecord, bool) {
	t.Helper()
	store, err := client.openLadderStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	var record nodeLadderRecord
	found, err := store.read(ladderRequestName(id), &record)
	if err != nil {
		t.Fatal(err)
	}
	return record, found
}

func ladderRecordStates(t *testing.T, client *HubClient) []string {
	t.Helper()
	store, err := client.openLadderStore()
	if err != nil {
		return nil
	}
	defer store.close()
	entries, err := os.ReadDir(store.dir)
	if err != nil {
		return nil
	}
	var states []string
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "k-") {
			continue
		}
		var record nodeLadderRecord
		if found, err := store.read(entry.Name(), &record); err == nil && found {
			states = append(states, record.State)
		}
	}
	return states
}

func TestNodeLadderRequestFenceContendsOnTheActingLock(t *testing.T) {
	// Simulated contention windows: nothing observable marks a blocked lock
	// wait, so each window asserts only that the command did not finish.
	const contentionWindow = 50 * time.Millisecond

	t.Run("fence holds the lock", func(t *testing.T) {
		root := t.TempDir()
		fake := idlePaneHerdr()
		client := ladderNode(t, fake, root)
		entered, release := make(chan struct{}), make(chan struct{})
		client.ladderFenceEnter = func() {
			close(entered)
			<-release
		}
		fenceDone := make(chan ladderRunOutcome, 1)
		go func() {
			fenceDone <- runLadderCommandRaw(client, nodeCommandLadderFence, requestFenceMap(ladderRequest))
		}()
		<-entered
		closeDone := make(chan ladderRunOutcome, 1)
		go func() { closeDone <- runLadderCommandRaw(client, nodeCommandLadderClose, ladderArgs(ladderRequest)) }()
		select {
		case got := <-closeDone:
			t.Fatalf("the close acted while the fence held the acting lock: %+v", got)
		case <-time.After(contentionWindow):
		}
		if fake.called("pane", "close") != 0 {
			t.Fatalf("the close reached herdr while the fence held the lock: %v", fake.calls)
		}
		if states := ladderRecordStates(t, client); len(states) != 0 {
			t.Fatalf("the close wrote a K record while the fence held the lock: %v", states)
		}
		close(release)
		fence := <-fenceDone
		if fence.err != nil || fence.code != "" || fence.result["state"] != nodeLadderFenced || fence.result["replayed"] == true {
			t.Fatalf("fence result=%+v", fence)
		}
		closeResult := <-closeDone
		if closeResult.err != nil || closeResult.code != "" || closeResult.result["state"] != nodeLadderFenced || closeResult.result["replayed"] != true {
			t.Fatalf("close after fence result=%+v", closeResult)
		}
		if fake.called("pane", "close") != 0 {
			t.Fatalf("the fence did not stop the close: %v", fake.calls)
		}
	})

	t.Run("close holds the lock", func(t *testing.T) {
		root := t.TempDir()
		fake := idlePaneHerdr()
		client := ladderNode(t, fake, root)
		entered, release := make(chan struct{}), make(chan struct{})
		base := fake.run
		client.nodeHerdr = func(ctx context.Context, args ...string) ([]byte, error) {
			if len(args) >= 2 && args[0] == "pane" && args[1] == "close" {
				close(entered)
				<-release
			}
			return base(ctx, args...)
		}
		closeDone := make(chan ladderRunOutcome, 1)
		go func() { closeDone <- runLadderCommandRaw(client, nodeCommandLadderClose, ladderArgs(ladderRequest)) }()
		<-entered
		request, found := readRequestRecord(t, client, ladderRequest)
		if !found || request.State != "" {
			t.Fatalf("close binding found=%v state=%q before the fence", found, request.State)
		}
		fenceDone := make(chan ladderRunOutcome, 1)
		go func() {
			fenceDone <- runLadderCommandRaw(client, nodeCommandLadderFence, requestFenceMap(ladderRequest))
		}()
		select {
		case got := <-fenceDone:
			t.Fatalf("the fence answered while the close held the acting lock: %+v", got)
		case <-time.After(contentionWindow):
		}
		if request, found := readRequestRecord(t, client, ladderRequest); !found || request.State != "" {
			t.Fatalf("the fence wrote its tombstone while the close held the lock: found=%v state=%q", found, request.State)
		}
		if states := ladderRecordStates(t, client); len(states) != 1 || states[0] != nodeLadderClosing {
			t.Fatalf("K record during the close = %v, want one closing", states)
		}
		close(release)
		closeResult := <-closeDone
		if closeResult.err != nil || closeResult.code != "" || closeResult.result["state"] != nodeLadderClosed {
			t.Fatalf("close result=%+v", closeResult)
		}
		fence := <-fenceDone
		if fence.err != nil || fence.code != "" || fence.result["state"] != nodeLadderClosed || fence.result["replayed"] != true {
			t.Fatalf("fence after close result=%+v", fence)
		}
		if fake.called("pane", "close") != 1 {
			t.Fatalf("closes=%d", fake.called("pane", "close"))
		}
	})
}

// ladderCloseArgsFromMap decodes a test wire map into the typed close args.
func ladderCloseArgsFromMap(t *testing.T, args map[string]any) nodeLadderCloseArgs {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	decoded, valid := decodeNodeCommandArgs(nodeCommandLadderClose, raw)
	closeArgs, ok := decoded.(nodeLadderCloseArgs)
	if !valid || !ok {
		t.Fatalf("close args %s refused", raw)
	}
	return closeArgs
}
