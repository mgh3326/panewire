package fleet

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

// nodeSpawnContext is the context a spawn the hub's node executes runs under
// (hub_spawn_node.go); the receipt carries its node request id.
func nodeSpawnContext() context.Context {
	return WithNodeLaneReconcile(WithSpawnNodeRequestID(context.Background(), "node-request-1"))
}

// A node spawn in a daemon without a jobs root has no reconcile loop behind
// it, so its lane notice goes out at the spawn.
func TestNodeSpawnWithoutLaneReconcileAnnouncesAtSpawn(t *testing.T) {
	a, s, _, emitted, _ := laneRegisterFixture(t, Result{Code: 6, Err: "lanes rejected"})
	t.Setenv("PANEWIRE_LANE_STRICT", "")
	ctx := WithSpawnNodeRequestID(context.Background(), "node-request-4")
	if err := a.Spawn(ctx, s); err != nil {
		t.Fatal(err)
	}
	if len(*emitted) != 1 || !strings.Contains(flagValue((*emitted)[0].Args, "--text"), "LANE_UNREGISTERED") {
		t.Fatalf("no loop behind the spawn, notices=%v: the lane's failure would go unreported", *emitted)
	}
}

// A spawn the node executes whose registration fails sends no notice at the
// spawn: job.spawned carries the flag, the node's reconcile pass decides.
func TestNodeSpawnLeavesLaneNoticeToReconcilePass(t *testing.T) {
	a, s, _, emitted, _ := laneRegisterFixture(t, Result{Code: 6, Err: "lanes rejected"})
	t.Setenv("PANEWIRE_LANE_STRICT", "")
	if err := a.Spawn(nodeSpawnContext(), s); err != nil {
		t.Fatalf("default mode must succeed: %v", err)
	}
	if r := spawnedReceipt(t, a, s.Job); r["lane_unregistered"] != true {
		t.Fatalf("receipt lost the unregistered flag: %v", r)
	}
	if len(*emitted) != 0 {
		t.Fatalf("node spawn announced at once: %v", *emitted)
	}
	if out := a.Err.(*bytes.Buffer).String(); !strings.Contains(out, "lanes rejected") {
		t.Fatalf("the cause is no longer logged: %s", out)
	}
}

// Once the node's passes fail twice in a row, the notice names the passes and
// the last reason, and keeps the spawn-time text form and event id.
func TestNodeLaneNoticeNamesPassesAndRedactedReason(t *testing.T) {
	a, s, _, emitted, _ := laneRegisterFixture(t, Result{Code: 6, Err: "lanes rejected"})
	t.Setenv("PANEWIRE_LANE_STRICT", "")
	if err := a.Spawn(nodeSpawnContext(), s); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("lanes rejected by hub: refused token=private-value")
	if err := a.noticeNodeLaneUnregistered(context.Background(), s.Job, a.machine(), 2, cause); err != nil {
		t.Fatal(err)
	}
	if len(*emitted) != 1 {
		t.Fatalf("emits=%d, want 1", len(*emitted))
	}
	args := (*emitted)[0].Args
	text := flagValue(args, "--text")
	if flagValue(args, "--lane") != "desk" || flagValue(args, "--type") != "blocked" || flagValue(args, "--pane") != "w:p1" ||
		flagValue(args, "--event-id") != s.Job+"-lane-unregistered" {
		t.Fatalf("event routing: %v", args)
	}
	if !strings.HasPrefix(text, "["+s.Job+"] LANE_UNREGISTERED | ") || !strings.Contains(text, "failed on 2 node passes in a row") {
		t.Fatalf("notice does not name the passes: %q", text)
	}
	if !strings.Contains(text, "reason=lanes rejected by hub: refused token=<redacted>") {
		t.Fatalf("notice does not carry the redacted last reason: %q", text)
	}
	if strings.Contains(text, "READY") || strings.Contains(text, "ESC") {
		t.Fatalf("notice carries a wait keyword: %q", text)
	}
	for _, c := range *emitted {
		if strings.Contains(strings.Join(c.Args, " "), "private-value") {
			t.Fatal("notice leaked a credential")
		}
	}
}

// A notice that the emit does not deliver is returned, so the pass tries again.
func TestNodeLaneNoticeUndeliveredIsReturned(t *testing.T) {
	a, s, f, _, _ := laneRegisterFixture(t, Result{Code: 6, Err: "lanes rejected"})
	t.Setenv("PANEWIRE_LANE_STRICT", "")
	if err := a.Spawn(nodeSpawnContext(), s); err != nil {
		t.Fatal(err)
	}
	original := f.Do
	f.Do = func(c Command) Result {
		if c.Name == "panewire" && len(c.Args) > 0 && c.Args[0] == "emit" {
			return Result{Code: 1, Err: "socket down"}
		}
		return original(c)
	}
	if err := a.noticeNodeLaneUnregistered(context.Background(), s.Job, a.machine(), 2, nil); err == nil {
		t.Fatal("undelivered notice reported as sent")
	}
}

// A job that has ended gets no notice, even when its lane is still missing.
func TestNodeLaneNoticeSkipsEndedJob(t *testing.T) {
	a, s, _, emitted, _ := laneRegisterFixture(t, Result{Code: 6, Err: "lanes rejected"})
	t.Setenv("PANEWIRE_LANE_STRICT", "")
	if err := a.Spawn(nodeSpawnContext(), s); err != nil {
		t.Fatal(err)
	}
	if err := a.event(context.Background(), s.Job, "job.completed", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if err := a.noticeNodeLaneUnregistered(context.Background(), s.Job, a.machine(), 2, nil); err != nil {
		t.Fatal(err)
	}
	if len(*emitted) != 0 {
		t.Fatalf("ended job got %d notices", len(*emitted))
	}
}
