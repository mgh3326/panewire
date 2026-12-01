package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

func TestReleaseCommandDefaultOffAndHTTPDeniesOrder(t *testing.T) {
	t.Setenv(nodeReleaseConfigEnv, "")
	t.Setenv(hubReleaseConfigEnv, "")
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	client := &HubClient{machineID: "machine-a"}
	if caps := client.helloCapabilities([]string{"spawn_v2"}); slices.Contains(caps, nodeReleaseCapability) {
		t.Fatalf("default node advertised release capability: %v", caps)
	}
	args := releaseCommandArgs{Action: releaseCommandPrepare, Permit: grant}
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	reply, code := client.runNodeCommand(t.Context(), nodeCommandReleaseOrder, raw)
	if refused, ok := reply.(releaseCommandResult); code != "" || !ok || refused.State != "refused" || refused.Receipt.Event != "node.release.refused" {
		t.Fatalf("default node reply = %+v, %s", reply, code)
	}
	hub, server := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	_ = t14Node(t, hub, server, false)
	store := filepath.Join(t.TempDir(), "permit")
	hub.runReleaseOrders(hubReleaseEnrollment{PermitDir: store}, func() *committedNodeRelease {
		t.Fatal("disabled hub attempted to read commit authority")
		return nil
	})
	status, _, body := t14HTTP(t, http.MethodPost, nodeCommandURL(server, "machine-a"), t14OperatorToken,
		map[string]any{"op": nodeCommandReleaseOrder, "args": args})
	if status != http.StatusBadRequest {
		t.Fatalf("public command status=%d body=%s", status, body)
	}
	hub.mu.Lock()
	pending := len(hub.nodeCommands)
	hub.mu.Unlock()
	if pending != 0 {
		t.Fatalf("release request reached dispatch, pending=%d", pending)
	}
	if _, err := os.Stat(filepath.Join(store, releasePermitRecord)); !os.IsNotExist(err) {
		t.Fatalf("default hub or public command wrote permit: %v", err)
	}
}

func TestReleaseCommandReplaysAfterHostSwitchOff(t *testing.T) {
	store, root := releaseArtifactTestStore(t)
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	client := &HubClient{machineID: "machine-a"}
	saved := client.sealReleaseOutcome(store, grant, "node.release.refused", "")
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, root))
	raw, err := json.Marshal(releaseCommandArgs{Action: releaseCommandStatus, Permit: grant})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		got, code := client.runNodeCommand(t.Context(), nodeCommandReleaseOrder, raw)
		if code != "" || !reflect.DeepEqual(got, saved) || !saved.Receipt.Sealed {
			t.Fatalf("replay after opt-out = %+v %q, want sealed %+v", got, code, saved)
		}
	}
}

func TestReleaseOrderMixedVersionsKeepGitOrderIndependent(t *testing.T) {
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	previous := fleet.BuildVersion
	fleet.BuildVersion = grant.Order.Release
	t.Cleanup(func() { fleet.BuildVersion = previous })
	hub, server := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	connection := t14Node(t, hub, server, false)
	if err := wsjson.Write(t.Context(), connection, map[string]any{
		"type": "hello", "machine_id": "machine-a", "version": grant.Incumbent, "accepting": false,
		"capabilities": []string{artifactInstallCapability},
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, "legacy node version", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.nodes["machine-a"].remoteMeta["version"] == grant.Incumbent
	})
	store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	commit := func() *committedNodeRelease {
		return &committedNodeRelease{Tag: grant.Order.Release, Generation: grant.Order.Generation, Digests: map[string]string{grant.Order.Platform: grant.Order.Digest}}
	}
	if _, ok := hub.reserveReleaseOrder(store, hubReleaseTarget{Platform: grant.Order.Platform, Machines: []string{"machine-a"}}, "machine-a", commit); ok {
		t.Fatal("legacy node received release authorization")
	}
	t.Setenv(nodeReleaseConfigEnv, "")
	client := &HubClient{machineID: "machine-a"}
	raw := json.RawMessage(`{"artifact":"rstack","head":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`)
	got, code := client.runNodeCommand(t.Context(), nodeCommandArtifactInstall, raw)
	if report, ok := got.(artifactReport); code != "" || !ok || report.Artifact != "rstack" {
		t.Fatalf("legacy Git order = %+v %s", got, code)
	}
}

func TestReleaseHubKeepsAndSettlesPermitAfterIssuingDisabled(t *testing.T) {
	t.Setenv(hubReleaseConfigEnv, "")
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	previous := fleet.BuildVersion
	fleet.BuildVersion = grant.Order.Release
	t.Cleanup(func() { fleet.BuildVersion = previous })
	hub, server := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	conn := t14Node(t, hub, server, false)
	if err := wsjson.Write(t.Context(), conn, map[string]any{
		"type": "hello", "machine_id": "machine-a", "version": grant.Incumbent, "accepting": false,
		"capabilities": []string{nodeReleaseCapability},
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, "release capability registered", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.nodes["machine-a"].capabilities[nodeReleaseCapability]
	})
	settings := hubReleaseEnrollment{Issue: true, PermitDir: filepath.Join(t.TempDir(), "permit"),
		Nodes: map[string]hubReleaseTarget{"machine-a": {Platform: grant.Order.Platform, Machines: []string{"machine-a"}}}}
	commit := &committedNodeRelease{Tag: grant.Order.Release, Generation: grant.Order.Generation,
		Digests: map[string]string{grant.Order.Platform: grant.Order.Digest}}
	run := func(settings hubReleaseEnrollment, source func() *committedNodeRelease) <-chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			hub.runReleaseOrders(settings, source)
		}()
		return done
	}
	done := run(settings, func() *committedNodeRelease { return commit })
	command := nodeCommandRead(t, conn)
	args, valid := parseReleaseCommandArgs(command["args"])
	store, err := openReleaseActivationStore(settings.PermitDir)
	if err != nil {
		t.Fatal(err)
	}
	active, err := store.active()
	if !valid || args.Action != releaseCommandPrepare || err != nil || active == nil || args.Permit != *active {
		t.Fatalf("first command reached the wire before its grant: %+v %+v %v", args, active, err)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": releaseWireResult(args.Permit, "preparing", "", "", 0, false)})
	select {
	case <-done:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	settings.Issue = false
	done = run(settings, nil)
	command = nodeCommandRead(t, conn)
	status, valid := parseReleaseCommandArgs(command["args"])
	if !valid || status.Action != releaseCommandStatus || status.Permit != args.Permit {
		t.Fatalf("opt-out settlement command = %+v", status)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": releaseWireResult(args.Permit, "terminal", "node.release.deferred", "", 1, true)})
	select {
	case <-done:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if active, err := store.active(); err != nil || active != nil {
		t.Fatalf("sealed result did not settle disabled hub's permit: %+v %v", active, err)
	}
}

func writeReleaseDisabledConfig(t *testing.T, root string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "node-release.json")
	if err := writeArtifactRecord(path, nodeReleaseEnrollment{Store: root}); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReleaseSpawnFenceAcrossDaemonProcesses(t *testing.T) {
	store, root := releaseArtifactTestStore(t)
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, root))
	client := &HubClient{}
	unlockSpawn, _ := client.nodeAdmission().tryAdmit("", 1)
	if unlockSpawn == nil {
		t.Fatal("idle node refused spawn")
	}
	if unlock, err := lockReleaseSpawnFence(store.releaseDir(), true); err == nil {
		unlock()
		t.Fatal("activation overlapped an admitted launch")
	}
	unlockSpawn()

	store, intent := prepareReleaseSupervisorFixture(t)
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, store.root))
	unlock, err := lockReleaseSpawnFence(store.releaseDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	assertChildRefuses := func() {
		t.Helper()
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReleaseSpawnFenceChild$")
		child.Env = append(child.Environ(), "PANEWIRE_TEST_RELEASE_FENCE_CHILD=1")
		if output, err := child.CombinedOutput(); err != nil {
			t.Fatalf("second daemon observed no fence: %v %s", err, output)
		}
	}
	assertChildRefuses()
	unlock()
	assertChildRefuses()
	intent.Phase = releaseTerminal
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	reopened, _ := (&HubClient{}).nodeAdmission().tryAdmit("", 1)
	if reopened == nil {
		t.Fatal("settled intent still blocked spawn")
	}
	reopened()
}

func TestReleaseSpawnFenceChild(t *testing.T) {
	if os.Getenv("PANEWIRE_TEST_RELEASE_FENCE_CHILD") != "1" {
		t.Skip("spawn fence helper runs in a second test process")
	}
	if unlock, _ := (&HubClient{}).nodeAdmission().tryAdmit("", 1); unlock != nil {
		unlock()
		t.Fatal("spawn admitted while activation is fenced")
	}
}

func TestReleaseCloseBarrierHoldsAcrossTrial(t *testing.T) {
	jobs := t.TempDir()
	if err := fleet.BeginCloseOpsDrain(t.Context(), jobs); err != nil {
		t.Fatal(err)
	}
	unlock, err := lockReleaseCloseScopes(t.Context(), []releaseServiceTarget{{Jobs: jobs}})
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if err := fleet.EnableCloseOps(ctx, jobs, nil, time.Now()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close admission escaped trial lock: %v", err)
	}
}

func TestReleaseHubDisconnectDoesNotClearGrant(t *testing.T) {
	hub, _ := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	path := filepath.Join(t.TempDir(), "permit")
	store, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	if err := store.reserve(grant); err != nil {
		t.Fatal(err)
	}
	hub.runReleaseOrders(hubReleaseEnrollment{PermitDir: path}, nil)
	if active, err := store.active(); err != nil || active == nil || *active != grant {
		t.Fatalf("disconnected holder lost its grant: %+v %v", active, err)
	}
}
