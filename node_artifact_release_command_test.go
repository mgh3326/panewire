package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/coder/websocket"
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
	for _, event := range []string{"node.release.refused", "node.release.deferred", "node.release.current"} {
		t.Run(event, func(t *testing.T) {
			store, root := releaseArtifactTestStore(t)
			grant := testReleaseActivationPermit("machine-a", "attempt-a")
			client := &HubClient{machineID: "machine-a"}
			var version string
			if event == "node.release.current" {
				version = grant.Order.Release
			}
			saved := client.sealReleaseOutcome(store, grant, event, version)
			t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, root))
			raw, err := json.Marshal(releaseCommandArgs{Action: releaseCommandStatus, Permit: grant})
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				got, code := client.runNodeCommand(t.Context(), nodeCommandReleaseOrder, raw)
				if code != "" || !reflect.DeepEqual(got, saved) || !saved.Receipt.Sealed || saved.Receipt.Event != event {
					t.Fatalf("replay after opt-out = %+v %q, want sealed %+v", got, code, saved)
				}
			}
		})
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
		"capabilities": []string{nodeReleaseCapability, nodeReleaseArmCapability},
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
	done = run(settings, func() *committedNodeRelease { return commit })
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

func TestReleaseHubSettlesAcceptanceDisabledBeforePrepare(t *testing.T) {
	if runReleaseDecisionInChild(t) {
		return
	}
	nodeStore, client, grant := currentReleaseDecisionFixture(t)
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, nodeStore.root))
	t.Setenv(hubReleaseConfigEnv, "")
	previous := fleet.BuildVersion
	fleet.BuildVersion = grant.Order.Release
	t.Cleanup(func() { fleet.BuildVersion = previous })
	hub, server := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	conn := t14Node(t, hub, server, false)
	if err := wsjson.Write(t.Context(), conn, map[string]any{
		"type": "hello", "machine_id": client.machineID, "version": grant.Incumbent,
		"accepting": false, "capabilities": []string{nodeReleaseCapability, nodeReleaseArmCapability},
	}); err != nil {
		t.Fatal(err)
	}
	roster := []string{client.machineID}
	eventually(t, time.Second, "withdrawn release node registered", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		node := hub.nodes[client.machineID]
		return node != nil && node.capabilities[nodeReleaseCapability] && hub.releaseRosterLocked(roster, grant.Incumbent, time.Time{})
	})
	settings := hubReleaseEnrollment{Issue: true, PermitDir: filepath.Join(t.TempDir(), "permit"),
		Nodes: map[string]hubReleaseTarget{client.machineID: {Platform: grant.Order.Platform, Machines: roster}}}
	commit := &committedNodeRelease{Tag: grant.Order.Release, Generation: grant.Order.Generation,
		Digests: map[string]string{grant.Order.Platform: grant.Order.Digest}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.runReleaseOrders(settings, func() *committedNodeRelease { return commit })
	}()
	for _, phase := range []struct {
		action releaseCommandAction
		event  string
		sealed bool
	}{
		{releaseCommandPrepare, "node.release.refused", false},
		{releaseCommandStatus, "node.release.deferred", true},
	} {
		command := nodeCommandRead(t, conn)
		args, ok := parseReleaseCommandArgs(command["args"])
		if !ok || args.Action != phase.action {
			t.Fatalf("wire action = %+v, want %s", args, phase.action)
		}
		got, code := client.runNodeCommand(t.Context(), nodeCommandReleaseOrder, command["args"])
		result, ok := got.(releaseCommandResult)
		if !ok || code != "" || result.Receipt.Event != phase.event || result.Receipt.Sealed != phase.sealed {
			t.Fatalf("%s returned %+v (%s), want %s sealed=%t", phase.action, got, code, phase.event, phase.sealed)
		}
		nodeCommandReplyTo(t, conn, command, map[string]any{"result": result})
	}
	select {
	case <-done:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	store, err := openReleaseActivationStore(settings.PermitDir)
	if err != nil {
		t.Fatal(err)
	}
	if active, err := store.active(); err != nil || active != nil {
		t.Fatalf("disabled PREPARE stranded the permit: %+v %v", active, err)
	}
	if intent, err := nodeStore.hostIntent(); err != nil || intent != nil {
		t.Fatalf("disabled PREPARE wrote a stage: %+v %v", intent, err)
	}
}

func TestReleaseHubRechecksIssuingBeforeFirstGrant(t *testing.T) {
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	previous := fleet.BuildVersion
	fleet.BuildVersion = grant.Order.Release
	t.Cleanup(func() { fleet.BuildVersion = previous })
	hub, server := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	conn := t14Node(t, hub, server, false)
	if err := wsjson.Write(t.Context(), conn, map[string]any{
		"type": "hello", "machine_id": "machine-a", "version": grant.Incumbent, "accepting": false,
		"capabilities": []string{nodeReleaseCapability, nodeReleaseArmCapability},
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
	path := filepath.Join(t.TempDir(), "issuer.json")
	if err := writeArtifactRecord(path, settings); err != nil {
		t.Fatal(err)
	}
	t.Setenv(hubReleaseConfigEnv, path)
	commit := &committedNodeRelease{Tag: grant.Order.Release, Generation: grant.Order.Generation,
		Digests: map[string]string{grant.Order.Platform: grant.Order.Digest}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.runReleaseOrders(settings, func() *committedNodeRelease { return commit })
	}()
	command := nodeCommandRead(t, conn)
	args, valid := parseReleaseCommandArgs(command["args"])
	if !valid || args.Action != releaseCommandPrepare {
		t.Fatalf("initial wire command = %+v", args)
	}
	if err := writeArtifactRecord(path, hubReleaseEnrollment{PermitDir: settings.PermitDir}); err != nil {
		t.Fatal(err)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{
		"result": releaseWireResult(args.Permit, "prepared", "", "", 0, false),
	})
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight pass attempted a first grant after switch-off")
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

func TestReleaseFreshEnrollmentInitializesPrepareLock(t *testing.T) {
	root := filepath.Join(t.TempDir(), "store")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("incumbent", filepath.Join(root, releaseHostSelector)); err != nil {
		t.Fatal(err)
	}
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	client := &HubClient{machineID: grant.Order.Machine}
	path := filepath.Join(t.TempDir(), "profile.json")
	if err := writeArtifactRecord(path, testReleaseEnrollment(root)); err != nil {
		t.Fatal(err)
	}
	t.Setenv(nodeReleaseConfigEnv, path)
	got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandPrepare, Permit: grant})
	// A mismatched order must reach the eligibility check on a fresh store.
	if reply := got.(releaseCommandResult); !reply.Receipt.Sealed || reply.Receipt.Event != "node.release.refused" {
		t.Fatalf("fresh prepare never reached the eligibility check: %+v", reply)
	}
}

func testReleaseEnrollment(root string) nodeReleaseEnrollment {
	service := releaseServiceTarget{
		Machine: "machine-a", Manager: releaseSystemd, Scope: "user", Name: "fixture.service",
		Jobs: filepath.Join(root, "jobs"), Journal: filepath.Join(root, "spawn-inbox.sqlite3"), Socket: filepath.Join(root, "daemon.sock"),
	}
	if runtime.GOOS == "darwin" {
		service.Manager, service.Scope, service.Name = releaseLaunchd, "gui/501", "fixture"
	}
	return nodeReleaseEnrollment{Accept: true, Store: root, Origin: "https://example.invalid",
		Supervisor: filepath.Join(root, "watcher"), Snapshot: filepath.Join(root, "snapshot"),
		CloseOpsProof: filepath.Join(root, "close-proof"), CompatibleTags: []string{"v1.19.0"},
		Services: []releaseServiceTarget{service}}
}

func TestReleaseDisabledNodeSealsStagedGrantWithoutSwitching(t *testing.T) {
	store, intent := prepareReleaseStagedFixture(t)
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, store.root))
	client := &HubClient{machineID: intent.Grant.Order.Machine}
	got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandGrant, Permit: intent.Grant})
	if result := got.(releaseCommandResult); !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
		t.Fatalf("disabled staged grant did not seal: %+v", result)
	}
	if !store.selectorMatchesIncumbent(t.Context(), intent) {
		t.Fatal("staged grant changed the selector")
	}
}

func TestReleaseStagedGrantRequiresSelectedPredecessor(t *testing.T) {
	for _, change := range []string{"dangling", "different bytes", "not executable", "symlink outside store"} {
		t.Run(change, func(t *testing.T) {
			store, intent := prepareReleaseStagedFixture(t)
			path := filepath.Join(store.root, intent.PreviousLink)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "dangling":
				err = os.Remove(path)
			case "different bytes":
				changed := slices.Clone(before)
				changed[len(changed)-1] ^= 1
				err = os.WriteFile(path, changed, 0700)
			case "not executable":
				err = os.Chmod(path, 0600)
			case "symlink outside store":
				outside := filepath.Join(t.TempDir(), "other")
				if err := os.WriteFile(outside, before, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				err = os.Symlink(outside, path)
			}
			if err != nil {
				t.Fatal(err)
			}
			checkReleaseStagedGrantWaitsForProof(t, store, intent, func() {
				if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, before, 0700); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestReleaseStagedGrantRetriesSelectorReadFailure(t *testing.T) {
	store, intent := prepareReleaseStagedFixture(t)
	selector := filepath.Join(store.root, releaseHostSelector)
	if err := os.Remove(selector); err != nil {
		t.Fatal(err)
	}
	// Readlink fails while the rest of the store remains writable.
	if err := os.WriteFile(selector, []byte(intent.PreviousLink), 0600); err != nil {
		t.Fatal(err)
	}
	checkReleaseStagedGrantWaitsForProof(t, store, intent, func() {
		if err := os.Remove(selector); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(intent.PreviousLink, selector); err != nil {
			t.Fatal(err)
		}
	})
}

func TestReleaseStagedSettlementOutlivesCommandDeadline(t *testing.T) {
	for _, action := range []releaseCommandAction{releaseCommandGrant, releaseCommandStatus} {
		t.Run(string(action), func(t *testing.T) {
			store, intent := prepareReleaseStagedFixture(t)
			t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, store.root))
			client := &HubClient{machineID: intent.Grant.Order.Machine}
			ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancel()
			client.runReleaseCommand(ctx, releaseCommandArgs{Action: action, Permit: intent.Grant})
			eventually(t, 3*time.Second, "staged settlement persisted without another command", func() bool {
				_, unlock, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releasePrepareLock))
				if err != nil {
					return false
				}
				defer unlock()
				saved, err := store.hostIntent()
				return err == nil && saved != nil && saved.Phase == releaseTerminal
			})
			got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandStatus, Permit: intent.Grant})
			result := got.(releaseCommandResult)
			if !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
				t.Fatalf("STATUS after original deadline = %+v", result)
			}
		})
	}
}

func TestReleaseTerminalReplayWaitsForPublication(t *testing.T) {
	store, intent := prepareReleaseStagedFixture(t)
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, store.root))
	client := &HubClient{machineID: intent.Grant.Order.Machine}
	args := releaseCommandArgs{Action: releaseCommandPrepare, Permit: intent.Grant}
	func() {
		_, unlock, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releasePrepareLock))
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()
		// Model a terminal record visible by rename while the publisher
		// still owns its lock and has yet to finish syncing the directory.
		intent.Phase = releaseTerminal
		intent.Events = []releaseActivationEvent{{Kind: "node.release.deferred", At: store.now()}}
		if err := store.writeHostIntent(intent); err != nil {
			t.Fatal(err)
		}
		got, _ := client.runReleaseCommand(t.Context(), args)
		if result := got.(releaseCommandResult); result.Receipt.Sealed || result.State != "preparing" {
			t.Fatalf("terminal reply bypassed the publication lock: %+v", result)
		}
	}()
	got, _ := client.runReleaseCommand(t.Context(), args)
	if result := got.(releaseCommandResult); !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
		t.Fatalf("terminal replay after publisher finished = %+v", result)
	}
}

func checkReleaseStagedGrantWaitsForProof(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent, repair func()) {
	t.Helper()
	profile := filepath.Join(t.TempDir(), "release.json")
	if err := writeArtifactRecord(profile, testReleaseEnrollment(store.root)); err != nil {
		t.Fatal(err)
	}
	t.Setenv(nodeReleaseConfigEnv, profile)
	client := &HubClient{machineID: intent.Grant.Order.Machine}
	permit, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	if err := permit.reserve(intent.Grant); err != nil {
		t.Fatal(err)
	}
	peer := releasePermitPeer{Machine: intent.Grant.Order.Machine, Session: intent.Grant.Session, Current: true}
	got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandGrant, Permit: intent.Grant})
	result := got.(releaseCommandResult)
	if result.Receipt.Sealed || result.Receipt.Event != "node.release.recovery_blocked" {
		t.Fatalf("GRANT without incumbent proof = %+v", result)
	}
	if ok, err := permit.settle(result.Receipt, peer); err != nil || ok {
		t.Fatalf("unproven GRANT settled permit: %t %v", ok, err)
	}
	if saved, err := store.hostIntent(); err != nil || !reflect.DeepEqual(saved, &intent) {
		t.Fatalf("failed verification rewrote staged intent: %+v %v", saved, err)
	}
	repair()
	got, _ = client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandStatus, Permit: intent.Grant})
	result = got.(releaseCommandResult)
	if !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
		t.Fatalf("STATUS after repair = %+v", result)
	}
	if ok, err := permit.settle(result.Receipt, peer); err != nil || !ok {
		t.Fatalf("verified STATUS did not settle permit: %t %v", ok, err)
	}
	if active, err := permit.active(); err != nil || active != nil {
		t.Fatalf("permit remained active after repair: %+v %v", active, err)
	}
}

func TestReleaseCancelledPrepareDoesNotSealRefusal(t *testing.T) {
	store, root := releaseArtifactTestStore(t)
	cfg := testReleaseEnrollment(root)
	p := testReleaseActivationPermit("machine-a", "attempt-a")
	p.Order.Platform = runtime.GOOS + "/" + runtime.GOARCH
	p.Machines, p.Sessions = p.Order.Machine, p.Session
	client := &HubClient{machineID: p.Order.Machine, version: p.Incumbent}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result := client.handleNewRelease(ctx, cfg, releaseCommandArgs{Action: releaseCommandPrepare, Permit: p})
	if result.Receipt.Sealed || result.State != "preparing" {
		t.Fatalf("cancellation became a definitive disposition: %+v", result)
	}
	if saved, err := loadReleaseOutcome(store, p); saved != nil || err != nil {
		t.Fatalf("cancellation left an outcome: %+v %v", saved, err)
	}
}

func TestReleaseNewEnrolledNodeAcknowledgesLegacyGitOrderOnWire(t *testing.T) {
	_, root := releaseArtifactTestStore(t)
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, root))
	fixture := newArtifactFixture(t)
	fixture.write(fixture.origin, "release", "legacy hub target")
	next := fixture.commit("legacy hub target")
	type exchange struct {
		caps  []string
		reply nodeCommandReply
		err   error
	}
	result := make(chan exchange, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			result <- exchange{err: err}
			return
		}
		defer conn.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		var hello struct {
			Type string   `json:"type"`
			Caps []string `json:"capabilities"`
		}
		if err := wsjson.Read(ctx, conn, &hello); err != nil {
			result <- exchange{err: err}
			return
		}
		if hello.Type != "hello" || !slices.Contains(hello.Caps, artifactInstallCapability) {
			result <- exchange{err: errors.New("legacy hub did not receive its artifact capability")}
			return
		}
		// The vN-1 hub ignores unknown capability names. The operation and
		// frame below are the Git artifact wire at the reviewed base.
		if err := wsjson.Write(ctx, conn, map[string]any{"type": "node.command", "request_id": "legacy-git",
			"op": "artifact.install", "args": artifactInstallArgs{Artifact: "rstack", Head: next}}); err != nil {
			result <- exchange{err: err}
			return
		}
		for {
			var raw json.RawMessage
			if err := wsjson.Read(ctx, conn, &raw); err != nil {
				result <- exchange{err: err}
				return
			}
			var envelope struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(raw, &envelope); err != nil || envelope.Type != "node.command.result" {
				continue
			}
			var reply nodeCommandReply
			if !decodeNodeCommandStrict(raw, &reply) {
				result <- exchange{err: errors.New("legacy result shape could not be decoded")}
				return
			}
			result <- exchange{caps: hello.Caps, reply: reply}
			return
		}
	}))
	t.Cleanup(server.Close)
	client, err := NewHubClient(HubClientConfig{
		URL: t14WSURL(server.URL, ""), MachineID: "machine-a", Token: "node-token", AllowInsecureForTests: true,
		JobsInboxRoot:       t.TempDir(),
		sessionCollector:    func(context.Context) ([]HerdrAgentState, error) { return nil, nil },
		hostLoadCollector:   func(context.Context) (HubHostLoad, error) { return HubHostLoad{}, nil },
		hostMemoryCollector: func(context.Context) (*HubHostMemory, error) { return nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	client.artifacts = fixture.client.artifacts
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, client.endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = client.serve(ctx, conn)
	}()
	defer func() {
		cancel()
		<-done
	}()
	select {
	case got := <-result:
		if got.err != nil {
			t.Fatal(got.err)
		}
		var report artifactReport
		if !slices.Contains(got.caps, nodeReleaseCapability) ||
			got.reply.RequestID != "legacy-git" || got.reply.Op != nodeCommandArtifactInstall || got.reply.Error != "" ||
			json.Unmarshal(got.reply.Result, &report) != nil || report.InstalledHead != next || report.State != "installed" {
			t.Fatalf("legacy wire exchange caps=%v reply=%+v report=%+v", got.caps, got.reply, report)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestReleaseEventWritesDoNotHoldHubMutex(t *testing.T) {
	hub, server := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	conn := t14Node(t, hub, server, false)
	p := testReleaseActivationPermit("machine-a", "attempt-a")
	if err := wsjson.Write(t.Context(), conn, map[string]any{
		"type": "hello", "machine_id": p.Order.Machine, "version": p.Incumbent,
		"capabilities": []string{nodeReleaseCapability},
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, "release capability registered", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.nodes[p.Order.Machine].capabilities[nodeReleaseCapability]
	})
	store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.reserve(p); err != nil {
		t.Fatal(err)
	}
	locked := make(chan bool, 2)
	store.beforeEventWrite = func() {
		available := hub.mu.TryLock()
		if available {
			hub.mu.Unlock()
		}
		locked <- available
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.observeReleaseOrder(store, p, false, nil)
	}()
	command := nodeCommandRead(t, conn)
	result := releaseWireResult(p, "terminal", "node.release.deferred", "", 2, true)
	result.Events = []releasePermitReceipt{
		releaseWireResult(p, "prepared", "node.release.reviewer_wait_elapsed", "", 1, false).Receipt,
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": result})
	eventually(t, 3*time.Second, "release observation completed", func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
	if len(locked) != 2 || !<-locked || !<-locked {
		t.Fatal("history or settlement event write held the hub mutex")
	}
}
