package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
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

func TestReleaseFreshEnrollmentInitializesCommandAndSpawnLocks(t *testing.T) {
	for _, action := range []string{"spawn", "prepare"} {
		t.Run(action, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "store")
			if err := os.Mkdir(root, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("incumbent", filepath.Join(root, releaseHostSelector)); err != nil {
				t.Fatal(err)
			}
			grant := testReleaseActivationPermit("machine-a", "attempt-a")
			client := &HubClient{machineID: grant.Order.Machine}
			cfg := testReleaseEnrollment(root)
			if action == "spawn" {
				cfg.Accept = false
			}
			path := filepath.Join(t.TempDir(), "profile.json")
			if err := writeArtifactRecord(path, cfg); err != nil {
				t.Fatal(err)
			}
			t.Setenv(nodeReleaseConfigEnv, path)
			if action == "spawn" {
				release, _ := client.nodeAdmission().tryAdmit("", 1)
				if release == nil {
					t.Fatal("fresh disabled enrollment blocked spawn")
				}
				release()
			} else {
				got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandPrepare, Permit: grant})
				// This deliberately mismatched order must reach the eligibility
				// check, which can safely seal a refusal on a fresh store.
				if reply := got.(releaseCommandResult); !reply.Receipt.Sealed || reply.Receipt.Event != "node.release.refused" {
					t.Fatalf("fresh prepare never reached the eligibility check: %+v", reply)
				}
			}
		})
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
	store, intent := prepareReleaseSupervisorFixture(t)
	intent.Phase = releaseStaged
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, store.root))
	hold, err := lockReleaseSpawnFence(store.releaseDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer hold()
	client := &HubClient{machineID: intent.Grant.Order.Machine}
	got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandGrant, Permit: intent.Grant})
	if result := got.(releaseCommandResult); !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
		t.Fatalf("disabled staged grant did not seal without waiting on spawn: %+v", result)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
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
		releaseWireResult(p, "trial", "node.release.trial_started", "", 1, false).Receipt,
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

func TestReleaseRosterChangeDuringHistoryKeepsPermitOccupied(t *testing.T) {
	hub, err := NewHubServer(HubServerConfig{Tokens: map[string]string{
		"operator": t14OperatorToken, "machine-a": "node-token", "machine-b": "node-token",
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	server := httptest.NewServer(hub.Handler())
	t.Cleanup(server.Close)

	p := testReleaseActivationPermit("machine-a", "attempt-a")
	p.GrantedAt = time.Now().Add(-time.Second)
	p.Machines, p.Sessions = "machine-a,machine-b", p.Session+",original-secondary"
	primary := t14Node(t, hub, server, false)
	secondary := t14NamedNode(t, hub, server, "machine-b", false, false)
	register := func(conn *websocket.Conn, machine, version string) {
		t.Helper()
		if err := wsjson.Write(t.Context(), conn, map[string]any{
			"type": "hello", "machine_id": machine, "version": version,
			"capabilities": []string{nodeReleaseCapability},
		}); err != nil {
			t.Fatal(err)
		}
		eventually(t, time.Second, "node hello recorded at "+version, func() bool {
			hub.mu.Lock()
			defer hub.mu.Unlock()
			node := hub.nodes[machine]
			return node != nil && node.state == "connected" && node.remoteMeta["version"] == version
		})
	}
	register(primary, p.Order.Machine, p.Order.Release)
	register(secondary, "machine-b", p.Order.Release)

	store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.reserve(p); err != nil {
		t.Fatal(err)
	}
	staging := make(chan struct{})
	resume := make(chan struct{})
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	store.beforeEventWrite = func() {
		select {
		case <-staging:
		default:
			close(staging)
			<-resume
		}
	}
	result := releaseWireResult(p, "terminal", "node.release.installed", p.Order.Release, 2, true)
	result.Events = []releasePermitReceipt{releaseWireResult(p, "trial", "node.release.trial_started", "", 1, false).Receipt}
	observe := func() <-chan struct{} {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			hub.observeReleaseOrder(store, p, false, nil)
		}()
		command := nodeCommandRead(t, primary)
		nodeCommandReplyTo(t, primary, command, map[string]any{"result": result})
		return done
	}
	await := func(signal <-chan struct{}, label string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatal(label)
		}
	}

	done := observe()
	await(staging, "hub did not start staging the release history")
	register(secondary, "machine-b", p.Incumbent)
	close(resume)
	await(done, "release observation did not complete")
	other := testReleaseActivationPermit("machine-c", "attempt-b")
	if err := store.reserve(other); !errors.Is(err, errReleasePermitBusy) {
		t.Fatalf("changed roster freed the fleet permit: reserve returned %v", err)
	}
	var published []string
	store.drainReleaseEvents(func(event releasePermitReceipt) { published = append(published, event.Event) })
	if !slices.Equal(published, []string{"node.release.trial_started"}) {
		t.Fatalf("changed roster published an unauthorized outcome: %v", published)
	}

	register(secondary, "machine-b", p.Order.Release)
	await(observe(), "release observation did not complete with the restored roster")
	if err := store.reserve(other); err != nil {
		t.Fatalf("restored roster did not free the fleet permit: %v", err)
	}
}
