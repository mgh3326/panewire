package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

// releaseHubNode connects machine to the hub with the given capabilities and
// waits until the hub has registered its version.
func releaseHubNode(t *testing.T, hub *HubServer, server *httptest.Server, machine, version string, capabilities ...string) *websocket.Conn {
	t.Helper()
	conn := t14NamedNode(t, hub, server, machine, false, false)
	releaseHello(t, hub, conn, machine, version, capabilities...)
	return conn
}

// releaseHello announces machine's version on an open connection, as a node
// does after its service restarts, and waits for the hub to record it.
func releaseHello(t *testing.T, hub *HubServer, conn *websocket.Conn, machine, version string, capabilities ...string) {
	t.Helper()
	if err := wsjson.Write(t.Context(), conn, map[string]any{
		"type": "hello", "machine_id": machine, "version": version, "accepting": false, "capabilities": capabilities,
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, machine+" registered at "+version, func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		node := hub.nodes[machine]
		return node != nil && node.state == "connected" && node.remoteMeta["version"] == version
	})
}

func releaseTwoNodeHub(t *testing.T) (*HubServer, *httptest.Server) {
	t.Helper()
	hub, err := NewHubServer(HubServerConfig{Tokens: map[string]string{
		"operator": t14OperatorToken, "machine-a": "node-token", "machine-b": "node-token",
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	server := httptest.NewServer(hub.Handler())
	t.Cleanup(server.Close)
	return hub, server
}

// releaseNoFurtherCommand fails if the hub sends the node another command.
func releaseNoFurtherCommand(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	// A window that proves nothing more is sent: the read ends by timeout.
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	for {
		_, payload, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var envelope struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(payload, &envelope) == nil && envelope.Type == "node.command" {
			t.Fatalf("hub sent an unexpected command: %s", payload)
		}
	}
}

// Contract B item 8. The hub reserves and grants only a node that advertises
// the arm capability, so a build that can only stage and settle is never
// armed. Such a node's staged attempt is settled by STATUS instead.
func TestReleaseHubGrantsOnlyArmCapableNodes(t *testing.T) {
	t.Setenv(hubReleaseConfigEnv, "")
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	previous := fleet.BuildVersion
	fleet.BuildVersion = grant.Order.Release
	t.Cleanup(func() { fleet.BuildVersion = previous })
	commit := func() *committedNodeRelease {
		return &committedNodeRelease{Tag: grant.Order.Release, Generation: grant.Order.Generation,
			Digests: map[string]string{grant.Order.Platform: grant.Order.Digest}}
	}
	for _, tc := range []struct {
		name         string
		capabilities []string
		wantReserve  bool
		second       releaseCommandAction
	}{
		{"stage and settle build", []string{nodeReleaseCapability}, false, releaseCommandStatus},
		{"arm build", []string{nodeReleaseCapability, nodeReleaseArmCapability}, true, releaseCommandGrant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub, server := t14Hub(t)
			t.Cleanup(func() { _ = hub.Close() })
			conn := releaseHubNode(t, hub, server, "machine-a", grant.Incumbent, tc.capabilities...)
			store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
			if err != nil {
				t.Fatal(err)
			}
			target := hubReleaseTarget{Platform: grant.Order.Platform, Machines: []string{"machine-a"}}
			if _, ok := hub.reserveReleaseOrder(store, target, "machine-a", commit); ok != tc.wantReserve {
				t.Fatalf("reserved=%t, want %t", ok, tc.wantReserve)
			}
			if tc.wantReserve {
				if active, _ := store.active(); active == nil {
					t.Fatal("no permit recorded")
				}
			}
			// A permit reserved before the node's build changed is still
			// served: the node is asked, never granted, unless it can arm.
			hub.mu.Lock()
			session := releaseHubSession(hub, hub.nodes["machine-a"])
			hub.mu.Unlock()
			p := grant
			p.Session, p.Machines, p.Sessions, p.GrantedAt = session, "machine-a", session, time.Now()
			if !tc.wantReserve {
				if err := store.reserve(p); err != nil {
					t.Fatal(err)
				}
			} else {
				active, _ := store.active()
				p = *active
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				hub.observeReleaseOrder(store, p, true, commit)
			}()
			command := nodeCommandRead(t, conn)
			args, ok := parseReleaseCommandArgs(command["args"])
			if !ok || args.Action != releaseCommandPrepare {
				t.Fatalf("first command = %+v", args)
			}
			nodeCommandReplyTo(t, conn, command, map[string]any{"result": releaseWireResult(p, "prepared", "", "", 0, false)})
			command = nodeCommandRead(t, conn)
			args, ok = parseReleaseCommandArgs(command["args"])
			if !ok || args.Action != tc.second {
				t.Fatalf("after prepared the hub sent %+v, want %s", args, tc.second)
			}
			nodeCommandReplyTo(t, conn, command, map[string]any{"result": releaseWireResult(p, "terminal", "node.release.deferred", "", 1, true)})
			eventually(t, 3*time.Second, "pass completed", func() bool {
				select {
				case <-done:
					return true
				default:
					return false
				}
			})
			if active, err := store.active(); err != nil || active != nil {
				t.Fatalf("sealed deferral did not settle the permit: %+v %v", active, err)
			}
		})
	}
}

// Contract B item 7. installed and rolled_back free the fleet permit only
// when the node reports on a new session after the grant, at the receipt's
// version, and every roster node is still on a fresh session at that version.
func TestReleasePostSwitchReceiptsSettleOnlyWithAFreshFullRoster(t *testing.T) {
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	for _, event := range []string{"node.release.installed", "node.release.rolled_back"} {
		version := grant.Order.Release
		if event == "node.release.rolled_back" {
			version = grant.Incumbent
		}
		receipt := releaseWireResult(grant, "terminal", event, version, 2, true).Receipt
		fresh := func() releasePermitPeer {
			return releasePermitPeer{
				Machine: "machine-a", Session: "session-after", Version: version, Current: true,
				ConnectedAt: grant.GrantedAt.Add(time.Second), ObservedAt: grant.GrantedAt.Add(2 * time.Second),
				Roster: func() bool { return true },
			}
		}
		for name, edit := range map[string]func(*releasePermitPeer){
			"the grant's own session (old hello)": func(p *releasePermitPeer) { p.Session = grant.Session },
			"connected before the grant":          func(p *releasePermitPeer) { p.ConnectedAt = grant.GrantedAt.Add(-time.Second) },
			"another version":                     func(p *releasePermitPeer) { p.Version = "v0.0.1" },
			"no roster evidence":                  func(p *releasePermitPeer) { p.Roster = nil },
			"stale roster":                        func(p *releasePermitPeer) { p.Roster = func() bool { return false } },
			"other machine":                       func(p *releasePermitPeer) { p.Machine = "machine-b" },
			"not current":                         func(p *releasePermitPeer) { p.Current = false },
		} {
			t.Run(event+"/"+name, func(t *testing.T) {
				store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
				if err != nil {
					t.Fatal(err)
				}
				if err := store.reserve(grant); err != nil {
					t.Fatal(err)
				}
				peer := fresh()
				edit(&peer)
				if settled, err := store.settle(receipt, peer); settled || err != nil {
					t.Fatalf("settled=%t err=%v on %s", settled, err, name)
				}
				if active, err := store.active(); err != nil || active == nil {
					t.Fatalf("permit freed on %s: %+v %v", name, active, err)
				}
			})
		}
		t.Run(event+"/fresh", func(t *testing.T) {
			store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
			if err != nil {
				t.Fatal(err)
			}
			if err := store.reserve(grant); err != nil {
				t.Fatal(err)
			}
			if settled, err := store.settle(receipt, fresh()); !settled || err != nil {
				t.Fatalf("settled=%t err=%v", settled, err)
			}
		})
		// A receipt for the wrong version never binds, whatever the peer.
		wrong := receipt
		wrong.Version = "v0.0.1"
		if wrong.binds(grant) {
			t.Fatalf("%s receipt bound to the wrong version", event)
		}
	}
}

// The roster is asked again immediately before the record that frees the
// permit, so a node that reconnects while the history is written keeps it
// occupied - with the hub mutex never held across those writes.
func TestReleaseRosterChangeDuringHistoryKeepsPermitOccupied(t *testing.T) {
	hub, server := releaseTwoNodeHub(t)
	p := testReleaseActivationPermit("machine-a", "attempt-a")
	p.GrantedAt = time.Now().Add(-time.Second)
	p.Machines, p.Sessions = "machine-a,machine-b", p.Session+",original-secondary"
	primary := releaseHubNode(t, hub, server, p.Order.Machine, p.Order.Release, nodeReleaseCapability)
	secondary := releaseHubNode(t, hub, server, "machine-b", p.Order.Release, nodeReleaseCapability)

	store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.reserve(p); err != nil {
		t.Fatal(err)
	}
	staging, resume := make(chan struct{}), make(chan struct{})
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
	// machine-b reconnects at the old version while the history is written.
	releaseHello(t, hub, secondary, "machine-b", p.Incumbent, nodeReleaseCapability)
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
	releaseHello(t, hub, secondary, "machine-b", p.Order.Release, nodeReleaseCapability)
	await(observe(), "release observation did not complete with the restored roster")
	if err := store.reserve(other); err != nil {
		t.Fatalf("restored roster did not free the fleet permit: %v", err)
	}
}

// Neither the history writes nor the writes that settle hold the hub mutex.
func TestReleaseSettlementWritesDoNotHoldHubMutex(t *testing.T) {
	hub, server := releaseTwoNodeHub(t)
	p := testReleaseActivationPermit("machine-a", "attempt-a")
	p.GrantedAt = time.Now().Add(-time.Second)
	p.Machines, p.Sessions = "machine-a,machine-b", p.Session+",original-secondary"
	primary := releaseHubNode(t, hub, server, p.Order.Machine, p.Order.Release, nodeReleaseCapability)
	releaseHubNode(t, hub, server, "machine-b", p.Order.Release, nodeReleaseCapability)
	store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.reserve(p); err != nil {
		t.Fatal(err)
	}
	var free []bool
	probe := func() {
		available := hub.mu.TryLock()
		if available {
			hub.mu.Unlock()
		}
		free = append(free, available)
	}
	store.beforeEventWrite, store.beforeSettleWrite = probe, probe
	result := releaseWireResult(p, "terminal", "node.release.installed", p.Order.Release, 2, true)
	result.Events = []releasePermitReceipt{releaseWireResult(p, "trial", "node.release.trial_started", "", 1, false).Receipt}
	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.observeReleaseOrder(store, p, false, nil)
	}()
	nodeCommandReplyTo(t, primary, nodeCommandRead(t, primary), map[string]any{"result": result})
	eventually(t, 3*time.Second, "release observation completed", func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
	// history event, sealed event, disposition record, permit record.
	if len(free) != 4 || slices.Contains(free, false) {
		t.Fatalf("hub mutex was held across a disk write: %v", free)
	}
	if active, err := store.active(); err != nil || active != nil {
		t.Fatalf("fresh roster did not settle: %+v %v", active, err)
	}
}

// The hub echoes a node's health record back as a confirmation only while
// every roster node is on a fresh session at the version the record names.
func TestReleaseHubConfirmsHealthOnlyForAFreshRoster(t *testing.T) {
	for _, tc := range []struct {
		name         string
		secondary    string
		wantConfirm  bool
		healthSource func(ActivationPermit) string
	}{
		{"fresh roster", "release", true, func(p ActivationPermit) string { return p.Order.Release }},
		{"secondary still on the old build", "incumbent", false, func(p ActivationPermit) string { return p.Order.Release }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub, server := releaseTwoNodeHub(t)
			p := testReleaseActivationPermit("machine-a", "attempt-a")
			// A permit read back from disk carries no monotonic reading.
			p.GrantedAt = time.Now().Add(-time.Second).UTC().Round(0)
			p.Machines, p.Sessions = "machine-a,machine-b", p.Session+",original-secondary"
			primary := releaseHubNode(t, hub, server, p.Order.Machine, p.Order.Release, nodeReleaseCapability)
			secondaryVersion := p.Order.Release
			if tc.secondary == "incumbent" {
				secondaryVersion = p.Incumbent
			}
			releaseHubNode(t, hub, server, "machine-b", secondaryVersion, nodeReleaseCapability)
			store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "permit"))
			if err != nil {
				t.Fatal(err)
			}
			if err := store.reserve(p); err != nil {
				t.Fatal(err)
			}
			health := releaseServiceHealthRecord{Grant: p, Version: tc.healthSource(p), HealthID: releaseArtifactTestDigest([]byte("processes"))}
			result := releaseWireResult(p, "trial", "node.release.trial_started", "", 1, false)
			result.Health = &health
			done := make(chan struct{})
			go func() {
				defer close(done)
				hub.observeReleaseOrder(store, p, false, nil)
			}()
			nodeCommandReplyTo(t, primary, nodeCommandRead(t, primary), map[string]any{"result": result})
			if tc.wantConfirm {
				command := nodeCommandRead(t, primary)
				args, ok := parseReleaseCommandArgs(command["args"])
				if !ok || args.Action != releaseCommandConfirm || args.Version != health.Version || args.HealthID != health.HealthID {
					t.Fatalf("confirmation = %+v", args)
				}
				nodeCommandReplyTo(t, primary, command, map[string]any{"result": result})
			}
			eventually(t, 3*time.Second, "pass completed", func() bool {
				select {
				case <-done:
					return true
				default:
					return false
				}
			})
			if !tc.wantConfirm {
				releaseNoFurtherCommand(t, primary)
			}
		})
	}
}
