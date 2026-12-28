package panewire

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

const (
	holdAccountA = "claude:000000000000000a"
	holdOtherKey = "codex:000000000000000a"
)

// writeSpawnAccount rewrites the rig's job.spawned in the ledger's own shape,
// with account on the receipt.
func writeSpawnAccount(t *testing.T, rig *roleStopRig, account string) {
	t.Helper()
	receipt := map[string]any{"pane_id": "workspace:pane-1", "role": "implementer", "task_id": "42"}
	if account != "" {
		receipt["account_key"] = account
	}
	event := map[string]any{"kind": "job.spawned", "type": "job.spawned", "created_at": rig.now.Add(-time.Hour).Format(time.RFC3339),
		"pane_id": "workspace:pane-1", "role": "implementer", "task_id": "42", "payload": receipt}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rig.manager.inboxRoot, "jobs", "job-active", "events", "00002-job.spawned.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
}

// realClockClient is quotaClient on the wall clock, which the stop screens and
// the hub handler read.
func realClockClient(t *testing.T) *HubClient {
	client := quotaClient(t)
	client.now = time.Now
	return client
}

// takeHolds feeds every hold client queued to a hub at now, through the hub's
// own decoder, and returns what the hub then cools.
func takeHolds(t *testing.T, hub *HubServer, client *HubClient, now time.Time) map[string]time.Time {
	t.Helper()
	for len(client.events) > 0 {
		publish, ok := decodeFleetStatePublish((<-client.events).Payload)
		if !ok || publish.Kind != fleetStateKindHold {
			t.Fatalf("not a hold the hub decodes: %+v (valid=%v)", publish, ok)
		}
		if !hub.publishFleetStateFromNode("node-a", publish, now) {
			t.Fatalf("the hub refused the hold %+v", publish)
		}
	}
	return hub.fleetSnapshot(now).Cooling
}

func coolingOnlyHub() *HubServer {
	return &HubServer{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// A stop the node sees on a job whose record names an account holds that
// account alone at the hub (hk 11292).
func TestQuotaStopHoldsOnlyTheStoppedAccountFromTheNode_T11292(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	writeSpawnAccount(t, rig, holdOtherKey)
	screen := "You've hit your usage limit. Please try again at " + rig.now.Add(40*time.Minute).Local().Format("3:04 PM") + ".\n"
	rig.q.read = func(context.Context, string) (string, error) { return screen, nil }
	client := realClockClient(t)
	rig.q.hold = func(key string, until time.Time) { client.PublishPoolHold(key, until) }
	rig.run()
	cooling := takeHolds(t, coolingOnlyHub(), client, client.nowUTC())
	if len(cooling) != 1 || cooling[holdOtherKey].IsZero() {
		t.Fatalf("cooling = %v, want %s alone", cooling, holdOtherKey)
	}
}

// The node's key: the job's account only when it is a well-formed key of the
// stop's pool, else the band; Devin's bands whatever the record says.
func TestQuotaStopHoldKeyFollowsTheJobRecord_T11292(t *testing.T) {
	for _, tc := range []struct{ name, pool, account, want string }{
		{"account of the pool", "claude", holdAccountA, holdAccountA},
		{"no account", "claude", "", "claude"},
		{"account of another pool", "claude", holdOtherKey, "claude"},
		{"short fingerprint", "claude", "claude:abc", "claude"},
		{"uppercase fingerprint", "claude", "claude:000000000000000A", "claude"},
		{"pool prefix only", "claude", "claude-b:000000000000000a", "claude"},
		{"devin paid", "devin", "devin:000000000000000a", "devin-paid"},
		{"devin free", "devin-free", "devin:000000000000000a", "devin-free"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
			writeSpawnAccount(t, rig, tc.account)
			client := quotaClient(t)
			rig.q.recordRung = nil
			rig.q.hold = func(key string, until time.Time) { client.PublishPoolHold(key, until) }
			now := client.nowUTC()
			rig.q.keepRungOut(context.Background(), "job-active", quotastop.Stop{Pool: tc.pool, Reset: now.Add(40 * time.Minute)}, now)
			cooling := takeHolds(t, coolingOnlyHub(), client, now)
			if len(cooling) != 1 || cooling[tc.want].IsZero() {
				t.Fatalf("cooling = %v, want %s alone", cooling, tc.want)
			}
		})
	}
}

// A hold on an account passes the hub's decoder, is sent again while it stands,
// keeps the longer deadline and expires, as a band hold does.
func TestAccountHoldIsResentAndExpiresLikeABandHold_T11292(t *testing.T) {
	client := quotaClient(t)
	hub := coolingOnlyHub()
	now := client.nowUTC().Truncate(time.Millisecond)
	long, short := now.Add(40*time.Minute), now.Add(10*time.Minute)
	for _, until := range []time.Time{long, short} {
		if !client.PublishPoolHold(holdAccountA, until) {
			t.Fatal("the hold does not stand")
		}
	}
	if got := takeHolds(t, hub, client, now); !maps.EqualFunc(got, map[string]time.Time{holdAccountA: long}, time.Time.Equal) {
		t.Fatalf("cooling = %v, want %s until %v", got, holdAccountA, long)
	}
	client.sendPoolHolds(now.Add(holdResendEvery + time.Second))
	if len(client.events) != 1 {
		t.Fatalf("the standing hold was not sent again (%d queued)", len(client.events))
	}
	if got := takeHolds(t, hub, client, now); !got[holdAccountA].Equal(long) {
		t.Fatalf("cooling after the resend = %v, want %v", got, long)
	}
	client.sendPoolHolds(long)
	if len(client.events) != 0 || len(client.poolHolds) != 0 {
		t.Fatalf("an expired hold was kept: %d queued, %d held", len(client.events), len(client.poolHolds))
	}
	if got := hub.fleetSnapshot(long).Cooling; len(got) != 0 {
		t.Fatalf("cooling at the reset = %v", got)
	}
}

type placedStop struct {
	machine, account string
}

// lostCoolingHub is a hub that placed job-a as placed says (nil: the hub did not
// place it), and a node's job.lost wire event for its quota stop of pool.
func lostCoolingHub(t *testing.T, placed *placedStop, pool string, reset time.Time) (*HubServer, func()) {
	t.Helper()
	h := asyncSpawnHub(t)
	agent := &hubAgent{relays: make(chan hubRelayInjectEvent, 8), persisted: make(chan hubRelayPersistedEvent, 16)}
	h.nodes["machine-a"] = &hubNodeRecord{agent: agent}
	if placed != nil {
		now := time.Now()
		op := liveOp(t, h, 1, "job-a", "auto", now)
		node := hubSpawnRequest{RequestID: "d676220b-e763-4af1-aefd-000000011292", Machine: placed.machine, Args: []string{"-m", "sonnet"}}
		if _, err := h.inbox.store.bindSpawnPlaced(t.Context(), op.Request.RequestID, op.Attempt, node, placed.account, now); err != nil {
			t.Fatal(err)
		}
	}
	inbox := t.TempDir()
	dir := filepath.Join(inbox, "jobs", "job-a", "events")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	event := fmt.Sprintf(`{"kind":"job.lost","created_at":%q,"payload":{"reason":"quota_stop","pool":%q,"reset_at":%q}}`,
		time.Now().UTC().Format(time.RFC3339), pool, reset.Format(time.RFC3339))
	if err := os.WriteFile(filepath.Join(dir, "00001-job.lost.json"), []byte(event), 0600); err != nil {
		t.Fatal(err)
	}
	relayed := scanHubRelayEvents(inbox)
	if len(relayed) != 1 {
		t.Fatalf("relay events: %+v", relayed)
	}
	wire, ok := (&HubClient{}).relayEventForSend(relayed[0])
	if !ok {
		t.Fatal("the stop was not queued")
	}
	raw, err := json.Marshal(hubClientWireEvent(wire))
	if err != nil {
		t.Fatal(err)
	}
	return h, func() {
		unknown := h.UnknownMessageCount()
		h.handleAgentMessage("machine-a", "remote-a", agent, raw)
		if h.UnknownMessageCount() != unknown {
			t.Fatalf("the hub refused the job.lost: %s", raw)
		}
	}
}

func wantCooling(t *testing.T, h *HubServer, key string, until time.Time) {
	t.Helper()
	// The account is read off the node's reader, so the hold follows the message.
	h.spawnWorkers.Wait()
	want := map[string]time.Time{key: until}
	if got := h.fleetSnapshot(h.now()).Cooling; !maps.EqualFunc(got, want, time.Time.Equal) {
		t.Fatalf("cooling = %v, want %v", got, want)
	}
}

// job.lost names its job, so the hub holds the account its own record of that
// job's placement names, and the band when it has no usable one (hk 11292).
func TestJobLostQuotaStopCoolingUsesThePlacementRecord_T11292(t *testing.T) {
	for _, tc := range []struct {
		name, pool string
		placed     *placedStop
		want       string
	}{
		{"placed account", "claude", &placedStop{"machine-a", holdAccountA}, holdAccountA},
		{"not placed by the hub", "claude", nil, "claude"},
		{"placed on another host", "claude", &placedStop{"machine-b", holdAccountA}, "claude"},
		{"no account recorded", "claude", &placedStop{"machine-a", ""}, "claude"},
		{"account of another pool", "claude", &placedStop{"machine-a", holdOtherKey}, "claude"},
		{"malformed account", "claude", &placedStop{"machine-a", "claude:nope"}, "claude"},
		{"devin paid", "devin", &placedStop{"machine-a", "devin:000000000000000a"}, "devin-paid"},
		{"devin free", "devin-free", &placedStop{"machine-a", "devin:000000000000000a"}, "devin-free"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset := time.Now().UTC().Truncate(time.Second).Add(40 * time.Minute)
			h, deliver := lostCoolingHub(t, tc.placed, tc.pool, reset)
			deliver()
			wantCooling(t, h, tc.want, reset)
		})
	}
}

// One stop reaches the hub as the node's hold and as job.lost. In either order
// only the stopped account is held.
func TestQuotaStopHoldAndJobLostCoolOneAccountInEitherOrder_T11292(t *testing.T) {
	for _, order := range []string{"hold first", "job.lost first"} {
		t.Run(order, func(t *testing.T) {
			reset := time.Now().UTC().Truncate(time.Second).Add(40 * time.Minute)
			h, deliver := lostCoolingHub(t, &placedStop{"machine-a", holdAccountA}, "claude", reset)
			hold := func() {
				client := realClockClient(t)
				client.PublishPoolHold(quotaHoldKey("claude", holdAccountA), reset)
				takeHolds(t, h, client, client.nowUTC())
			}
			if order == "hold first" {
				hold()
				deliver()
			} else {
				deliver()
				hold()
			}
			wantCooling(t, h, holdAccountA, reset)
		})
	}
}
