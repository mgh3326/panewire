package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/panewire/internal/fleet"
)

var hubReleaseProcessInstance = uuid.NewString()

func releaseOrderPassConfigured() bool { return os.Getenv(hubReleaseConfigEnv) != "" }

// The production hook has no release commit provider until Shiftgate
// publishes its release-bound final success signal.
func (h *HubServer) runConfiguredReleaseOrders() {
	settings, err := loadHubReleaseEnrollment()
	if err == nil && settings.PermitDir != "" {
		h.runReleaseOrders(settings, nil)
	}
}

func (h *HubServer) runReleaseOrders(settings hubReleaseEnrollment, committed func() *committedNodeRelease) {
	store, err := openReleaseActivationStore(settings.PermitDir)
	if err != nil {
		return
	}
	_, release, err := tryArtifactStoreLock(filepath.Join(store.dir, "order-pass.lock"))
	if err != nil {
		return
	}
	defer release()
	defer h.drainReleaseEvents(store)
	permit, err := store.active()
	if err != nil {
		return
	}
	if permit == nil && settings.Issue && committed != nil {
		for _, machine := range slices.Sorted(maps.Keys(settings.Nodes)) {
			if grant, ok := h.reserveReleaseOrder(store, settings.Nodes[machine], machine, committed); ok {
				permit = &grant
				break
			}
		}
	}
	if permit != nil {
		h.observeReleaseOrder(store, *permit, settings.Issue, committed)
	}
}

func (h *HubServer) reserveReleaseOrder(store releaseActivationStore, target hubReleaseTarget, machine string, committed func() *committedNodeRelease) (ActivationPermit, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	record := h.nodes[machine]
	roster := slices.Clone(target.Machines)
	slices.Sort(roster)
	if record == nil || len(roster) == 0 || len(roster) > 8 || !slices.Contains(roster, machine) || len(slices.Compact(slices.Clone(roster))) != len(roster) {
		return ActivationPermit{}, false
	}
	if !h.releaseRosterLocked(roster, record.remoteMeta["version"], time.Time{}) {
		return ActivationPermit{}, false
	}
	sessions := make([]string, 0, len(roster))
	for _, instance := range roster {
		sessions = append(sessions, releaseHubSession(h, h.nodes[instance]))
	}
	grant, err := admitReleaseGrant(true, fleet.BuildVersion, committed(), releaseGrantTarget{
		Machine: machine, Session: releaseHubSession(h, record), Platform: target.Platform,
		RunningTag: record.remoteMeta["version"], Capable: record.capabilities[nodeReleaseCapability],
		Current: record.agent != nil && record.state == "connected", Machines: strings.Join(roster, ","),
		Sessions: strings.Join(sessions, ","), Withdrawn: true,
	}, newHubNodeCommandID(), h.now().UTC(), store.reserve)
	return grant, err == nil
}

func releaseHubSession(h *HubServer, n *hubNodeRecord) string {
	return fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%s:%p:%p:%s", hubReleaseProcessInstance, h, n.agent, n.machineID)))
}

func (h *HubServer) observeReleaseOrder(store releaseActivationStore, p ActivationPermit, issue bool, committed func() *committedNodeRelease) {
	h.mu.Lock()
	node := h.nodes[p.Order.Machine]
	if node == nil || node.agent == nil || node.state != "connected" || !node.capabilities[nodeReleaseCapability] {
		h.mu.Unlock()
		return
	}
	session := releaseHubSession(h, node)
	roster := strings.Split(p.Machines, ",")
	grantCurrent := func() bool {
		if !issue || committed == nil {
			return false
		}
		if releaseOrderPassConfigured() {
			live, err := loadHubReleaseEnrollment()
			if err != nil || !live.Issue || filepath.Clean(live.PermitDir) != store.dir {
				return false
			}
		}
		release := committed()
		return release != nil && release.Tag == fleet.BuildVersion && release.Tag == p.Order.Release &&
			release.Generation == p.Order.Generation && release.Digests[p.Order.Platform] == p.Order.Digest &&
			session == p.Session && h.releaseRosterLocked(roster, p.Incumbent, time.Time{})
	}
	args := releaseCommandArgs{Action: releaseCommandStatus, Permit: p}
	if grantCurrent() {
		args.Action = releaseCommandPrepare
	}
	h.mu.Unlock()
	allowed := func() bool { return args.Action == releaseCommandStatus || grantCurrent() }
	result, ok := h.callReleaseCommand(node, args, allowed)
	if !ok {
		return
	}
	if args.Action == releaseCommandPrepare {
		switch {
		case result.State == "prepared":
			args.Action = releaseCommandGrant
		case result.State == "refused" && result.Receipt.Event == "node.release.refused" && !result.Receipt.Sealed:
			// Acceptance can be disabled after reservation. STATUS can
			// settle the existing permit without requesting preparation.
			args.Action = releaseCommandStatus
		}
		if args.Action != releaseCommandPrepare {
			result, ok = h.callReleaseCommand(node, args, allowed)
			if !ok {
				return
			}
		}
	}
	receipt := result.Receipt
	h.mu.Lock()
	current := h.nodes[p.Order.Machine]
	if current == nil || current != node || current.state != "connected" {
		h.mu.Unlock()
		return
	}
	peer := releasePermitPeer{
		Machine: current.machineID, Session: session, Version: current.remoteMeta["version"],
		ConnectedAt: current.connectedSince, ObservedAt: h.now().UTC(), Current: true,
	}
	h.mu.Unlock()
	for _, event := range result.Events {
		if err := store.queueReleaseEvent(event); err != nil {
			return
		}
	}
	if !receipt.Sealed && receipt.Event == "node.release.recovery_blocked" {
		_ = store.queueReleaseEvent(receipt)
	}
	_, _ = store.settle(receipt, peer)
}

func (h *HubServer) publishReleaseEvent(event releasePermitReceipt) {
	payload, err := json.Marshal(event)
	if err == nil {
		h.broadcast(hubEvent{MachineID: event.Order.Machine, Kind: event.Event, Payload: payload, Received: h.now().UTC()})
	}
	h.logger.Info(event.Event, "machine", event.Order.Machine, "release", event.Order.Release,
		"attempt", event.Order.Attempt, "event_id", event.EventID, "actual_version", event.Version, "reason", event.Reason)
}

func (h *HubServer) callReleaseCommand(node *hubNodeRecord, args releaseCommandArgs, allowed func() bool) (releaseCommandResult, bool) {
	ctx, cancel := context.WithTimeout(h.closeCtx, releasePreflightTimeout)
	defer cancel()
	raw, err := json.Marshal(args)
	if err != nil {
		return releaseCommandResult{}, false
	}
	machine := args.Permit.Order.Machine
	pending, requestID, _, sent := h.sendNodeCommandWhere(ctx, machine, nodeCommandReleaseOrder, raw, func() bool {
		current := h.nodes[machine]
		return current == node && current.state == "connected" && current.capabilities[nodeReleaseCapability] && allowed()
	})
	if !sent {
		return releaseCommandResult{}, false
	}
	defer h.forgetNodeCommand(requestID)
	select {
	case <-ctx.Done():
		return releaseCommandResult{}, false
	case reply := <-pending.done:
		result, valid := parseReleaseCommandResult(reply.Result)
		return result, valid && result.Receipt.Order == args.Permit.Order && result.Receipt.GrantSession == args.Permit.Session
	}
}

func (h *HubServer) releaseRosterLocked(roster []string, version string, since time.Time) bool {
	for _, machine := range roster {
		node := h.nodes[machine]
		if node == nil || node.agent == nil || node.state != "connected" ||
			!node.connectedSince.After(since) || node.remoteMeta["version"] != version ||
			h.acceptingEffectiveLocked(machine, node.accepting) {
			return false
		}
	}
	return len(roster) != 0
}
