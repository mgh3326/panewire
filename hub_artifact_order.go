package panewire

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type hubArtifactTarget struct {
	head string
	seen map[string]bool
}

type hubArtifactOrderKey struct {
	machine, artifact string
}

type hubArtifactOrder struct {
	head     string
	inFlight bool
}

type hubArtifactRolloutKey struct {
	name, head string
}

type hubArtifactRollout struct {
	text       string
	expires    time.Time
	recipients []string
	delivered  map[string]bool
}

func (h *HubServer) observeArtifactsLocked(record *hubNodeRecord, reports []artifactReport) {
	record.artifactReports = reports
	for _, r := range reports {
		if r.RemoteHead != "" {
			if h.artifactTargets == nil {
				h.artifactTargets = map[string]*hubArtifactTarget{}
			}
			target := h.artifactTargets[r.Artifact]
			if target == nil {
				target = &hubArtifactTarget{seen: map[string]bool{}}
				h.artifactTargets[r.Artifact] = target
			}
			if !target.seen[r.RemoteHead] {
				target.seen[r.RemoteHead] = true
				target.head = r.RemoteHead
			}
		}
		if h.inbox != nil && r.State == "installed" && h.now().UTC().Sub(r.At) < artifactRolloutRetention {
			if h.artifactRollouts == nil {
				h.artifactRollouts = map[hubArtifactRolloutKey]*hubArtifactRollout{}
			}
			key := hubArtifactRolloutKey{r.Artifact, r.InstalledHead}
			if h.artifactRollouts[key] == nil {
				h.artifactRollouts[key] = &hubArtifactRollout{text: r.Notice, expires: r.At.Add(artifactRolloutRetention), delivered: map[string]bool{}}
			}
		}
	}
}

func (h *HubServer) startArtifactPass() {
	h.mu.Lock()
	active := len(h.artifactTargets) > 0 || len(h.artifactRollouts) > 0
	h.mu.Unlock()
	if !active || h.closeCtx.Err() != nil || !h.artifactPassMu.TryLock() {
		return
	}
	go func() {
		defer h.artifactPassMu.Unlock()
		if h.closeCtx.Err() == nil {
			h.orderArtifacts()
			h.deliverArtifactRollouts()
		}
	}()
}

func (h *HubServer) orderArtifacts() {
	holds, err := fleet.ArtifactInstallHolds()
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.artifactOrders == nil {
		h.artifactOrders = map[hubArtifactOrderKey]hubArtifactOrder{}
	}
	for machine, node := range h.nodes {
		if node.agent == nil || node.state != "connected" || !node.capabilities[artifactInstallCapability] {
			continue
		}
		for _, r := range node.artifactReports {
			target := h.artifactTargets[r.Artifact]
			key := hubArtifactOrderKey{machine, r.Artifact}
			last := h.artifactOrders[key]
			if holds[r.Artifact] || target == nil || r.InstalledHead == "" || r.InstalledHead == target.head || r.AttemptedHead == target.head || last.head == target.head || last.inFlight {
				continue
			}
			h.artifactOrders[key] = hubArtifactOrder{head: target.head, inFlight: true}
			go h.sendArtifactOrder(key, target.head)
		}
	}
}

func (h *HubServer) sendArtifactOrder(key hubArtifactOrderKey, head string) {
	args, _ := json.Marshal(artifactInstallArgs{Artifact: key.artifact, Head: head})
	ctx, cancel := context.WithTimeout(h.closeCtx, 10*time.Second)
	pending, id, _, sent := h.sendNodeCommandWhere(ctx, key.machine, nodeCommandArtifactInstall, args, func() bool {
		record := h.nodes[key.machine]
		return record != nil && record.state == "connected" && record.capabilities[artifactInstallCapability] &&
			h.artifactTargets[key.artifact].head == head &&
			slices.ContainsFunc(record.artifactReports, func(r artifactReport) bool {
				return r.Artifact == key.artifact && r.InstalledHead != "" && r.InstalledHead != head && r.AttemptedHead != head
			})
	})
	cancel()
	retry := true
	if sent {
		timer := time.NewTimer(artifactOrderBudget)
		defer timer.Stop()
		select {
		case result := <-pending.done:
			var report artifactReport
			if result.Error == "" && json.Unmarshal(result.Result, &report) == nil {
				retry = report.State == "refused:busy" || report.State == "refused:dirty" || report.State == "refused:branch"
				h.recordArtifactOrderResult(key, pending.agent, report)
			}
		case <-timer.C:
		case <-h.closeCtx.Done():
		}
		h.forgetNodeCommand(id)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if retry {
		delete(h.artifactOrders, key)
		return
	}
	h.artifactOrders[key] = hubArtifactOrder{head: head}
}

// Preserve an acknowledged result until the next heartbeat confirms node state.
func (h *HubServer) recordArtifactOrderResult(key hubArtifactOrderKey, agent *hubAgent, report artifactReport) {
	if report.Artifact != key.artifact || report.State == "refused:busy" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if record := h.nodes[key.machine]; record != nil && record.agent == agent {
		reports := slices.Clone(record.artifactReports)
		for i, current := range reports {
			if current.Artifact == report.Artifact && !current.At.After(report.At) {
				reports[i] = report
				h.observeArtifactsLocked(record, reports)
				return
			}
		}
	}
}

const artifactRolloutRetention = 24 * time.Hour

func (h *HubServer) deliverArtifactRollouts() {
	if h.inbox == nil {
		return
	}
	lanes := map[string]bool{}
	policy := h.inbox.policy
	for _, lane := range policy.Relay.DesignLanes {
		if !strings.ContainsAny(lane, "*?[") && policy.designLane(lane) {
			lanes[lane] = true
		}
	}
	for lane := range h.inboxWakeRoutes() {
		if policy.designLane(lane) {
			lanes[lane] = true
		}
	}
	h.mu.Lock()
	now := h.now().UTC()
	for key, rollout := range h.artifactRollouts {
		if !now.Before(rollout.expires) {
			delete(h.artifactRollouts, key)
		}
	}
	pending := maps.Clone(h.artifactRollouts)
	h.mu.Unlock()
	for key, rollout := range pending {
		if rollout.delivered == nil {
			continue
		}
		if rollout.recipients == nil {
			rollout.recipients = slices.Sorted(maps.Keys(lanes))
		}
		for _, lane := range rollout.recipients {
			if rollout.delivered[lane] {
				continue
			}
			id := key.name + "-rollout-" + utf8PrefixWithin(key.head, 7) + "-" + lane
			event := hubJobEventPayload{EventID: id, JobID: laneEventTransportID(lane, id), OwnerLane: lane, NotifyType: "order", Text: rollout.text, Host: "hub", Epoch: 1}
			if h.artifactNotify != nil {
				rollout.delivered[lane] = h.artifactNotify(event)
			} else {
				rollout.delivered[lane] = h.relayLaneEventContext(h.closeCtx, event, nil).ID != 0
			}
		}
		if !slices.ContainsFunc(rollout.recipients, func(lane string) bool { return !rollout.delivered[lane] }) {
			rollout.text = ""
			rollout.delivered = nil
			rollout.recipients = nil
		}
	}
}

const artifactOrderBudget = 130 * time.Minute

func artifactInstalledHeads(reports []artifactReport) map[string]string {
	if len(reports) == 0 {
		return nil
	}
	out := make(map[string]string, len(reports))
	for _, r := range reports {
		if r.InstalledHead != "" {
			out[r.Artifact] = r.InstalledHead
		}
	}
	return out
}
