package panewire

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type hubArtifactTarget struct {
	head string
	seen map[string]uint64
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
	text      string
	installed time.Time
	previous  string
	delivered map[string]bool
}

type hubArtifactLaneKey struct {
	name, lane string
}

type hubArtifactDelivery struct {
	head, previous string
	installed      time.Time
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
				target = &hubArtifactTarget{seen: map[string]uint64{}}
				h.artifactTargets[r.Artifact] = target
			}
			if target.seen[r.RemoteHead] == 0 {
				target.seen[r.RemoteHead] = uint64(len(target.seen)) + 1
				target.head = r.RemoteHead
			}
		}
		if h.inbox != nil && (r.State == "installed" || r.State == "recovered") {
			key := hubArtifactRolloutKey{r.Artifact, r.InstalledHead}
			if h.artifactRolloutSeen == nil {
				h.artifactRolloutSeen = make(map[hubArtifactRolloutKey]bool)
			}
			if h.artifactRolloutSeen[key] {
				continue
			}
			h.artifactRolloutSeen[key] = true
			if h.now().UTC().Before(r.At.Add(artifactRolloutRetention)) {
				if h.artifactRollouts == nil {
					h.artifactRollouts = make(map[hubArtifactRolloutKey]*hubArtifactRollout)
				}
				h.artifactRollouts[key] = &hubArtifactRollout{text: r.Notice, installed: r.At, previous: r.Previous, delivered: map[string]bool{}}
			}
		}
	}
}

func (h *HubServer) startArtifactPass(order bool) {
	h.mu.Lock()
	active := order && len(h.artifactTargets) > 0 || len(h.artifactRollouts) > 0
	h.mu.Unlock()
	if !active || h.closeCtx.Err() != nil || !h.artifactPassMu.TryLock() {
		return
	}
	go func() {
		defer h.artifactPassMu.Unlock()
		if h.closeCtx.Err() == nil {
			if order {
				h.orderArtifacts()
			}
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
	h.mu.Lock()
	pending := maps.Clone(h.artifactRollouts)
	h.mu.Unlock()
	keys := slices.Collect(maps.Keys(pending))
	slices.SortFunc(keys, func(a, b hubArtifactRolloutKey) int {
		if order := pending[a].installed.Compare(pending[b].installed); order != 0 {
			return order
		}
		if order := cmp.Compare(a.name, b.name); order != 0 {
			return order
		}
		return cmp.Compare(a.head, b.head)
	})
	for _, key := range keys {
		rollout := pending[key]
		if h.deliverArtifactRollout(key, rollout) {
			h.mu.Lock()
			delete(h.artifactRollouts, key)
			h.mu.Unlock()
		}
	}
}

// The artifact pass owns recipient state. Refresh routes after each batch so
// a registration during a delivery is included before settling the rollout.
func (h *HubServer) deliverArtifactRollout(key hubArtifactRolloutKey, rollout *hubArtifactRollout) bool {
	attempted := make(map[string]bool)
	delivery := hubArtifactDelivery{head: key.head, previous: rollout.previous, installed: rollout.installed}
	expires := rollout.installed.Add(artifactRolloutRetention)
	for {
		for lane := range h.inboxWakeRoutes() {
			if _, known := rollout.delivered[lane]; !known && h.inbox.policy.designLane(lane) {
				rollout.delivered[lane] = false
			}
		}
		if !h.now().UTC().Before(expires) {
			return true
		}
		sent := false
		for _, lane := range slices.Sorted(maps.Keys(rollout.delivered)) {
			if rollout.delivered[lane] || attempted[lane] {
				continue
			}
			if !h.now().UTC().Before(expires) {
				return true
			}
			attempted[lane] = true
			laneKey := hubArtifactLaneKey{key.name, lane}
			if h.supersededArtifactDelivery(laneKey, delivery) {
				rollout.delivered[lane] = true
				continue
			}
			sent = true
			id := key.name + "-rollout-" + utf8PrefixWithin(key.head, 7) + "-" + lane
			event := hubJobEventPayload{EventID: id, JobID: laneEventTransportID(lane, id), OwnerLane: lane, NotifyType: "order", Text: rollout.text, Host: "hub", Epoch: 1}
			if h.artifactNotify != nil {
				rollout.delivered[lane] = h.artifactNotify(event)
			} else {
				rollout.delivered[lane] = h.relayLaneEventContext(h.closeCtx, event, nil).ID != 0
			}
			if rollout.delivered[lane] {
				if h.artifactLatestDelivery == nil {
					h.artifactLatestDelivery = make(map[hubArtifactLaneKey]hubArtifactDelivery)
				}
				h.artifactLatestDelivery[laneKey] = delivery
			}
		}
		if !sent {
			for _, delivered := range rollout.delivered {
				if !delivered {
					return false
				}
			}
			return len(rollout.delivered) != 0
		}
	}
}

func (h *HubServer) supersededArtifactDelivery(key hubArtifactLaneKey, next hubArtifactDelivery) bool {
	latest, ok := h.artifactLatestDelivery[key]
	if !ok {
		return false
	}
	if latest.head == next.head || latest.previous == next.head {
		return true
	}
	if next.previous == latest.head {
		return false
	}
	// Install times can arrive out of order across nodes. Prefer the hub's
	// observed order of targets when it knows both heads.
	h.mu.Lock()
	var nextRank, latestRank uint64
	if target := h.artifactTargets[key.name]; target != nil {
		nextRank, latestRank = target.seen[next.head], target.seen[latest.head]
	}
	h.mu.Unlock()
	if nextRank != 0 && latestRank != 0 {
		return nextRank < latestRank
	}
	return next.installed.Before(latest.installed)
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
