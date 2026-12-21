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
	installed  time.Time
	observed   time.Time // hub clock at first observation; expiry is observed + retention
	delivered  map[string]bool
	registered map[string]bool
}

type hubArtifactLaneKey struct {
	name, lane string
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
		if h.inbox != nil && (r.State == "installed" || r.State == "recovered") {
			key := hubArtifactRolloutKey{r.Artifact, r.InstalledHead}
			if h.artifactParents == nil {
				h.artifactParents = make(map[hubArtifactRolloutKey]map[string]bool)
			}
			if h.artifactParents[key] == nil {
				h.artifactParents[key] = make(map[string]bool)
			}
			for _, ancestor := range r.Ancestors {
				h.artifactParents[key][ancestor] = true
			}
			if r.Previous != "" && r.Previous != key.head {
				h.artifactParents[key][r.Previous] = true
			}
			if h.artifactRolloutSeen == nil {
				h.artifactRolloutSeen = make(map[hubArtifactRolloutKey]time.Time)
			}
			if _, seen := h.artifactRolloutSeen[key]; seen {
				continue
			}
			now := h.now().UTC()
			h.artifactRolloutSeen[key] = now
			if now.Before(r.At.Add(artifactRolloutRetention)) {
				if h.artifactRollouts == nil {
					h.artifactRollouts = make(map[hubArtifactRolloutKey]*hubArtifactRollout)
				}
				h.artifactRollouts[key] = &hubArtifactRollout{text: r.Notice, installed: r.At, observed: now, delivered: map[string]bool{}}
			}
		}
	}
}

func (h *HubServer) startArtifactPass(order bool) {
	if order && releaseOrderPassConfigured() && h.closeCtx.Err() == nil {
		go h.runConfiguredReleaseOrders()
	}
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
				switch report.State {
				case "refused:busy", "refused:dirty", "refused:branch", artifactUnsupportedConfig:
					retry = true
				default:
					retry = false
				}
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
	now := h.now().UTC()
	// An old head re-reported after its records are pruned is judged by the
	// hub-clock admission test in observeArtifactsLocked: when r.At is already
	// past retention on the hub clock it is not re-admitted.
	for key, observed := range h.artifactRolloutSeen {
		if now.Sub(observed) <= 2*artifactRolloutRetention {
			continue
		}
		if _, pending := h.artifactRollouts[key]; pending {
			continue
		}
		delete(h.artifactRolloutSeen, key)
		delete(h.artifactParents, key)
	}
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
			settle := func() error {
				h.mu.Lock()
				defer h.mu.Unlock()
				for lane := range rollout.registered {
					if !rollout.delivered[lane] {
						return nil
					}
				}
				delete(h.artifactRollouts, key)
				return nil
			}
			if h.reportRelayPath == "" {
				_ = settle()
			} else {
				// PUT enrolls the lane under this same lock after publishing
				// the route. Settlement cannot pass a published registration.
				// A contended lock leaves the rollout pending for the next pass.
				_, _ = tryWithLanesFileLock(h.reportRelayPath, settle)
			}
		}
	}
}

// The artifact pass owns recipient state. Refresh routes after each batch so
// a registration during a delivery is included before settling the rollout.
func (h *HubServer) deliverArtifactRollout(key hubArtifactRolloutKey, rollout *hubArtifactRollout) bool {
	attempted := make(map[string]bool)
	expires := rollout.observed.Add(artifactRolloutRetention)
	for {
		if h.now().UTC().Before(expires) {
			for lane := range h.inboxWakeRoutes() {
				if _, known := rollout.delivered[lane]; !known && h.inbox.policy.designLane(lane) {
					rollout.delivered[lane] = false
				}
			}
		}
		h.mu.Lock()
		registered := maps.Clone(rollout.registered)
		h.mu.Unlock()
		for lane := range registered {
			if _, known := rollout.delivered[lane]; !known {
				rollout.delivered[lane] = false
			}
		}
		sent := false
		for _, lane := range slices.Sorted(maps.Keys(rollout.delivered)) {
			if rollout.delivered[lane] || attempted[lane] {
				continue
			}
			if !h.now().UTC().Before(expires) && !registered[lane] {
				continue
			}
			attempted[lane] = true
			laneKey := hubArtifactLaneKey{key.name, lane}
			switch h.artifactDeliveryOrder(laneKey, key.head) {
			case -1:
				rollout.delivered[lane] = true
				continue
			case 0:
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
					h.artifactLatestDelivery = make(map[hubArtifactLaneKey]string)
				}
				h.artifactLatestDelivery[laneKey] = key.head
			}
		}
		if !sent {
			if !h.now().UTC().Before(expires) {
				return true
			}
			for _, delivered := range rollout.delivered {
				if !delivered {
					return false
				}
			}
			return len(rollout.delivered) != 0
		}
	}
}

// Record registrations at the write boundary so the next delivery pass can
// honor one that arrived just before the rollout's deadline.
func (h *HubServer) enrollArtifactLane(lane string, at time.Time) {
	if h.inbox == nil || h.inbox.policy == nil || !h.inbox.policy.designLane(lane) {
		return
	}
	h.mu.Lock()
	for _, rollout := range h.artifactRollouts {
		if at.Before(rollout.observed.Add(artifactRolloutRetention)) {
			if rollout.registered == nil {
				rollout.registered = make(map[string]bool)
			}
			rollout.registered[lane] = true
		}
	}
	h.mu.Unlock()
}

// Return -1 for a head already covered, 1 when it can be sent, and 0
// while there is insufficient evidence to order it against the last notice.
func (h *HubServer) artifactDeliveryOrder(key hubArtifactLaneKey, head string) int {
	latest := h.artifactLatestDelivery[key]
	if latest == "" {
		return 1
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	follows := func(descendant, ancestor string) bool {
		pending := []string{descendant}
		seen := make(map[string]bool)
		for len(pending) != 0 {
			head := pending[len(pending)-1]
			pending = pending[:len(pending)-1]
			if head == ancestor {
				return true
			}
			if seen[head] {
				continue
			}
			seen[head] = true
			for parent := range h.artifactParents[hubArtifactRolloutKey{key.name, head}] {
				pending = append(pending, parent)
			}
		}
		return false
	}
	if follows(latest, head) {
		return -1
	}
	if follows(head, latest) {
		return 1
	}
	return 0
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
