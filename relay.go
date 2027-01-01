package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	lanePersistedMaxEntries        = 4096
	relayReplayExhaustedMaxEntries = 4096
	relayReplayRetiredMaxEntries   = 4096
	relayReplayUnroutedMaxEntries  = 4096
)

// legacyChatRelayEventPattern matches the relay rows the removed operator chat
// wrote (`chat-<id>`, with an optional retry suffix). The hub writes none now.
// A row left undelivered from before the removal is retired at replay, never
// injected into a lane.
var legacyChatRelayEventPattern = regexp.MustCompile(`^chat-[0-9]+(-[0-9a-f]{8})?$`)

// retireLegacyChatReplay settles a relay row the removed operator chat wrote.
// It is retired with the chat-terminal stamp before any inbox migration or lane
// injection can take it. It reports whether the row was settled here, so every
// replay path stops at once.
func (h *HubServer) retireLegacyChatReplay(record handoffkeepRelayEvent) bool {
	if !legacyChatRelayEventPattern.MatchString(record.EventID) {
		return false
	}
	if record.DeliveredAt != "" || strings.HasPrefix(record.DeliveredTo, relayReplayRetiredMarker) || h.handoffkeep == nil {
		return true
	}
	if err := h.handoffkeep.markDelivered(context.Background(), record.ID, "hub", "chat-terminal"); err != nil {
		h.logger.Warn("legacy chat relay row was not retired", "event_id", record.ID)
	}
	return true
}

// reportRelayRoutes is intentionally a tiny operator-owned configuration:
// routes contain identifiers only, never host addresses, tokens, or panes
// from a particular installation.
type reportRelayRoutes struct {
	Routes map[string]reportRelayRoute `json:"routes"`
	Lanes  map[string]reportRelayRoute `json:"lanes"`
	// Control stays raw here so a control block the hub cannot make sense of
	// never costs it the lane routes beside it. Both readers decode it
	// separately, and only the write path treats a failure as fatal.
	Control json.RawMessage `json:"control,omitempty"`
}

// reportRelayStandby is the optional alternate pane kept with a lane route
// for an external failover controller to swap into the primary destination.
type reportRelayStandby struct {
	Machine string `json:"machine"`
	Pane    string `json:"pane"`
}

type reportRelayRoute struct {
	Machine string `json:"machine"`
	Pane    string `json:"pane"`
	Job     string `json:"job,omitempty"`
	// TakenOverFrom names the predecessor job a takeover moved this row
	// from. It is the retry evidence: a repeated takeover converges only on
	// a row stamped with its own predecessor and bound to its successor.
	TakenOverFrom string              `json:"taken_over_from,omitempty"`
	Parent        string              `json:"parent,omitempty"`
	Sink          bool                `json:"sink,omitempty"`
	Deliver       string              `json:"deliver,omitempty"`
	Protected     bool                `json:"protected,omitempty"`
	Standby       *reportRelayStandby `json:"standby,omitempty"`
	jobRecord     bool
	jobEnded      bool
}

var errReportRelayRoutesInvalid = errors.New("report relay routes invalid")

// loadReportRelayRoutes preserves the established best-effort relay behavior:
// absent, unreadable, oversized, and invalid files all produce no routes.
func loadReportRelayRoutes(path string) map[string]reportRelayRoute {
	routes, _ := loadReportRelayRoutesResult(path)
	return routes
}

// loadReportRelayRouteSnapshot returns parsed routes and their raw JSON
// bindings from one read. Parsed sinks clear machine and pane; the raw map
// keeps the configured binding for the stall-notice route check.
func loadReportRelayRouteSnapshot(path string) (map[string]reportRelayRoute, map[string]reportRelayRoute) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil || len(b) > lanesFileMaxBytes {
		return nil, nil
	}
	routes, err := parseReportRelayRoutes(b)
	if err != nil {
		return nil, nil
	}
	var raw reportRelayRoutes
	if json.Unmarshal(b, &raw) != nil {
		return routes, nil
	}
	configured := raw.Routes
	if raw.Lanes != nil {
		configured = raw.Lanes
	}
	return routes, configured
}

// loadReportRelayRoutesResult is the shared R19 lanes loader. Read failures
// remain an empty result, while malformed or oversized file contents are
// reported so the operator HTTP projection can distinguish them.
func loadReportRelayRoutesResult(path string) (map[string]reportRelayRoute, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, nil
	}
	if len(b) > lanesFileMaxBytes {
		return nil, errReportRelayRoutesInvalid
	}
	return parseReportRelayRoutes(b)
}

// loadReportRelayRoutesForBounce returns usable route values, the lane keys
// present in the readable file before semantic validation, and whether its
// JSON source was readable and structurally valid.
func loadReportRelayRoutesForBounce(path string) (map[string]reportRelayRoute, map[string]struct{}, bool) {
	if path == "" {
		return nil, nil, false
	}
	b, err := os.ReadFile(path)
	if err != nil || len(b) > lanesFileMaxBytes {
		return nil, nil, false
	}
	var raw reportRelayRoutes
	if json.Unmarshal(b, &raw) != nil {
		return nil, nil, false
	}
	configured := raw.Routes
	if raw.Lanes != nil {
		configured = raw.Lanes
	}
	keys := make(map[string]struct{}, len(configured))
	for lane := range configured {
		keys[lane] = struct{}{}
	}
	routes, err := parseReportRelayRoutes(b)
	return routes, keys, err == nil
}

func parseReportRelayRoutes(b []byte) (map[string]reportRelayRoute, error) {
	var routes reportRelayRoutes
	if err := json.Unmarshal(b, &routes); err != nil {
		return nil, err
	}
	// lanes is the R19 contract. Keep routes as a deliberate compatibility
	// reader for installations that have not renamed their operator file yet.
	if routes.Lanes != nil {
		routes.Routes = routes.Lanes
	}
	for lane, route := range routes.Routes {
		if !validLaneReference(lane) {
			delete(routes.Routes, lane)
			continue
		}
		if route.Parent != "" && !validLaneReference(route.Parent) {
			delete(routes.Routes, lane)
			continue
		}
		// A sink is an operator-only durable destination. An empty pane is the
		// backwards-compatible sink spelling; explicit sink wins over supplied
		// transport fields and is never eligible for pane injection.
		if route.Sink || strings.TrimSpace(route.Pane) == "" {
			route.Sink, route.Machine, route.Pane, route.Standby = true, "", "", nil
			routes.Routes[lane] = route
			continue
		}
		if !machineIDPattern.MatchString(route.Machine) || len(route.Pane) > 128 || (route.Standby != nil && !validReportRelayStandby(*route.Standby)) || (route.Deliver != "" && !validRelayDeliver(route.Deliver)) {
			delete(routes.Routes, lane)
		}
	}
	return routes.Routes, nil
}

func validRelayDeliver(value string) bool {
	_, valid := parseRelayDeliveryPolicy(value)
	return valid
}

func validReportRelayStandby(standby reportRelayStandby) bool {
	return machineIDPattern.MatchString(standby.Machine) && strings.TrimSpace(standby.Pane) != "" && len(standby.Pane) <= 128
}

func relayText(completion hubJobEventPayload) string {
	return relayTextForKind("job.completed", completion)
}

func relayTextForKind(kind string, event hubJobEventPayload) string {
	if kind == "lane.event" {
		return laneEventRelayText(event)
	}
	if kind == "job.escalate" {
		return escalationRelayText(event)
	}
	if kind == "job.joined" {
		head := truncateRelayText(event.Head, 9)
		return boundRelayText("[joined] "+truncateRelayText(event.Label, 120)+" :: PR "+truncateRelayText(event.PR, 120)+" @ "+head+" → ", event.ReportPath)
	}
	if kind == "job.lost" || kind == "job.revoked" {
		tag := "[lost] "
		if kind == "job.revoked" {
			tag = "[revoked] "
		}
		return boundRelayText(tag+truncateRelayText(event.Label, 64)+" ("+truncateRelayText(event.Host, 64)+") :: "+truncateRelayText(event.Reason, 200)+" → ", event.ReportPath)
	}
	return completedRelayText(event)
}

func escalationRelayText(event hubJobEventPayload) string {
	const max = 512
	prefix := "[escalate] " + truncateRelayText(event.Label, 64) + " (" + truncateRelayText(event.Host, 64) + ") :: Q: "
	question, _ := truncateHubRelayPayloadText(event.Question, true)
	arrow := " … → "
	fullText := " (전문: "
	path := event.ReportPath
	// Keep the question ahead of the path, but retain both the established
	// arrow form and an explicit full-text pointer within the 512-byte note.
	fixed := len(prefix) + len(arrow) + len(fullText) + len(")")
	roomForPaths := max - fixed - len(question)
	if roomForPaths < 2 {
		question = truncateRelayText(question, max-fixed-2)
		roomForPaths = 2
	}
	path = truncateRelayText(path, roomForPaths/2)
	return prefix + question + arrow + path + fullText + path + ")"
}

func completedRelayText(completion hubJobEventPayload) string {
	line := strings.ReplaceAll(strings.ReplaceAll(completion.ReportLastLine, "\n", " "), "\r", " ")
	line = truncateRelayText(line, 240)
	reason := ""
	if completion.Reason != "" {
		reason = " [reason: " + completion.Reason + "]"
	}
	prefix := ""
	if completion.Late {
		prefix = "[late completion: re-armed] "
	}
	return prefix + "(같은 내용이 두 번 보이면 재실행 금지) [report] " + completion.Label + " (" + completion.Host + ")" + reason + " :: " + line + " → " + completion.ReportPath
}

// boundRelayText protects the websocket note contract while keeping the
// human question/PR context intact; the report path is deliberately last.
func boundRelayText(prefix, reportPath string) string {
	const max = 512
	if len(prefix)+len(reportPath) <= max {
		return prefix + reportPath
	}
	if len(prefix) >= max {
		return truncateRelayText(prefix, max)
	}
	return prefix + truncateRelayText(reportPath, max-len(prefix))
}

// relayDedupeKey is the five-field body shared by handoffkeep's idempotency
// index. The hub's own dedupe key and the node outbox append the producer's
// event identity on top: an event the hub folds into an earlier round is
// swallowed here, and its outbox row never learns it was persisted.
func relayDedupeKey(completion hubJobEventPayload) string {
	return completion.JobID + "\x00" + strconv.FormatUint(completion.Epoch, 10) + "\x00" + completion.ReportPath + "\x00" + completion.Reason
}

func relayEventDedupeKey(kind string, completion hubJobEventPayload) string {
	if kind == "lane.event" {
		return relayLaneEventOutboxKey(completion.OwnerLane, completion.EventID)
	}
	// The producer's event_id distinguishes one event file from the same job's
	// next round even though handoffkeep's five-field index folds them into a
	// single durable row. Events from old producers carry no event_id and keep
	// the historic key.
	return kind + "\x00" + relayDedupeKey(completion) + "\x00" + completion.EventID
}

func (h *HubServer) relayJobCompletion(completion hubJobEventPayload) {
	h.relayJobCompletionFrom("", completion)
}

func (h *HubServer) relayJobCompletionFrom(senderMachine string, completion hubJobEventPayload) {
	h.relayJobCompletionFromContext(context.Background(), senderMachine, completion)
}

func (h *HubServer) relayJobCompletionFromContext(ctx context.Context, senderMachine string, completion hubJobEventPayload) {
	h.relayJobEventFromContext(ctx, senderMachine, "job.completed", completion)
}

// relayLaneEventResult is the HTTP ingress view of the existing lane-event
// relay state machine. Node callers intentionally ignore it.
type relayLaneEventResult struct {
	ID            int64
	Routed        bool
	Machine       string
	Duplicate     bool
	PersistFailed bool
	// PersistStatus is handoffkeep's HTTP status on a PersistFailed durable
	// write, so callers can tell a contract rejection (4xx) from a transient
	// outage. Zero covers transport failures and a nil handoffkeep.
	PersistStatus   int
	RejectedTooLong bool
	// AlreadyDelivered separates "the durable row exists and was delivered
	// before" from "the durable row exists and is still owed to a lane": the
	// chat outbox treats the first as terminal and the second as queued.
	AlreadyDelivered bool
}

// relayLaneEvent follows the R20 persistence cursor but has intentionally
// different routing failure semantics from job.*: no route is still a durable
// handoffkeep row, and a sending node is acknowledged once that row exists.
// A nil sender is the authenticated HTTP ingress: it uses the same durable
// and injection machinery, but has no producer node to acknowledge.
func (h *HubServer) relayLaneEvent(event hubJobEventPayload, sender *hubAgent) relayLaneEventResult {
	return h.relayLaneEventContext(context.Background(), event, sender)
}

// relayLaneEventContext governs the durable writes with the caller context.
// Ordinary relays use context.Background so hub shutdown leaves delivery
// intact; the inbox digest flush passes the close context so Close cancels a
// sink write stuck on a hung handoffkeep.
func (h *HubServer) relayLaneEventContext(ctx context.Context, event hubJobEventPayload, sender *hubAgent) (delivery relayLaneEventResult) {
	ingress := sender == nil
	if event.OwnerLane == "" || event.EventID == "" || event.Text == "" {
		return relayLaneEventResult{}
	}
	// This is hub-owned provenance. Any producer-supplied value is overwritten
	// before receiveInbox persists the payload used by recovery.
	senderLane := ""
	if sender != nil {
		senderLane = h.laneEventSenderLane(hubAgentMachineID(sender), event.PaneID)
		event.SourceLane = senderLane
	} else {
		event.SourceLane = ""
	}
	sinkRoute := loadReportRelayRoutes(h.reportRelayPath)[event.OwnerLane].Sink
	if (ingress && laneEventIngressTooLong(event.Text, sinkRoute)) || len(event.Text) > laneEventTextCeiling {
		h.broadcastRelayRejected(event, "text_too_long")
		return relayLaneEventResult{RejectedTooLong: true}
	}
	if !ingress && sinkRoute && len(event.Text) > laneEventTextLimitSink {
		// A sink route records text and types none. A node's longer text is cut
		// to the sink bound before the inbox row is written, so the row and the
		// relay record agree. The producer's event file keeps the whole text.
		event.Text, event.Truncated = truncateLaneEventTextAtLimit(event.Text, laneEventTextLimitSink)
	}
	routes := loadReportRelayRoutes(h.reportRelayPath)
	configuredRoute := routes[event.OwnerLane]
	staleJob := configuredRoute.Job
	route, target, routed := h.resolveRelayRouteWithRoutes("lane.event", event, routes)
	event.NoRoute = !routed
	if routed && route.jobRecord {
		h.mu.Lock()
		if job := h.jobs[route.Job]; job != nil {
			event.RoutedLane = job.AgentLabel
		}
		h.mu.Unlock()
	}
	result, handled := h.receiveInbox("lane.event", &event, sender, hubAgentMachineID(sender), false, ctx)
	if event.quotaRefusalJob != "" && event.inboxID == 0 {
		return relayLaneEventResult{PersistFailed: true}
	}
	if handled {
		if !result.PersistFailed {
			h.noteInboxUndeliverable(ctx, event, sender)
		}
		return result
	}
	if result.ID != 0 && event.quotaRefusalJob != "" {
		// An existing inbox decision already serves as the receipt. Try
		// the pending interrupt, but keep the receipt if relay fails.
		defer func() {
			if delivery.ID == 0 {
				delivery = result
			}
		}()
	}
	key := relayEventDedupeKey("lane.event", event)
	h.mu.Lock()
	persistedSHA := h.laneEventSHALocked(key)
	if persistedID := h.lanePersistedIDLocked(key); persistedID != 0 {
		h.mu.Unlock()
		// The hub already owns the durable row. A source retry is an ACK-loss
		// recovery, not another delivery attempt, so it must not re-POST and
		// consume the delivery budget. The one thing it must still do is say
		// when the resent body disagrees with the row that stands (#725): a
		// same-identity different-payload arrival is a mismatch, not a quiet
		// duplicate.
		h.noteLaneEventPayloadMismatch(event, persistedSHA)
		if !ingress {
			h.queueLaneRelayPersisted(event, sender, persistedID)
			return relayLaneEventResult{ID: persistedID}
		}
		return relayLaneEventResult{ID: persistedID, Duplicate: true}
	}
	knownID, duplicate := h.relayDedupe[key]
	if !duplicate {
		h.relayDedupe[key] = 0
	}
	h.mu.Unlock()
	if duplicate {
		h.noteLaneEventPayloadMismatch(event, persistedSHA)
		if ingress {
			// A concurrent request can see a claim before the first POST has
			// learned its durable id. It is still a duplicate; a retry can name
			// the id once the first request finishes.
			return relayLaneEventResult{ID: knownID, Duplicate: true}
		}
		if knownID != 0 {
			h.queueLaneRelayPersisted(event, sender, knownID)
		}
		return relayLaneEventResult{ID: knownID}
	}
	if h.handoffkeep == nil {
		h.forgetRelayEvent(key)
		h.broadcastRelayUnpersisted("lane.event", event)
		return relayLaneEventResult{PersistFailed: true}
	}
	// The lane's job as lanes.json names it now, whether or not the lane is
	// reachable at this receipt: resolveRelayRoute gives an empty route when the
	// node is down. The stale-replay notice reads the binding back when this row
	// retires, after the route may be gone (hk 6924). One read of the file serves
	// both the route and that binding; the binding is written once the row is
	// persisted, with the receipt time handoffkeep stamps on it (hk 6976 #3).
	if event.sinkOnly && !route.Sink {
		h.forgetRelayEvent(key)
		return relayLaneEventResult{}
	}
	if (ingress && laneEventIngressTooLong(event.Text, route.Sink)) || len(event.Text) > laneEventTextCeiling {
		h.forgetRelayEvent(key)
		h.broadcastRelayRejected(event, "text_too_long")
		return relayLaneEventResult{RejectedTooLong: true}
	}
	persistRoute := route
	if ingress {
		// HTTP has no producer node. Its supplied/default hub host describes
		// the durable source record; the resolved route remains injection-only.
		persistRoute = reportRelayRoute{Machine: event.Host, Pane: ""}
	}
	stored, status, persisted := h.persistRelayEventRecord(ctx, "lane.event", event, persistRoute)
	if !persisted {
		if ctx.Err() == nil {
			// A rejected write describes this event, not server capability.
			// Only startup checks can disable all digests.
			h.logger.Error("lane.event persistence failed", "lane", event.OwnerLane, "producer_event_id", event.EventID, "status", status)
		}
		h.forgetRelayEvent(key)
		h.broadcastRelayUnpersisted("lane.event", event)
		return relayLaneEventResult{PersistFailed: true, PersistStatus: status}
	}
	// A binding is written only when this persist created the row (201). A 200
	// answers a resend of a row handoffkeep already holds, after a restart or an
	// evicted key. That row's receipt time is old, and the lane's job now may be
	// another one, so binding it would move the lane's job back in time (hk 6994).
	if status == http.StatusCreated {
		h.noteStaleReplayLane(event.OwnerLane, staleJob, stored.ReceivedAt)
	}
	h.recordObligation(key, "lane.event", event, route, stored)
	// #725: the durable text now names this identity for the rest of the
	// process, so every future resend can be compared against it — including
	// the resends that never reach a second POST.
	h.rememberLaneEventSHA(key, stored.Text)
	if status == http.StatusOK && stored.Text != event.Text {
		h.noteLaneEventPayloadMismatch(event, relayPayloadFingerprint(stored.Text))
	}
	if ingress && status == http.StatusOK {
		// A restarted hub discovers a durable duplicate only after its first
		// POST. Do not inject it here: replay owns an undelivered row. Retain
		// the id for future 409s, then release the active claim for replay.
		h.rememberLanePersisted(key, stored.ID)
		h.forgetRelayEvent(key)
		h.linkInboxRelayID(key, stored.ID)
		return relayLaneEventResult{ID: stored.ID, Duplicate: true}
	}
	// handoffkeep is first-writer-wins. A hub that restarted after the first
	// POST must inject the returned durable text, not a changed duplicate body.
	if status == http.StatusOK {
		// The inbox row from receiveInbox outlives the stored reload, so the typed head still points at it.
		inboxID := event.inboxID
		paneID := event.PaneID
		sourceLane := event.SourceLane
		event = laneEventFromStored(stored)
		event.inboxID = inboxID
		event.PaneID = paneID
		event.SourceLane = sourceLane
	}
	h.rememberLanePersisted(key, stored.ID)
	h.rememberRelayEvent(key, stored.ID)
	h.linkInboxRelayID(key, stored.ID)
	if event.Truncated {
		h.broadcastRelayTruncated(event)
	}
	// Delivery responsibility has moved to the hub at this point. This ACK is
	// deliberately sent to the producer's node, never the destination pane.
	if !ingress {
		h.queueLaneRelayPersisted(event, sender, stored.ID)
	}
	if relayEventAlreadyDelivered(status, stored, event) {
		h.broadcastRelayAlreadyDelivered("lane.event", event, stored)
		h.recordInboxDelivered(key, "", "")
		return relayLaneEventResult{ID: stored.ID, AlreadyDelivered: true}
	}
	if h.inbox != nil {
		undeliverable, _, stageErr := h.inbox.store.undeliverable(key)
		if stageErr == nil && undeliverable {
			// A producer resend confirms hub ownership but cannot reopen a durable
			// undeliverable decision, even if the route became live meanwhile.
			h.forgetRelayEvent(key)
			return relayLaneEventResult{ID: stored.ID, Duplicate: true}
		}
	}
	if status == http.StatusOK && h.relayRetryIsManaged(key, stored.ID) {
		h.forgetRelayEvent(key)
		return relayLaneEventResult{ID: stored.ID, Duplicate: true}
	}
	if route.Sink {
		if err := h.handoffkeep.markDelivered(ctx, stored.ID, relaySinkMachine, "sink:"+event.OwnerLane); err != nil {
			h.logger.Warn("sink relay delivery was not recorded", "event_id", stored.ID, "lane", event.OwnerLane)
			// The durable row remains undelivered for operator observation, but a
			// sink never falls back to a pane injection.
			h.forgetRelayEvent(key)
			h.broadcastRelayUnrouted(event)
			return relayLaneEventResult{ID: stored.ID}
		}
		return relayLaneEventResult{ID: stored.ID, Routed: true, Machine: "sink"}
	}
	if !routed {
		// The durable row remains for replay. The active injection claim is
		// released, while lanePersisted retains its row ID so producer retries
		// are acknowledged without re-POSTing.
		h.forgetRelayEvent(key)
		h.broadcastRelayUnrouted(event)
		if validProducerLaneEventID(event.EventID) {
			h.declareUndeliverable(key, event, configuredRoute, stored)
			h.retryUndeliverableInboxNotices(ctx)
		}
		return relayLaneEventResult{ID: stored.ID}
	}
	if !h.injectLaneRelayEvent(event, route, target, stored.ID, key) {
		return relayLaneEventResult{ID: stored.ID}
	}
	return relayLaneEventResult{ID: stored.ID, Routed: true, Machine: route.Machine}
}

func (h *HubServer) noteInboxUndeliverable(ctx context.Context, event hubJobEventPayload, sender *hubAgent) {
	if !validProducerLaneEventID(event.EventID) {
		return
	}
	key := relayEventDedupeKey("lane.event", event)
	routes := loadReportRelayRoutes(h.reportRelayPath)
	h.declareUndeliverable(key, event, routes[event.OwnerLane])
	h.retryUndeliverableInboxNotices(ctx)
}

func laneEventFromStored(record handoffkeepRelayEvent) hubJobEventPayload {
	return hubJobEventPayload{
		JobID:      laneEventTransportID(record.OwnerLane, record.EventID),
		Epoch:      uint64(record.Epoch),
		OwnerLane:  record.OwnerLane,
		EventID:    record.EventID,
		Text:       record.Text,
		SourceLane: "",
	}
}

// h.relayDedupe maps one dedupe key to the handoffkeep row it stands for. The
// id is what lets a resend be acknowledged rather than swallowed; a key that
// stands for no durable row is deleted, never left behind.
//
// relayJobEvent routes, persists, then injects. The order is the contract:
// handoffkeep is the canonical record of "was this reported", so injecting an
// event nobody durably stored is how a restart turns into a resend storm.
func (h *HubServer) relayJobEvent(kind string, event hubJobEventPayload) {
	h.relayJobEventFrom("", kind, event)
}

func (h *HubServer) relayJobEventFrom(senderMachine, kind string, event hubJobEventPayload) {
	h.relayJobEventFromContext(context.Background(), senderMachine, kind, event)
}

func (h *HubServer) relayJobEventFromContext(ctx context.Context, senderMachine, kind string, event hubJobEventPayload) {
	if event.OwnerLane == "" || event.JobID == "" {
		return
	}
	if _, handled := h.receiveInbox(kind, &event, h.relayPersistedAgent(senderMachine, nil), senderMachine, false, ctx); handled {
		return
	}
	key := relayEventDedupeKey(kind, event)
	h.mu.Lock()
	knownID, duplicate := h.relayDedupe[key]
	if !duplicate {
		h.relayDedupe[key] = 0
	}
	h.mu.Unlock()
	if duplicate {
		// A node only resends what its outbox still owes it. Returning here
		// without an answer is what leaves persisted_at NULL for good.
		h.reacknowledgeRelayEventFrom(senderMachine, kind, event, key, knownID)
		return
	}
	route, destinationAgent, routed := h.resolveRelayRoute(kind, event)
	if !routed {
		// Nothing was persisted, so the key must not outlive the attempt.
		// Keeping it would make every resend after the destination reconnects
		// look like a duplicate of a row that does not exist.
		h.forgetRelayEvent(key)
		h.broadcastRelayUnrouted(event)
		return
	}
	stored, status, persisted := h.persistRelayEventRecord(ctx, kind, event, route)
	if !persisted {
		// The event must stay resendable: the node still holds it, and its
		// next attempt has to survive this hub's in-memory dedupe.
		h.forgetRelayEvent(key)
		h.broadcastRelayUnpersisted(kind, event)
		return
	}
	h.rememberRelayEvent(key, stored.ID)
	h.linkInboxRelayID(key, stored.ID)
	h.recordObligation(key, kind, event, route, stored)
	if relayEventAlreadyDelivered(status, stored, event) {
		// handoffkeep already holds this record as delivered, so the note is in
		// the pane. The node still owes its outbox row an answer: acknowledge,
		// and put the injection nobody needs on the operator feed instead.
		h.queueRelayPersisted(kind, event, h.relayPersistedAgent(senderMachine, destinationAgent), stored.ID)
		h.broadcastRelayAlreadyDelivered(kind, event, stored)
		h.recordInboxDelivered(key, "", "")
		return
	}
	if status == http.StatusOK && stored.EventID == event.EventID && h.relayRetryIsManaged(key, stored.ID) {
		h.queueRelayPersisted(kind, event, h.relayPersistedAgent(senderMachine, destinationAgent), stored.ID)
		h.forgetRelayEvent(key)
		return
	}
	h.injectRelayEvent(kind, event, route, destinationAgent, h.relayPersistedAgent(senderMachine, destinationAgent), stored.ID, key)
}

// relayEventAlreadyDelivered is the hub's inject gate. Its authority is
// handoffkeep's delivered_at on a row that already existed (200), never the
// node's `replay` flag: `replay` says a node restarted, which is not the same
// question as whether this record ever reached the pane. 201 is a row nothing
// can have delivered yet, so it always injects.
//
// handoffkeep's job.* idempotency index is the five-field key, so a later
// round for the same job folds into the first round's row and reports 200 for
// an event it never stored. A 200 only proves THIS event was delivered when
// the stored row names the same producer event identity; a folded row (or a
// legacy row written before event_id existed) cannot answer for the new
// event, so its note still goes to the pane.
func relayEventAlreadyDelivered(status int, stored handoffkeepRelayEvent, event hubJobEventPayload) bool {
	return status == http.StatusOK && strings.TrimSpace(stored.DeliveredAt) != "" && stored.EventID == event.EventID
}

// reacknowledgeRelayEvent answers a resend of an event this hub already took.
// The row is in handoffkeep, so the node is owed relay.persisted and nothing
// else: re-injecting would put the same note in the pane twice, and staying
// silent would keep the node resending it after every restart forever.
func (h *HubServer) reacknowledgeRelayEvent(kind string, event hubJobEventPayload, key string, knownID int64) {
	h.reacknowledgeRelayEventFrom("", kind, event, key, knownID)
}

func (h *HubServer) reacknowledgeRelayEventFrom(senderMachine, kind string, event hubJobEventPayload, key string, knownID int64) {
	if h.handoffkeep == nil {
		// A hub with no durable record has no acknowledgement to give. This
		// is the pre-R20 behavior the compatibility path depends on.
		return
	}
	route, destinationAgent, routed := h.resolveRelayRoute(kind, event)
	if !routed {
		h.forgetRelayEvent(key)
		h.broadcastRelayUnrouted(event)
		return
	}
	// A re-POST is the only attempt counter the contract exposes: the
	// idempotency key collides and handoffkeep returns 200 with the row.
	if eventID, persisted := h.persistRelayEvent(kind, event, route); persisted && eventID != 0 {
		knownID = eventID
		h.rememberRelayEvent(key, eventID)
	} else if !persisted && knownID == 0 {
		// Neither this hub nor handoffkeep can name the row, so the key is
		// holding back a resend for nothing.
		h.forgetRelayEvent(key)
		h.broadcastRelayUnpersisted(kind, event)
		return
	}
	if knownID == 0 {
		return
	}
	h.queueRelayPersisted(kind, event, h.relayPersistedAgent(senderMachine, destinationAgent), knownID)
}

// rememberRelayEvent records the handoffkeep row a dedupe key stands for, so a
// later resend can be acknowledged instead of dropped.
func (h *HubServer) rememberRelayEvent(key string, eventID int64) {
	if eventID == 0 {
		return
	}
	h.mu.Lock()
	h.relayDedupe[key] = eventID
	h.mu.Unlock()
}

// rememberLanePersisted retains a durable lane row independently from the
// active injection claim. The latter is released after a route miss or ACK
// timeout so replay can try again; retaining this ID keeps producer resends
// from being miscounted as delivery attempts in the meantime.
func (h *HubServer) rememberLanePersisted(key string, eventID int64) {
	if eventID == 0 {
		return
	}
	h.mu.Lock()
	h.rememberLanePersistedLocked(key, eventID)
	h.mu.Unlock()
}

func (h *HubServer) lanePersistedIDLocked(key string) int64 {
	persistedID := h.lanePersisted[key]
	if persistedID != 0 {
		h.lanePersistedOrder.touch(key, lanePersistedMaxEntries)
	}
	return persistedID
}

// laneEventSHALocked returns the durable payload fingerprint recorded for a
// lane.event dedupe key, or "" while the durable row's text is still unknown
// (a first POST in flight). The map survives the lifecycle cleanups around it
// — delivery forgets lanePersisted but must not forget the fingerprint,
// because the resend that needs comparing is the post-delivery one.
func (h *HubServer) laneEventSHALocked(key string) string {
	sha := h.laneEventSHA[key]
	if sha != "" {
		h.laneEventSHAOrder.touch(key, lanePersistedMaxEntries)
	}
	return sha
}

func (h *HubServer) rememberLaneEventSHA(key, text string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.laneEventSHA == nil {
		h.laneEventSHA = make(map[string]string)
	}
	_, evicted, overflowed := h.laneEventSHAOrder.touch(key, lanePersistedMaxEntries)
	if overflowed {
		// Eviction can only lose a future mismatch observation; dedupe and
		// delivery never depend on the fingerprint's presence.
		delete(h.laneEventSHA, evicted)
	}
	h.laneEventSHA[key] = relayPayloadFingerprint(text)
}

// noteLaneEventPayloadMismatch is the contract's mismatch clause: the same
// (lane, event_id) arriving with a different payload is recorded and
// broadcast, never silently absorbed into the durable duplicate path.
func (h *HubServer) noteLaneEventPayloadMismatch(event hubJobEventPayload, storedSHA string) {
	if storedSHA == "" || relayPayloadFingerprint(event.Text) == storedSHA {
		return
	}
	h.countRelayPayloadMismatch()
	h.logger.Warn("lane.event resent with a different payload; durable row still wins", "lane", event.OwnerLane, "event_id", event.EventID)
	payload, _ := json.Marshal(struct {
		Lane    string `json:"lane"`
		EventID string `json:"event_id"`
		Reason  string `json:"reason"`
	}{Lane: event.OwnerLane, EventID: event.EventID, Reason: "payload_mismatch"})
	h.broadcast(hubEvent{Kind: "relay.mismatch", Payload: payload, Received: h.now().UTC()})
}

func (h *HubServer) rememberLanePersistedLocked(key string, eventID int64) {
	if h.lanePersisted == nil {
		h.lanePersisted = make(map[string]int64)
	}
	_, evicted, overflowed := h.lanePersistedOrder.touch(key, lanePersistedMaxEntries)
	if overflowed {
		// An evicted producer resend re-POSTs to handoffkeep. Its idempotency
		// key is first-writer-wins, so handoffkeep returns the same durable row:
		// this trades one POST for bounded memory, not delivery loss.
		delete(h.lanePersisted, evicted)
	}
	h.lanePersisted[key] = eventID
}

func (h *HubServer) forgetLanePersistedLocked(key string) {
	delete(h.lanePersisted, key)
	h.lanePersistedOrder.forget(key)
}

// forgetRelayEvent releases a dedupe key that stands for no durable row.
func (h *HubServer) forgetRelayEvent(key string) {
	h.mu.Lock()
	delete(h.relayDedupe, key)
	h.mu.Unlock()
}

// queueRelayPersisted tells a node its outbox row may be retired. The node
// keys the row by the five shared fields plus the producer's event identity,
// which is echoed back so an acknowledgement names exactly one event's row.
func (h *HubServer) queueRelayPersisted(kind string, event hubJobEventPayload, agent *hubAgent, eventID int64) bool {
	if eventID == 0 || agent == nil {
		return false
	}
	return agent.queuePersisted(hubRelayPersistedEvent{Type: "relay.persisted", JobID: event.JobID, Kind: kind, Epoch: event.Epoch, ReportPath: event.ReportPath, Reason: event.Reason, EventID: eventID, ProducerEventID: event.EventID})
}

// relayPersistedAgent selects the actual producer when this arrived over a
// node connection. Direct unit-test and internal callers without sender
// identity retain the historical destination fallback. A disconnected sender
// receives no speculative acknowledgement; its resend after reconnecting is
// addressed to its newly connected agent.
func (h *HubServer) relayPersistedAgent(senderMachine string, fallback *hubAgent) *hubAgent {
	if senderMachine == "" {
		return fallback
	}
	h.mu.Lock()
	sender := h.nodes[senderMachine]
	h.mu.Unlock()
	if sender == nil || sender.agent == nil {
		return nil
	}
	return sender.agent
}

func (h *HubServer) queueLaneRelayPersisted(event hubJobEventPayload, agent *hubAgent, eventID int64) bool {
	if agent == nil || eventID == 0 {
		return false
	}
	return agent.queuePersisted(hubRelayPersistedEvent{Type: "relay.persisted", JobID: event.JobID, Kind: "lane.event", Epoch: event.Epoch, EventID: eventID, Lane: event.OwnerLane, ProducerEventID: event.EventID, NoRoute: event.NoRoute, RoutedLane: event.RoutedLane})
}

func (h *HubServer) resolveRelayRoute(kind string, event hubJobEventPayload) (reportRelayRoute, *hubAgent, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.resolveRelayRouteLocked(kind, event, loadReportRelayRoutes(h.reportRelayPath))
}

// resolveRelayRouteWithRoutes resolves one event against routes a caller read
// once, so a decision it makes beside this resolution sees the same lanes file
// (hk 4220). It takes h.mu exactly as resolveRelayRoute does.
func (h *HubServer) resolveRelayRouteWithRoutes(kind string, event hubJobEventPayload, routes map[string]reportRelayRoute) (reportRelayRoute, *hubAgent, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.resolveRelayRouteLocked(kind, event, routes)
}

// parentRoutedKinds are the job reports typed into the owner lane's parent.
var parentRoutedKinds = []string{"job.escalate", "job.joined", "job.revoked"}

func reportsToParent(kind string) bool { return slices.Contains(parentRoutedKinds, kind) }

// resolveRelayRouteLocked is resolveRelayRoute's decision. The caller holds
// h.mu and passes the routes it read once.
func (h *HubServer) resolveRelayRouteLocked(kind string, event hubJobEventPayload, routes map[string]reportRelayRoute) (reportRelayRoute, *hubAgent, bool) {
	route, exists := routes[event.OwnerLane]
	// A lane.event may name the hub job id while its lane route is keyed by
	// the agent label. Resolve that exact job binding before treating it as an
	// unknown lane; keep OwnerLane as the original destination for audit.
	if kind == "lane.event" && !exists {
		if job := h.jobs[event.OwnerLane]; job != nil && !job.Completed && !job.Orphaned && !h.jobRecordStaleLocked(job, h.now()) && job.Pane != "" {
			if node := h.nodes[job.Node]; node != nil && node.agent != nil {
				return reportRelayRoute{Machine: job.Node, Pane: job.Pane, Job: job.JobID, jobRecord: true}, node.agent, true
			}
		}
	}
	// Escalation, join and revocation are upward reports: they reach the owner
	// lane's parent, the way a builder's joined reaches its director. job.lost
	// is an observation for the owner itself and stays on the owner route.
	if exists && reportsToParent(kind) {
		parent, parentExists := routes[route.Parent]
		if route.Parent == "" || !parentExists {
			exists = false
		} else {
			route = parent
		}
	}
	if exists && kind == "lane.event" && !route.Sink && h.relayRouteJobEndedLocked(route, event.OwnerLane) {
		// A registered route can outlive its completed job until reap. Check
		// the job currently bound to the route so a takeover keeps delivering
		// through its live successor (hk 4534; hk 6588).
		route.jobEnded = true
		return route, nil, false
	}
	if exists && route.Sink && kind == "lane.event" {
		return route, nil, true
	}
	var agent *hubAgent
	if exists && h.nodes[route.Machine] != nil {
		agent = h.nodes[route.Machine].agent
	}
	if kind == "lane.event" && (!exists || agent == nil || route.Pane == "") {
		var match *hubJobRecord
		for _, job := range h.jobs {
			if job.Completed || job.Orphaned || h.jobRecordStaleLocked(job, h.now()) || job.AgentLabel != event.OwnerLane {
				continue
			}
			if match != nil {
				return reportRelayRoute{}, nil, false
			}
			match = job
		}
		if match != nil && match.Pane != "" && h.nodes[match.Node] != nil && h.nodes[match.Node].agent != nil {
			return reportRelayRoute{Machine: match.Node, Pane: match.Pane, jobRecord: true}, h.nodes[match.Node].agent, true
		}
		return reportRelayRoute{}, nil, false
	}
	return route, agent, exists && agent != nil
}

// laneJobEnded reports a lane whose every hub-known job has completed, so a
// lane event to it can never reach a pane. A lane with no known job, or with a
// live or orphaned one, is not proven ended: a hub restart forgets ended jobs,
// and an orphaned job may be recovered.
func (h *HubServer) laneJobEnded(lane string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.laneJobEndedLocked(lane)
}

// relayRouteJobEndedLocked reports whether a route's pane can take no more lane
// events: its job has completed and the job's own agent no longer holds the pane
// (jobPaneEndedLocked). The route's job is checked first, preserving takeover
// routes whose lane label still names a completed predecessor. A jobless route is
// matched to a lane job only when both still name the same pane.
func (h *HubServer) relayRouteJobEndedLocked(route reportRelayRoute, lane string) bool {
	if route.Job != "" {
		if job := h.jobs[route.Job]; job != nil {
			return h.jobPaneEndedLocked(job, route)
		}
		return false
	}
	ended := false
	for _, job := range h.jobs {
		if job.AgentLabel != lane || job.Node != route.Machine || job.Pane != route.Pane {
			continue
		}
		if !h.jobPaneEndedLocked(job, route) {
			return false
		}
		ended = true
	}
	return ended
}

// laneJobEndedLocked is laneJobEnded for a caller that holds h.mu.
func (h *HubServer) laneJobEndedLocked(lane string) bool {
	known := false
	for _, job := range h.jobs {
		if job.AgentLabel != lane {
			continue
		}
		known = true
		if !job.Completed {
			return false
		}
	}
	return known
}

// injectRelayEvent reports whether the injection was queued.
func (h *HubServer) injectRelayEvent(kind string, event hubJobEventPayload, route reportRelayRoute, destinationAgent, persistedAgent *hubAgent, eventID int64, key string) bool {
	if h.refuseInboxOnlyBody(kind, event, eventID, key) {
		// Filed in the lane's inbox instead: the producer's row is done.
		h.queueRelayPersisted(kind, event, persistedAgent, eventID)
		return false
	}
	h.registerRelayAckEvent(kind, event, route.Machine, route.Pane, eventID)
	if !destinationAgent.queueRelay(h.inboxRelayDirective(kind, event, route, eventID)) {
		// The row is durable but this injection never happened. Holding the
		// key back would swallow the node's resend, and withholding the
		// acknowledgement would keep that resend coming forever. Do neither:
		// the row exists, so re-injection belongs to the undelivered replay.
		h.forgetRelayEvent(key)
		h.forgetRelayAckEvent(eventID, event.JobID)
		h.queueRelayPersisted(kind, event, persistedAgent, eventID)
		h.broadcastRelayUnrouted(event)
		return false
	}
	h.armRelayAckEvent(eventID, event.JobID)
	// The node retires its outbox row on this, not on the injection itself.
	h.queueRelayPersisted(kind, event, persistedAgent, eventID)
	return true
}

func (h *HubServer) injectLaneRelayEvent(event hubJobEventPayload, route reportRelayRoute, agent *hubAgent, eventID int64, key string) bool {
	if h.refuseInboxOnlyBody("lane.event", event, eventID, key) {
		return false
	}
	return h.queueLaneRelayDirective(event, route, agent, eventID, key, h.inboxRelayDirective("lane.event", event, route, eventID))
}

func (h *HubServer) queueLaneRelayDirective(event hubJobEventPayload, route reportRelayRoute, agent *hubAgent, eventID int64, key string, directive hubRelayInjectEvent) bool {
	h.registerRelayAckEvent("lane.event", event, route.Machine, route.Pane, eventID)
	if !agent.queueRelay(directive) {
		h.forgetRelayEvent(key)
		h.forgetRelayAckEvent(eventID, event.JobID)
		h.broadcastRelayUnrouted(event)
		return false
	}
	h.armRelayAckEvent(eventID, event.JobID)
	if route.jobRecord {
		h.logger.Info("relay delivered", "route", "job-record", "lane", event.OwnerLane, "event_id", event.EventID)
	}
	return true
}

// workerDirectiveTypes are the notify types a session sends a worker because
// the worker needs them: review findings, an ESC answer, a follow-up order.
var workerDirectiveTypes = map[string]bool{"findings": true, "decision": true, "order": true}

// isWorkerDirective reports whether a lane.event is such a message for a worker
// lane: a lane whose route names a parent, the design lane it reports to. It is
// sent at once on every harness, working or not (hk 3276); a lane with no
// parent, such as the desk, keeps its delivery policy. An explicit deliver on
// the event or the route still wins. An order marked normal or low is the one
// exception: its sender said it can wait for the digest (hk 4269).
func isWorkerDirective(kind string, event hubJobEventPayload, route reportRelayRoute) bool {
	return kind == "lane.event" && route.Parent != "" && !route.Sink && workerDirectiveTypes[event.NotifyType] && !digestOrder(event)
}

func relayInjectDirective(kind string, event hubJobEventPayload, route reportRelayRoute, eventID int64) hubRelayInjectEvent {
	if eventID == 0 {
		// Pre-R20/no-handoffkeep operation has no durable identity and therefore
		// cannot hold safely. Keep its established wire shape and fail-open
		// delivery behavior rather than emitting an unparseable hybrid message.
		directive := hubRelayInjectEvent{Type: "relay.inject", JobID: event.JobID, Pane: route.Pane, Text: relayTextForKind(kind, event)}
		if kind == "lane.event" {
			directive.Kind = kind
		}
		return directive
	}
	deliver := event.DeliverPolicy
	if deliver == "" {
		deliver = route.Deliver
	}
	if deliver == "" && isWorkerDirective(kind, event, route) {
		deliver = relayDeliverDirective
	}
	if deliver == "" {
		deliver = "idle"
	}
	directive := hubRelayInjectEvent{Type: "relay.inject", Kind: kind, JobID: event.JobID, Pane: route.Pane, Text: relayTextForKind(kind, event), Lane: event.OwnerLane, EventID: eventID, Deliver: deliver}
	if kind == "lane.event" {
		directive.NotifyType = relayWireNotifyType(event.EventID, event.NotifyType)
	}
	return directive
}

// An unrouted/temporarily disconnected target remains observable to the
// operator event feed. It is deliberately not reinterpreted as success.
func (h *HubServer) broadcastRelayUnrouted(event hubJobEventPayload) {
	h.warnUnroutedRelay(event.OwnerLane, event.EventID)
	payload, _ := json.Marshal(event)
	h.broadcast(hubEvent{Kind: "relay.unrouted", Payload: payload, Received: h.now().UTC()})
}

func (h *HubServer) broadcastRelayRejected(event hubJobEventPayload, reason string) {
	event.Reason = reason
	payload, _ := json.Marshal(event)
	h.broadcast(hubEvent{Kind: "relay.rejected", Payload: payload, Received: h.now().UTC()})
}

func (h *HubServer) broadcastRelayTruncated(event hubJobEventPayload) {
	payload, _ := json.Marshal(struct {
		Lane    string `json:"lane"`
		EventID string `json:"event_id"`
	}{Lane: event.OwnerLane, EventID: event.EventID})
	h.broadcast(hubEvent{Kind: "relay.truncated", Payload: payload, Received: h.now().UTC()})
}

// broadcastRelayReplayExhausted keeps a row the hub has stopped replaying
// visible. Dropping it silently is how a stuck record turns into an
// unexplained gap between handoffkeep and the pane.
func (h *HubServer) broadcastRelayReplayExhausted(record handoffkeepRelayEvent) {
	if !h.countReplayExhaustedEvent(record.ID) {
		return
	}
	payload, _ := json.Marshal(struct {
		JobID    string `json:"job_id"`
		Kind     string `json:"kind"`
		EventID  int64  `json:"event_id"`
		Attempts int    `json:"attempts"`
		Reason   string `json:"reason"`
	}{JobID: record.JobID, Kind: record.Kind, EventID: record.ID, Attempts: record.Attempts, Reason: "attempts_exhausted"})
	h.broadcast(hubEvent{Kind: "relay.replay_exhausted", Payload: payload, Received: h.now().UTC()})
}

// broadcastRelayAlreadyDelivered keeps a suppressed injection visible. An
// operator who sees the note absent from the pane must be able to tell "the
// hub decided it was already there" from "the relay lost it".
func (h *HubServer) broadcastRelayAlreadyDelivered(kind string, event hubJobEventPayload, stored handoffkeepRelayEvent) {
	h.countAlreadyDeliveredRelayEvent()
	payload, _ := json.Marshal(struct {
		JobID       string `json:"job_id"`
		Kind        string `json:"kind"`
		EventID     int64  `json:"event_id"`
		DeliveredAt string `json:"delivered_at"`
		Reason      string `json:"reason"`
	}{JobID: event.JobID, Kind: kind, EventID: stored.ID, DeliveredAt: stored.DeliveredAt, Reason: "already_delivered"})
	h.broadcast(hubEvent{Kind: "relay.already_delivered", Payload: payload, Received: h.now().UTC()})
}

func (h *HubServer) broadcastRelayUnpersisted(kind string, event hubJobEventPayload) {
	h.countUnpersistedRelayEvent()
	payload, _ := json.Marshal(struct {
		JobID  string `json:"job_id"`
		Kind   string `json:"kind"`
		Reason string `json:"reason"`
	}{JobID: event.JobID, Kind: kind, Reason: "persist_failed"})
	h.broadcast(hubEvent{Kind: "relay.unpersisted", Payload: payload, Received: h.now().UTC()})
}

// relayEventRequest builds the one request body every handoffkeep write uses.
// A first write, a resend, and an attempt bump must be byte-identical in the
// five fields the idempotency key reads, or a bump would mint a second row.
func (h *HubServer) relayEventRequest(kind string, event hubJobEventPayload, route reportRelayRoute) handoffkeepRelayEventRequest {
	return handoffkeepRelayEventRequest{
		Kind: kind, JobID: event.JobID, Epoch: int(event.Epoch), OwnerLane: event.OwnerLane,
		Machine: route.Machine, PaneID: route.Pane, ReportPath: event.ReportPath, ReportLastLine: event.ReportLastLine,
		Question: event.Question, PR: event.PR, Head: event.Head, Reason: event.Reason, EventID: event.EventID, Text: event.Text,
		EventTime: h.now().UTC().Format(time.RFC3339),
	}
}

// bumpRelayEventAttempts records one spent delivery attempt. handoffkeep
// exposes no counter endpoint, so the hub re-POSTs the row it already stored:
// the idempotency key collides, the reply is 200 with attempts+1, and
// delivered_at is not touched by that path.
func (h *HubServer) bumpRelayEventAttempts(kind string, event hubJobEventPayload, route reportRelayRoute) (int, bool) {
	if h.handoffkeep == nil {
		return 0, false
	}
	stored, status, err := h.handoffkeep.appendEvent(context.Background(), h.relayEventRequest(kind, event, route))
	if err != nil {
		h.logger.Warn("relay delivery attempt was not recorded", "job", event.JobID, "kind", kind, "status", status)
		return 0, false
	}
	return stored.Attempts, true
}

// recordRelayAttempt is the ack-timeout half of the same counter: an injection
// nobody confirmed is a spent attempt, and the startup replay gate reads it.
// The idempotency POST needs no row id: a window opened before the durable id
// was assigned still spends the row's attempt.
func (h *HubServer) recordRelayAttempt(pending relayPending) {
	if h.handoffkeep == nil || pending.kind == "" {
		return
	}
	h.bumpRelayEventAttempts(pending.kind, pending.event, reportRelayRoute{Machine: pending.machine, Pane: pending.pane})
}

// persistRelayEvent returns the handoffkeep row id. A hub without
// --handoffkeep-env returns (0, true) and behaves exactly as it did before R20.
// 201 (new row) and 200 (the existing row for this idempotency key) are both
// success, so a resend is acknowledged exactly like a first send.
func (h *HubServer) persistRelayEvent(kind string, event hubJobEventPayload, route reportRelayRoute) (int64, bool) {
	stored, _, persisted := h.persistRelayEventRecord(context.Background(), kind, event, route)
	return stored.ID, persisted
}

// persistRelayEventRecord returns handoffkeep's own row and reply status
// alongside the id, because the id alone cannot tell a first write from a row
// the parent pane already received. The ctx belongs to the caller: ordinary
// relays pass context.Background and are untouched by hub Close; the inbox
// digest flush passes the close context it is required to answer.
func (h *HubServer) persistRelayEventRecord(ctx context.Context, kind string, event hubJobEventPayload, route reportRelayRoute) (handoffkeepRelayEvent, int, bool) {
	if h.handoffkeep == nil {
		return handoffkeepRelayEvent{}, 0, true
	}
	stored, status, err := h.handoffkeep.appendEvent(ctx, h.relayEventRequest(kind, event, route))
	if err != nil {
		attrs := []any{"job", event.JobID, "kind", kind, "status", status}
		if ctx.Err() != nil {
			attrs = append(attrs, "error_class", hubHKReadErrorClass(ctx.Err()))
		}
		h.logger.Warn("relay event was not persisted", attrs...)
		return handoffkeepRelayEvent{}, status, false
	}
	// owner_lane is not part of handoffkeep's idempotency key, so a duplicate
	// key raised by another lane returns that lane's row. Routing stays as this
	// hub decided it; the divergence is only worth one line of operator signal.
	if status == http.StatusOK && stored.OwnerLane != event.OwnerLane {
		h.logger.Warn("persisted relay event reports a different owner lane", "job", event.JobID, "kind", kind, "sent", event.OwnerLane, "stored", stored.OwnerLane)
	}
	// event_id is not part of the job.* idempotency key either, so a new round
	// folds into the first round's row. The folded row is still the durable
	// receipt this event is acknowledged by, but the mismatch is how a dropped
	// notification would otherwise hide.
	if status == http.StatusOK && stored.EventID != event.EventID {
		h.logger.Warn("relay event folded into a different event's durable row", "job", event.JobID, "kind", kind, "sent", event.EventID, "stored", stored.EventID)
	}
	return stored, status, true
}

// markRelayEventDelivered closes the loop on a node's relay.delivered. A
// failure here is operator signal only; it must never stall the relay path.
// It reports whether delivered_at was written (or there is no durable row).
func (h *HubServer) markRelayEventDelivered(pending relayPending) bool {
	return h.markRelayEventDeliveredContext(context.Background(), pending)
}

func (h *HubServer) markRelayEventDeliveredContext(ctx context.Context, pending relayPending) bool {
	// One INFO line per proven delivery, so a delivery can be confirmed from
	// the hub journal without reading its database. Ids only, never text.
	h.logger.Info("relay delivered", "route", "ack", "kind", pending.kind, "lane", pending.event.OwnerLane, "event_id", pending.event.EventID, "job", pending.event.JobID, "machine", pending.machine, "pane", pending.pane)
	if h.inbox != nil && pending.kind != "" {
		if err := h.inbox.store.surfaceInboxSummary(relayEventDedupeKey(pending.kind, pending.event), h.now().UTC()); err != nil {
			h.logger.Warn("inbox summary surfacing was not recorded", "kind", pending.kind)
		}
		if err := h.inbox.store.recordDelivery(relayEventDedupeKey(pending.kind, pending.event), pending.machine, pending.pane, h.now().UTC()); err != nil {
			h.logger.Warn("inbox delivery confirmation was not recorded", "kind", pending.kind)
		}
	}
	if pending.eventID == 0 && pending.kind != "" {
		// #989: an inject that left before its durable id was assigned still
		// owns the row it was persisted as. The dedupe maps keep that binding
		// until this acknowledgement retires it, so the ack can still name
		// the row the node never saw numbered.
		key := relayEventDedupeKey(pending.kind, pending.event)
		h.mu.Lock()
		pending.eventID = h.lanePersisted[key]
		if pending.eventID == 0 {
			pending.eventID = h.relayDedupe[key]
		}
		h.mu.Unlock()
	}
	// Cleanup belongs to the successful relay.delivered acknowledgement, not
	// to handoffkeep. Pre-R20 deployments still need bounded local state.
	h.mu.Lock()
	h.relayControl.forgetRelayTimeout(pending.event.JobID)
	if pending.kind == "lane.event" {
		h.forgetLanePersistedLocked(relayEventDedupeKey("lane.event", pending.event))
	}
	h.mu.Unlock()
	if h.handoffkeep == nil {
		h.observeRelayDelivered(pending)
		return true
	}
	if pending.eventID == 0 {
		// A bare pre-R20 pending has no row to name. For every persisted kind
		// the maps above should have answered; when they cannot, say so
		// instead of letting the row stay undelivered silently.
		if pending.kind != "" {
			h.logger.Warn("relay delivery acknowledged but the durable row could not be named", "job", pending.event.JobID, "kind", pending.kind, "machine", pending.machine, "pane", pending.pane)
			return false
		}
		h.observeRelayDelivered(pending)
		return true
	}
	if err := h.handoffkeep.markDelivered(ctx, pending.eventID, pending.machine, pending.pane); err != nil {
		attrs := []any{"event_id", pending.eventID, "machine", pending.machine}
		if ctx.Err() != nil {
			attrs = append(attrs, "error_class", hubHKReadErrorClass(ctx.Err()))
		}
		h.logger.Warn("relay delivery was not recorded", attrs...)
		return false
	}
	h.noteIncidentDelivery(ctx, pending.eventID)
	h.observeRelayDelivered(pending)
	return true
}

// recordLateRelayDelivery records a relay.delivered that no longer matches an
// ack window (#650). The window is memory only: a relay.unconfirmed consumes
// it before the node's retry lands, an expiry drops it, and a hub restart
// loses all of them. Discarding the ack in those cases left delivered_at NULL
// on rows the pane had already shown, and every restart replayed them. The
// row itself is the authority for whether this node may close it: the ack
// must name the row (by durable id, or by the lane.event transport id its
// job_id echoes) and arrive from a machine the row was ever routed to — the
// pane a node reports is where the inject actually landed, and a lane
// re-pointed between forward and ack must not strand the row (#989). Every
// rejection leaves a WARN naming the reason.
func (h *HubServer) recordLateRelayDelivery(machineID string, ack relayAckPayload) bool {
	return h.recordLateRelayDeliveryContext(context.Background(), machineID, ack)
}

func (h *HubServer) recordLateRelayDeliveryContext(ctx context.Context, machineID string, ack relayAckPayload) bool {
	if h.handoffkeep == nil {
		return false
	}
	var record handoffkeepRelayEvent
	var found bool
	if ack.OriginalEventID >= 1 {
		var err error
		record, found, err = h.handoffkeep.relayEvent(ctx, ack.OriginalEventID)
		if err != nil {
			h.logger.Warn("late relay delivery could not be checked", "event_id", ack.OriginalEventID, "machine", machineID, "error_class", hubHKReadErrorClass(err))
			return false
		}
		if !found {
			h.logger.Warn("relay delivery ack named an unknown durable row", "event_id", ack.OriginalEventID, "job", ack.JobID, "machine", machineID, "pane", ack.Pane)
			return false
		}
	} else {
		// The inject left before its durable id was known, so the ack's
		// original_event_id is empty. For lane.event rows the transport id
		// still names exactly one row; other kinds cannot be bound to a row
		// from an id-less ack at all. The transport id always carries the
		// lane-event- prefix, so any other job_id can never match a row —
		// and the full-history scan must never run for one inside the
		// socket read loop.
		if !strings.HasPrefix(ack.JobID, "lane-event-") {
			h.logger.Warn("relay delivery ack resolved to no durable row", "job", ack.JobID, "machine", machineID, "pane", ack.Pane)
			return false
		}
		var err error
		record, found, err = h.relayEventByTransportID(ctx, ack.JobID)
		if err != nil {
			h.logger.Warn("late relay delivery could not be resolved", "job", ack.JobID, "machine", machineID)
			return false
		}
		if !found {
			h.logger.Warn("relay delivery ack resolved to no durable row", "job", ack.JobID, "machine", machineID, "pane", ack.Pane)
			return false
		}
	}
	event := relayEventFromRecord(record)
	if ack.JobID != event.JobID && ack.JobID != record.JobID {
		// The ack claims a different event than the row stores. For lane.event
		// rows the transport id is the (lane, event_id) binding — accepting it
		// is what lets a re-pointed lane still close its own row.
		h.logger.Warn("relay delivery ack job mismatch", "event_id", record.ID, "ack_job", ack.JobID, "row_job", record.JobID, "machine", machineID, "pane", ack.Pane)
		return false
	}
	route, _, _ := h.resolveRelayRoute(record.Kind, event)
	// Only the machine is an entitlement. The pane the node delivered to is
	// where its inject named at the time; the row's stored pane is the first
	// route's and is never updated, and the current route may have moved
	// again. A pane difference alone must not drop the ack.
	if record.Machine != machineID && (route.Sink || route.Machine != machineID) {
		h.logger.Warn("relay delivery ack from a machine the row was not routed to", "event_id", record.ID, "ack_machine", machineID, "row_machine", record.Machine, "route_machine", route.Machine, "ack_pane", ack.Pane)
		return false
	}
	if record.DeliveredAt != "" {
		return true
	}
	// Only a durable write accepts the ack: a rejected one leaves the row
	// undelivered, and broadcasting it as delivered would hide that.
	return h.markRelayEventDeliveredContext(ctx, relayPending{machine: machineID, pane: ack.Pane, eventID: record.ID, kind: record.Kind, event: event})
}

// relayEventByTransportID resolves a lane.event row for an ack that carries
// no durable row id: the row's stored job_id is the transport id the inject
// echoed back.
func (h *HubServer) relayEventByTransportID(ctx context.Context, jobID string) (handoffkeepRelayEvent, bool, error) {
	var afterID int64
	for {
		pageStart := afterID
		records, err := h.handoffkeep.listRelayEvents(ctx, "lane.event", afterID, handoffkeepReplayLimit)
		if err != nil {
			return handoffkeepRelayEvent{}, false, err
		}
		for _, record := range records {
			if record.JobID == jobID || laneEventTransportID(record.OwnerLane, record.EventID) == jobID {
				return record, true, nil
			}
			if record.ID > afterID {
				afterID = record.ID
			}
		}
		if len(records) < handoffkeepReplayLimit {
			return handoffkeepRelayEvent{}, false, nil
		}
		if afterID <= pageStart {
			// A stalled cursor is a failed read, not a clean not-found: callers
			// retry on an error, and would treat found=false as "no such row".
			return handoffkeepRelayEvent{}, false, errors.New("handoffkeep relay event cursor did not advance")
		}
	}
}

// relayEventFromRecord rebuilds the relay payload a durable row stands for.
func relayEventFromRecord(record handoffkeepRelayEvent) hubJobEventPayload {
	event := hubJobEventPayload{
		JobID: record.JobID, Epoch: uint64(record.Epoch), OwnerLane: record.OwnerLane,
		ReportPath: record.ReportPath, ReportLastLine: record.ReportLastLine,
		Question: record.Question, PR: record.PR, Head: record.Head, Reason: record.Reason, PaneID: record.PaneID, EventID: record.EventID, Text: record.Text,
	}
	if record.Kind == "lane.event" {
		event.JobID = laneEventTransportID(record.OwnerLane, record.EventID)
	}
	return event
}

const (
	// relayReplayMaxAge matches the node outbox's default bound
	// (defaultRelayOutboxMaxAge): a node stops offering an event after a day,
	// and the hub stops re-injecting one after the same day.
	relayReplayMaxAge = defaultRelayOutboxMaxAge
	// idleWakeReplayMaxAge bounds an idle-wake replay. It reports one pane
	// state at one instant; half an hour later the owner has to look at the
	// pane anyway, and a replayed wake reads as a new transition (#650).
	idleWakeReplayMaxAge = 30 * time.Minute
	// relayReplayRetiredMachine and the pane prefix below are the
	// delivered_to handoffkeep keeps for a retired row, so the audit record
	// names why it was closed without reaching a pane.
	relayReplayRetiredMachine = "hub"
	relayReplayRetiredPane    = "replay-retired:"
	// relayLaneStallAge is the age at which an undelivered relay row on a lane
	// with active work counts as a lane stall. Half an hour matches the
	// idle-wake replay bound: past it, a queued row is a delivery gap the
	// operator should see, not in-flight work.
	relayLaneStallAge = 30 * time.Minute
	// relayReplaySourceStartup / relayReplaySourceHello name the two triggers
	// that re-inject a durable row: the once-at-startup replay and the replay
	// a node hello runs.
	relayReplaySourceStartup = "startup"
	relayReplaySourceHello   = "hello"
)

// relayReplayRetireReason is the replay gate for rows that must not reach a
// pane after a restart or node hello (#650), or "" when the row may replay.
// An idle-wake is retired when its subject pane is no lane's pane any more
// (the lane was removed, or moved to another pane) or it is older than
// idleWakeReplayMaxAge; any other row when it is older than relayReplayMaxAge.
// A lanes file that cannot be read proves nothing about lanes, so it never
// retires a row on lane grounds.
func (h *HubServer) relayReplayRetireReason(record handoffkeepRelayEvent) string {
	return h.relayReplayRetireReasonAged(record, true)
}

// relayReplayRetireReasonAged is relayReplayRetireReason with the receipt-age
// gate optional. The idle re-delivery of a working_wait_expired row turns it
// off (hk 3411): such a row was held on its node for up to relay.cmd_hold_max,
// so its receipt says nothing about its age, and the hub bounds it by the
// time of the drop instead (hub_relay_idle_redelivery.go).
func (h *HubServer) relayReplayRetireReasonAged(record handoffkeepRelayEvent, receiptAge bool) string {
	now := h.now().UTC()
	if record.Kind == "lane.event" {
		if wake, ok := decodeIdleWakeRelayText(record.Text); ok {
			if routes, err := loadReportRelayRoutesResult(h.reportRelayPath); err == nil && routes != nil && !idleWakePaneHasLane(routes, wake.Pane) {
				return "lane_gone"
			}
			if now.Sub(wake.ChangedAt) > idleWakeReplayMaxAge {
				return "stale"
			}
			return ""
		}
	}
	if !receiptAge {
		return ""
	}
	if received, err := time.Parse(time.RFC3339Nano, record.ReceivedAt); err == nil && now.Sub(received) > relayReplayMaxAge {
		return "stale"
	}
	return ""
}

func idleWakePaneHasLane(routes map[string]reportRelayRoute, pane string) bool {
	for _, route := range routes {
		if !route.Sink && route.Pane == pane {
			return true
		}
	}
	return false
}

type idleWakeRelayText struct {
	Pane      string
	ChangedAt time.Time
}

// decodeIdleWakeRelayText reads the subject of the text idleWakeRouteText
// wrote. Anything else is not an idle-wake and keeps the general gate.
func decodeIdleWakeRelayText(text string) (idleWakeRelayText, bool) {
	var wake struct {
		Kind      string `json:"kind"`
		Pane      string `json:"pane"`
		ChangedAt string `json:"changed_at"`
	}
	if json.Unmarshal([]byte(text), &wake) != nil || wake.Kind != "idle-wake" || !validIdleWakePane(wake.Pane) {
		return idleWakeRelayText{}, false
	}
	changedAt, ok := canonicalIdleWakeTime(wake.ChangedAt)
	if !ok {
		return idleWakeRelayText{}, false
	}
	return idleWakeRelayText{Pane: wake.Pane, ChangedAt: changedAt}, true
}

// relayReplayRetiredMarker is the delivered_to prefix retireRelayReplay
// writes. Current handoffkeep sets delivered_at and delivered_to together, so
// a retired row leaves the undelivered listing and this prefix is never seen
// there — the check stays as a guard for any server whose retire write the
// listing does not observe (#658).
const relayReplayRetiredMarker = relayReplayRetiredMachine + "/" + relayReplayRetiredPane

// retireRelayReplay closes a row the replay gate refused, so no later restart
// lists it again, and puts the reason on the operator feed. It reports whether
// this call made the retire durable: false means the row is still undelivered,
// whether another retire claimed it or the write failed, and a caller that
// needs the retire retries it.
func (h *HubServer) retireRelayReplay(record handoffkeepRelayEvent, reason string) bool {
	if h.handoffkeep == nil || record.ID < 1 {
		return false
	}
	if !h.claimReplayRetire(record.ID) {
		h.logger.Debug("relay replay row already retired", "event_id", record.ID, "lane", record.OwnerLane, "delivered_to", record.DeliveredTo)
		return false
	}
	// The daily stale-replay notice row (hk 6924) is kept before the row is
	// closed. It is idempotent on the row id, so a retry after a failed close
	// repeats it harmlessly, and a failure here leaves the row undelivered for a
	// later replay instead of losing it.
	if !h.noteStaleReplayRetire(record, reason) {
		h.releaseReplayRetire(record.ID)
		return false
	}
	if err := h.handoffkeep.markDelivered(context.Background(), record.ID, relayReplayRetiredMachine, relayReplayRetiredPane+reason); err != nil {
		h.releaseReplayRetire(record.ID)
		h.logger.Warn("retired relay replay was not recorded", "event_id", record.ID, "reason", reason)
		return false
	}
	h.logger.Info("relay replay retired", "event_id", record.ID, "kind", record.Kind, "lane", record.OwnerLane, "reason", reason)
	payload, _ := json.Marshal(struct {
		EventID  int64  `json:"event_id"`
		Kind     string `json:"kind"`
		Lane     string `json:"lane"`
		SourceID string `json:"source_event_id,omitempty"`
		Reason   string `json:"reason"`
	}{EventID: record.ID, Kind: record.Kind, Lane: record.OwnerLane, SourceID: record.EventID, Reason: reason})
	h.broadcast(hubEvent{Kind: "relay.replay_retired", Payload: payload, Received: h.now().UTC()})
	return true
}

// replayUndeliveredRelayEvents re-routes what handoffkeep still holds as
// undelivered. It runs once at startup and never re-persists: the row exists.
func (h *HubServer) replayUndeliveredRelayEvents(ctx context.Context) {
	if h.handoffkeep == nil {
		return
	}
	h.replayUndeliveredRelayRows(ctx, "", relayReplaySourceStartup, "undelivered relay events could not be read at startup")
}

// replayUndeliveredLaneEvents runs after a node hello. A lanes.json edit has
// no daemon restart signal of its own, so the next destination registration is
// the safe retry trigger. The ordinary delivered_at and attempts gates remain
// centralized in replayRelayEvent.
func (h *HubServer) replayUndeliveredLaneEvents(ctx context.Context) {
	if h.handoffkeep == nil {
		return
	}
	h.replayUndeliveredRelayRows(ctx, "lane.event", relayReplaySourceHello, "undelivered lane events could not be read after node registration")
}

// replayUndeliveredRelayRows is the shared listing walk for the startup and
// hello replays. Store-backed hubs convert legacy markers into obligations
// before their origins can fall through to ordinary replay.
func (h *HubServer) replayUndeliveredRelayRows(ctx context.Context, kind, source, warnText string) {
	h.replayMu.RLock()
	defer h.replayMu.RUnlock()
	marks, digestMarks, err := h.unconfirmedMarkOrigins(ctx)
	if err != nil {
		h.logger.Warn("undelivered unconfirmed marks could not be read", "source", source)
		return
	}
	// A lane.event row that passes every gate waits in gap until the walk has
	// seen the whole backlog: a lane over the threshold gets one summary line
	// instead of a replay of each row (hk 2777).
	gap := newReplayGap()
	defer h.flushReplayGaps(ctx, gap, source)
	var afterID int64
	for {
		pageStart := afterID
		records, err := h.handoffkeep.listUndelivered(ctx, "", kind, afterID, handoffkeepReplayLimit)
		if err != nil {
			h.logger.Warn(warnText)
			return
		}
		for _, record := range records {
			if h.replayAwaitsAppliedReport(record) {
				if record.ID > afterID {
					afterID = record.ID
				}
				continue
			}
			switch {
			case isUnconfirmedMarkRecord(record):
				if h.inbox == nil {
					h.settleUnconfirmedMarker(ctx, record)
				}
			case marks[record.ID]:
				if h.inbox == nil {
					h.replayLegacyUnconfirmed(ctx, record, source, digestMarks[record.ID])
				} else {
					_, heldForIdle := h.relayRetryOwner(relayEventDedupeKey(record.Kind, relayEventFromRecord(record)), record.ID)
					if reason := h.relayReplayRetireReasonAged(record, !heldForIdle); reason != "" && !h.replayDefersUnconfirmedBatch(record) {
						h.retireRelayReplay(record, reason)
					}
				}
			default:
				h.replayRelayEventCollecting(record, source, gap)
			}
			if record.ID > afterID {
				afterID = record.ID
			}
		}
		if len(records) < handoffkeepReplayLimit {
			return
		}
		if afterID <= pageStart {
			h.logger.Warn("undelivered relay replay cursor did not advance", "after_id", pageStart)
			return
		}
	}
}

func (h *HubServer) replayRelayEvent(record handoffkeepRelayEvent, source string) {
	h.replayRelayEventCollecting(record, source, nil)
}

// replayRelayEventCollecting is replayRelayEvent with an optional gap
// collector: a lane.event row that passed every gate is handed to it, not
// injected, and the caller decides once the walk has counted the lane's
// backlog (flushReplayGaps). A nil collector injects at once.
func (h *HubServer) replayRelayEventCollecting(record handoffkeepRelayEvent, source string, gap *replayGap) {
	if h.retireLegacyChatReplay(record) {
		return
	}
	event := relayEventFromRecord(record)
	if record.Kind == "lane.event" {
		event = h.withLaneInboxID(event)
	}
	managed, heldForIdle := h.relayRetryOwner(relayEventDedupeKey(record.Kind, event), record.ID)
	if managed && h.replayDefersUnconfirmedBatch(record) {
		return
	}
	if h.replayInboxAged(record, !heldForIdle) {
		return
	}
	if event.OwnerLane == "" || event.JobID == "" {
		return
	}
	// The query asks for undelivered rows, but the gate is the hub's own: a
	// row that has been delivered, or has already spent its attempts, is the
	// difference between a replay and a re-injection storm on every restart.
	if record.DeliveredAt != "" {
		return
	}
	if strings.HasPrefix(record.DeliveredTo, relayReplayRetiredMarker) {
		return
	}
	if reason := h.relayReplayRetireReasonAged(record, !heldForIdle); reason != "" {
		h.retireRelayReplay(record, reason)
		return
	}
	if managed {
		return
	}
	if record.Attempts >= relayReplayMaxAttempts {
		h.broadcastRelayReplayExhausted(record)
		return
	}
	key := relayEventDedupeKey(record.Kind, event)
	if record.Kind == "lane.event" {
		h.rememberLanePersisted(key, record.ID)
		h.rememberLaneEventSHA(key, record.Text)
	}
	h.mu.Lock()
	if _, exists := h.relayDedupe[key]; exists {
		h.mu.Unlock()
		return
	}
	h.relayDedupe[key] = record.ID
	h.mu.Unlock()
	route, agent, routed := h.resolveRelayRoute(record.Kind, event)
	if !routed {
		h.forgetRelayEvent(key)
		h.announceUnroutedReplay(record.ID, event)
		return
	}
	if record.Kind == "lane.event" && route.Sink {
		// A failed sink delivery mark leaves an observable undelivered row, but
		// its later replay must never reinterpret the sink as a pane target.
		h.forgetRelayEvent(key)
		h.announceUnroutedReplay(record.ID, event)
		return
	}
	if record.Kind == "lane.event" {
		if h.refuseInboxOnlyBody("lane.event", event, record.ID, key) {
			return
		}
		if gap != nil {
			gap.add(replayCandidate{record: record, key: key, event: event, route: route, agent: agent})
			return
		}
		h.injectReplayedLaneEvent(replayCandidate{record: record, key: key, event: event, route: route, agent: agent}, source)
		return
	}
	if !h.injectRelayEvent(record.Kind, event, route, agent, nil, record.ID, key) {
		return
	}
	h.recordRelayReplayAttempt(record, event, route, source)
}

// injectReplayedLaneEvent queues one replayed lane.event row to its pane and
// spends the replay attempt.
func (h *HubServer) injectReplayedLaneEvent(c replayCandidate, source string) {
	h.registerRelayAckEvent("lane.event", c.event, c.route.Machine, c.route.Pane, c.record.ID)
	if !c.agent.queueRelay(h.inboxRelayDirective("lane.event", c.event, c.route, c.record.ID)) {
		h.forgetRelayEvent(c.key)
		h.forgetRelayAckEvent(c.record.ID, c.event.JobID)
		h.broadcastRelayUnrouted(c.event)
		return
	}
	h.armRelayAckEvent(c.record.ID, c.event.JobID)
	if c.route.jobRecord {
		h.logger.Info("relay delivered", "route", "job-record", "lane", c.event.OwnerLane, "event_id", c.event.EventID)
	}
	h.recordRelayReplayAttempt(c.record, c.event, c.route, source)
}

// recordRelayReplayAttempt is the tail every replayed row shares.
func (h *HubServer) recordRelayReplayAttempt(record handoffkeepRelayEvent, event hubJobEventPayload, route reportRelayRoute, source string) {
	// The replay just spent an attempt. Recording it is what makes the
	// attempts gate converge instead of replaying the same row after every
	// restart.
	attempts, recorded := h.bumpRelayEventAttempts(record.Kind, event, route)
	if !recorded {
		attempts = record.Attempts + 1
	}
	h.broadcastRelayReplayInjected(record, route, attempts, source)
}

// broadcastRelayReplayInjected announces a re-injection the replay actually
// queued — after the retire/exhausted/dedupe/route gates, never before them.
// The feed already names every refusal shape; a successful replay was the one
// silent path, so a restart could first-deliver rows nobody saw waiting.
func (h *HubServer) broadcastRelayReplayInjected(record handoffkeepRelayEvent, route reportRelayRoute, attempts int, source string) {
	h.logger.Info("relay replay injected", "event_id", record.ID, "kind", record.Kind, "lane", record.OwnerLane, "machine", route.Machine, "pane", route.Pane, "attempts", attempts, "source", source)
	payload, _ := json.Marshal(struct {
		EventID    int64  `json:"event_id"`
		Kind       string `json:"kind"`
		Lane       string `json:"lane"`
		Machine    string `json:"machine"`
		Pane       string `json:"pane"`
		Attempts   int    `json:"attempts"`
		ReceivedAt string `json:"received_at"`
		Source     string `json:"source"`
	}{EventID: record.ID, Kind: record.Kind, Lane: record.OwnerLane, Machine: route.Machine, Pane: route.Pane, Attempts: attempts, ReceivedAt: record.ReceivedAt, Source: source})
	h.broadcast(hubEvent{Kind: "relay.replay_injected", Payload: payload, Received: h.now().UTC()})
}
