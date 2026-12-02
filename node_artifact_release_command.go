package panewire

import (
	"context"
	"encoding/json"
	"path/filepath"
)

type releaseCommandAction string

const (
	releaseCommandPrepare releaseCommandAction = "prepare"
	releaseCommandGrant   releaseCommandAction = "grant"
	releaseCommandStatus  releaseCommandAction = "status"
	releaseCommandConfirm releaseCommandAction = "confirm"
)

type releaseCommandArgs struct {
	Action   releaseCommandAction `json:"action"`
	Permit   ActivationPermit     `json:"permit"`
	Version  string               `json:"version,omitempty"`
	HealthID string               `json:"health_id,omitempty"`
}

type releaseCommandResult struct {
	Receipt releasePermitReceipt        `json:"receipt"`
	State   string                      `json:"state"`
	Health  *releaseServiceHealthRecord `json:"health,omitempty"`
	Events  []releasePermitReceipt      `json:"events,omitempty"`
}

func parseReleaseCommandArgs(raw json.RawMessage) (releaseCommandArgs, bool) {
	var args releaseCommandArgs
	if len(raw) > nodeCommandMaxArgsBytes || !decodeNodeCommandStrict(raw, &args) || !args.Permit.valid() {
		return args, false
	}
	switch args.Action {
	case releaseCommandPrepare, releaseCommandGrant, releaseCommandStatus:
		return args, args.Version == "" && args.HealthID == ""
	case releaseCommandConfirm:
		return args, (args.Version == args.Permit.Incumbent || args.Version == args.Permit.Order.Release) && releaseDigestPattern.MatchString(args.HealthID)
	default:
		return args, false
	}
}

func parseReleaseCommandResult(raw json.RawMessage) (releaseCommandResult, bool) {
	var result releaseCommandResult
	if !decodeNodeCommandStrict(raw, &result) || !result.Receipt.Order.valid() ||
		!validHubRequestID(result.Receipt.GrantSession) || !validHubRequestID(result.Receipt.EventID) || len(result.Events) > 8 {
		return result, false
	}
	for i, event := range result.Events {
		if event.Order != result.Receipt.Order || event.GrantSession != result.Receipt.GrantSession ||
			event.Sealed || !releaseIntermediateKind(event.Event) || event.EventID != releaseEventID(event.Order.Attempt, i+1) ||
			event.Reason != releaseEventReason(event.Event) {
			return result, false
		}
	}
	if h := result.Health; h != nil && (h.Grant.Order != result.Receipt.Order || h.Grant.Session != result.Receipt.GrantSession ||
		!releaseDigestPattern.MatchString(h.HealthID)) {
		return result, false
	}
	switch result.State {
	case "refused", "deferred", "preparing", "prepared", "armed", "trial", "rollback", "rollback_local", "terminal", "recovery_blocked":
		return result, true
	default:
		return result, false
	}
}

func releaseIntermediateKind(kind string) bool {
	switch kind {
	case "node.release.reviewer_wait_elapsed", "node.release.trial_started", "node.release.rollback_started",
		"node.release.deferred", "node.release.recovery_blocked":
		return true
	}
	return false
}

func releasePublicNodeCommand(op string) bool {
	return op != nodeCommandReleaseOrder && op != nodeCommandArtifactInstall
}

func (client *HubClient) releaseHelloCapabilities(base []string) []string {
	config, err := loadNodeReleaseEnrollment()
	if err != nil || config.Store == "" {
		return base
	}
	return append(append([]string(nil), base...), nodeReleaseCapability, nodeReleaseArmCapability)
}

func releaseWireResult(permit ActivationPermit, state, event, version string, sequence int, sealed bool) releaseCommandResult {
	id := releaseEventID(permit.Order.Attempt, sequence)
	if sequence == 0 && !sealed && event == "node.release.recovery_blocked" {
		// A live observation can recur before the node seals a zero-sequence
		// outcome. It must not reserve the durable outcome's ID.
		id += "-observation"
	}
	return releaseCommandResult{State: state, Receipt: releasePermitReceipt{
		Order: permit.Order, GrantSession: permit.Session, Event: event, Version: version,
		EventID: id, Sealed: sealed, Reason: releaseEventReason(event),
	}}
}

func releaseEventReason(event string) string {
	switch event {
	case "node.release.refused":
		return "activation or candidate ineligible"
	case "node.release.deferred":
		return "a required gate or authenticated receipt is pending"
	case "node.release.current":
		return "running executable already matches the admitted release"
	case "node.release.reviewer_wait_elapsed":
		return "reviewers still active at the bounded wait"
	case "node.release.trial_started":
		return "verified target selected for trial"
	case "node.release.installed":
		return "target passed local and authenticated health checks"
	case "node.release.rollback_started":
		return "target health could not be established in trial"
	case "node.release.rolled_back":
		return "predecessor passed local and authenticated health checks"
	case "node.release.recovery_blocked":
		return "executable or health evidence is uncertain"
	default:
		return ""
	}
}

func (client *HubClient) runReleaseCommand(ctx context.Context, args releaseCommandArgs) (any, string) {
	permit := args.Permit
	if permit.Order.Machine != client.machineID {
		return releaseWireResult(permit, "refused", "node.release.refused", "", 0, false), ""
	}
	config, err := loadNodeReleaseEnrollment()
	if err != nil || config.Store == "" {
		return releaseWireResult(permit, "refused", "node.release.refused", "", 0, false), ""
	}
	store := &releaseArtifactStore{root: config.Store, now: client.nowUTC}
	if err := store.ensureReleaseDirectory(); err != nil {
		return releaseWireResult(permit, "recovery_blocked", "node.release.recovery_blocked", "", 0, false), ""
	}
	if intent, err := store.hostIntent(); err == nil && intent != nil && intent.Grant == permit {
		return client.handleKnownRelease(ctx, store, *intent, args), ""
	}
	if saved, err := loadReleaseOutcome(store, permit); saved != nil {
		return client.closeUnstartedRelease(ctx, store, permit), ""
	} else if err != nil {
		return releaseWireResult(permit, "recovery_blocked", "node.release.recovery_blocked", "", 0, false), ""
	}
	if args.Action == releaseCommandStatus {
		return client.closeUnstartedRelease(ctx, store, permit), ""
	}
	if !config.Accept {
		return releaseWireResult(permit, "refused", "node.release.refused", "", 0, false), ""
	}
	return client.handleNewRelease(ctx, config, args), ""
}

func releaseAttemptRecordPath(store *releaseArtifactStore, attempt string) string {
	return filepath.Join(store.releaseDir(), "outcomes", attempt+".json")
}

func (client *HubClient) handleKnownRelease(ctx context.Context, store *releaseArtifactStore, intent releaseHostIntent, args releaseCommandArgs) releaseCommandResult {
	switch {
	case intent.Phase == releaseTerminal || intent.Phase == releaseStaged && args.Action == releaseCommandStatus:
		return client.closeUnstartedRelease(ctx, store, intent.Grant)
	case intent.Phase == releaseStaged && args.Action == releaseCommandGrant:
		return client.grantStagedRelease(ctx, store, intent)
	case args.Action == releaseCommandConfirm:
		// The hub echoes the health record this node reported, after it saw
		// every roster node on a fresh session at that version. Only a record
		// equal to the node's own can be confirmed.
		expected := releaseServiceHealthRecord{Grant: intent.Grant, Version: args.Version, HealthID: args.HealthID}
		if health := store.readReleaseHealth(releaseHealthFile); health != nil && *health == expected {
			if err := writeArtifactRecord(filepath.Join(store.releaseDir(), releaseConfirmFile), expected); err != nil {
				return client.releaseIntentResult(intent)
			}
		}
	}
	result := client.releaseIntentResult(intent)
	if intent.Phase != releaseStaged && intent.Phase != releaseTerminal {
		if proof := store.readReleaseHealth(releaseHealthFile); proof != nil && proof.Grant == intent.Grant {
			result.Health = proof
		}
	}
	return result
}

func (client *HubClient) releaseIntentResult(intent releaseHostIntent) releaseCommandResult {
	var kind, version string
	if n := len(intent.Events); n > 0 {
		kind = intent.Events[n-1].Kind
		switch kind {
		case "node.release.installed":
			version = intent.Grant.Order.Release
		case "node.release.rolled_back":
			version = intent.PreviousTag
		}
	}
	state := string(intent.Phase)
	if intent.Phase == releaseStaged {
		state = "prepared"
	}
	result := releaseWireResult(intent.Grant, state, kind, version, len(intent.Events), intent.Phase == releaseTerminal)
	for i, event := range intent.Events {
		if i == len(intent.Events)-1 {
			break
		}
		result.Events = append(result.Events, releaseWireResult(intent.Grant, state, event.Kind, "", i+1, false).Receipt)
	}
	return result
}
