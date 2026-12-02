package panewire

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"
)

// A node's STATUS carries its own health record, and CONFIRM is honoured only
// when it echoes exactly that record: the hub can confirm what the node
// observed, never invent it.
func TestReleaseNodeConfirmsOnlyItsOwnHealthRecord(t *testing.T) {
	store, intent, clock := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.Until = releaseTrial, clock.at.Add(time.Minute)
	intent.Events = []releaseActivationEvent{{Kind: "node.release.trial_started", At: clock.at}}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, store.root))
	client := &HubClient{machineID: intent.Grant.Order.Machine, now: clock.now}
	run := func(args releaseCommandArgs) releaseCommandResult {
		t.Helper()
		args.Permit = intent.Grant
		got, code := client.runReleaseCommand(t.Context(), args)
		result, ok := got.(releaseCommandResult)
		if !ok || code != "" {
			t.Fatalf("%s = %+v (%s)", args.Action, got, code)
		}
		return result
	}
	if got := run(releaseCommandArgs{Action: releaseCommandStatus}); got.Health != nil || got.State != "trial" {
		t.Fatalf("STATUS before any observation = %+v", got)
	}
	record := releaseServiceHealthRecord{Grant: intent.Grant, Version: intent.Grant.Order.Release, HealthID: releaseArtifactTestDigest([]byte("processes"))}
	if err := writeArtifactRecord(filepath.Join(store.releaseDir(), releaseHealthFile), record); err != nil {
		t.Fatal(err)
	}
	if got := run(releaseCommandArgs{Action: releaseCommandStatus}); got.Health == nil || *got.Health != record {
		t.Fatalf("STATUS did not report the node's health record: %+v", got)
	}
	confirmed := func() bool { return store.readReleaseHealth(releaseConfirmFile) != nil }
	for name, args := range map[string]releaseCommandArgs{
		"another process set": {Action: releaseCommandConfirm, Version: record.Version, HealthID: releaseArtifactTestDigest([]byte("others"))},
		"another version":     {Action: releaseCommandConfirm, Version: intent.Grant.Incumbent, HealthID: record.HealthID},
	} {
		run(args)
		if confirmed() {
			t.Fatalf("confirmed %s", name)
		}
	}
	run(releaseCommandArgs{Action: releaseCommandConfirm, Version: record.Version, HealthID: record.HealthID})
	if saved := store.readReleaseHealth(releaseConfirmFile); saved == nil || *saved != record {
		t.Fatalf("matching confirmation not saved: %+v", saved)
	}
}

func TestReleaseCommandRejectsMalformedConfirmations(t *testing.T) {
	p := testReleaseActivationPermit("node-a", "attempt-a")
	digest := releaseArtifactTestDigest([]byte("processes"))
	for name, args := range map[string]releaseCommandArgs{
		"prepare with a version":      {Action: releaseCommandPrepare, Permit: p, Version: p.Order.Release},
		"status with a health id":     {Action: releaseCommandStatus, Permit: p, HealthID: digest},
		"confirm without a health id": {Action: releaseCommandConfirm, Permit: p, Version: p.Order.Release},
		"confirm for a foreign build": {Action: releaseCommandConfirm, Permit: p, Version: "v9.9.9", HealthID: digest},
		"confirm with a short digest": {Action: releaseCommandConfirm, Permit: p, Version: p.Order.Release, HealthID: "abc"},
		"confirm of the incumbent":    {Action: releaseCommandConfirm, Permit: p, Version: p.Incumbent, HealthID: digest},
		"confirm of the release":      {Action: releaseCommandConfirm, Permit: p, Version: p.Order.Release, HealthID: digest},
	} {
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		_, ok := parseReleaseCommandArgs(raw)
		want := name == "confirm of the incumbent" || name == "confirm of the release"
		if ok != want {
			t.Errorf("%s: accepted=%t, want %t", name, ok, want)
		}
	}
}
