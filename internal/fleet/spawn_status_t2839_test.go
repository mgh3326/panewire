package fleet

import (
	"strings"
	"testing"
)

const statusTestOperation = "00000000-0000-4000-8000-000000000001"

// The hub coordinator has no local seat, so every candidate refusing must not
// read as "enable local spawns", and the refusal must say who was asked.
func TestPlacementExhaustionNamesTriedHosts(t *testing.T) {
	p := &placePlan{candidates: []placeCandidate{{name: "node-a", outcome: "hub_cwd_unmapped"}, {name: "node-b", outcome: "hub_cwd_unmapped"}, {name: "node-c"}}}
	got := p.triedNotes()
	if got != " (tried: node-a hub_cwd_unmapped; node-b hub_cwd_unmapped)" {
		t.Fatalf("notes=%q", got)
	}
	hint := spawnRefusalFix(fail(exitLocalDisabled, "local spawns are disabled on this host; no remote candidate completed%s", got))
	// Both causes stay named: a node refusal or a client with local.spawn off.
	if strings.Contains(hint, "Pass -p") || !strings.Contains(hint, "local.spawn") || !strings.Contains(hint, "spawn.json") {
		t.Fatalf("hint=%q", hint)
	}
}
