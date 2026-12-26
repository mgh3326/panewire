package panewire

// The node's side of Claude's account-choice screens (hk 11019): nothing is
// typed or pressed in a pane that shows one. Contract:
// docs/relay-harness-delivery.md, "The account choice".

import (
	"strings"

	"github.com/mgh3326/panewire/internal/claudeaccount"
)

// relayAccountPromptEvidence is the evidence of an inject refused before
// anything was typed because the pane shows the account choice or its notice.
const relayAccountPromptEvidence = "presend:account_prompt"

// accountPromptShown reports whether a claude pane's visible screen shows the
// account choice or its notice.
func accountPromptShown(harness, visible string) bool {
	return claudeOrUnknownHarness(harness) && claudeaccount.PromptShown(visible)
}

// claudeOrUnknownHarness reports whether a pane is judged by claude's screens.
// A pane whose harness could not be read is: it may be a claude pane.
func claudeOrUnknownHarness(harness string) bool {
	return harness == "" || strings.EqualFold(harness, "claude")
}
