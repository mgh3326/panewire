package panewire

// The node's side of the screens only a person can clear: Claude's account
// choice (hk 11019) and agy's plan-limit dialog (hk 11936). Nothing is typed or
// pressed in a pane that shows one. Contract:
// docs/relay-harness-delivery.md, "The account choice".

import (
	"strings"

	"github.com/mgh3326/panewire/internal/claudeaccount"
)

// relayAccountPromptEvidence is the evidence of an inject refused before
// anything was typed because the pane shows the account choice or its notice.
const relayAccountPromptEvidence = "presend:account_prompt"

// relayAccountPromptAfterSendEvidence is an account choice met by a retry
// whose earlier attempt may have sent input: the text may be in the pane.
const relayAccountPromptAfterSendEvidence = "after_send:account_prompt"

// relayAgyQuotaDialogEvidence and relayAgyQuotaDialogAfterSendEvidence are the
// same two verdicts for agy's plan-limit dialog (hk 11940).
const (
	relayAgyQuotaDialogEvidence          = "presend:agy_quota_dialog"
	relayAgyQuotaDialogAfterSendEvidence = "after_send:agy_quota_dialog"
)

// relayDialogDropReason is the dropped reason of an inject refused at one of
// those screens with nothing typed, "" for any other evidence.
func relayDialogDropReason(evidence string) string {
	switch evidence {
	case relayAccountPromptEvidence:
		return relayDroppedAccountPrompt
	case relayAgyQuotaDialogEvidence:
		return relayDroppedAgyQuotaDialog
	case relayOmpDialogEvidence:
		return relayDroppedOmpDialog
	}
	return ""
}

// relayEvidenceAfterSend is evidence once an earlier attempt may have sent
// input: a refusal at one of those screens no longer says nothing was typed.
func relayEvidenceAfterSend(evidence string) string {
	switch evidence {
	case relayAccountPromptEvidence:
		return relayAccountPromptAfterSendEvidence
	case relayAgyQuotaDialogEvidence:
		return relayAgyQuotaDialogAfterSendEvidence
	}
	return evidence
}

// relayProvesUntyped reports whether the attempt that ended in result sent the
// pane neither text nor a key: a rejected send that types nothing, or a presend
// verdict that did not press Return for an earlier paste.
func relayProvesUntyped(result relayInjectResult) bool {
	if result.Outcome == relayInjectRetryable && promptRejectProvesUntyped(result.Harness) {
		return true
	}
	return strings.HasPrefix(result.Evidence, "presend:") && !strings.Contains(result.Evidence, "after_return:")
}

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
