package quotastop

import (
	"strings"
	"time"
)

// HerdrQuotaRule is the herdr agent-detection rule id that marks a pane as
// showing a usage limit. herdr 0.9.5 ships no such rule, so today Detect
// falls through to the classifier; the check is ready for when herdr adds it.
const HerdrQuotaRule = "quota_limit"

// Basis names the signal that recognised a stop. It is logged with the
// decision so a stop can be traced to the devin session's own record, to
// herdr, or to the screen text.
const (
	BasisStructured = "structured"
	BasisHerdr      = "herdr:" + HerdrQuotaRule
	BasisClassifier = "classifier"
)

// Detect recognises a usage-limit stop: a devin pane's own session record
// first, herdr's quota_limit rule next, the screen classifier otherwise.
// agent is herdr's agent kind for the pane, and evidence is the record read
// for that pane's devin session (the zero value when none was read).
//
// Older session records decide the free-model limit for a devin pane both
// ways, because a screen cannot prove who wrote a row (hk 4542). Devin 3000.15
// has no reliable later-prompt marker, so its error record is accepted only
// while the current screen still shows the free-limit banner; this prevents a
// successful later turn from reusing an old error outcome.
//
// When the rule fires and the screen text does not parse, the stop is still
// reported with the pool named by agent and no reset. The caller then hands
// it over as reset_unknown, which is the conservative outcome.
func Detect(screen, agent, herdrRule string, evidence DevinSessionEvidence, now time.Time, local *time.Location) (Stop, string, bool) {
	devin := strings.EqualFold(agent, "devin")
	stop, ok := ClassifyAgent(screen, agent, now, local)
	if devin && evidence.State == DevinSessionFreeLimit {
		if !evidence.RequiresScreenEvidence {
			return Stop{Pool: "devin-free", Reset: evidence.Reset}, BasisStructured, true
		}
		if ok && stop.Pool == "devin-free" {
			if !evidence.Reset.IsZero() {
				stop.Reset = evidence.Reset
			}
			return stop, BasisStructured, true
		}
	}
	if devin && evidence.State == DevinSessionRunning {
		if ok && stop.Pool == "devin-free" {
			return Stop{}, BasisStructured, false
		}
		if !ok && herdrRule == HerdrQuotaRule {
			return Stop{}, BasisStructured, false
		}
	}
	if herdrRule != HerdrQuotaRule {
		return stop, BasisClassifier, ok
	}
	if ok {
		return stop, BasisHerdr, true
	}
	pool := poolForAgent(agent)
	if pool == "" {
		return Stop{}, "", false
	}
	stop = Stop{Pool: pool}
	if pool == "agy" {
		stop.Window = "7d"
	}
	return stop, BasisHerdr, true
}

// poolForAgent maps herdr's agent kind to the pool the classifier would name.
func poolForAgent(agent string) string {
	switch agent {
	case "codex":
		return "codex"
	case "claude":
		return "claude"
	case "devin":
		return "devin-free"
	case "agy":
		return "agy"
	}
	return ""
}
