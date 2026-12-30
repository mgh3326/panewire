package panewire

import (
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/quotastop"
)

// quotaStop is the shared quota-stop evidence; see internal/quotastop.
type quotaStop = quotastop.Stop

func classifyQuotaStop(screen string, now time.Time, local *time.Location) (quotaStop, bool) {
	return quotastop.Classify(screen, now, local)
}

// quotaPolicy is accepted only when its four required values are present and
// valid. max_wait is optional; a present line must be valid too. A missing or
// malformed policy never authorizes a wait or input. See docs/quota-stop.md.
type quotaPolicy struct {
	Expected time.Duration
	Urgent   map[int]bool
	MaxWaits int
	// MaxWait is the longest reset a stop may be waited out for; zero means the
	// policy has no max_wait line and only the expected time decides (hk 4503).
	MaxWait time.Duration
	// ReviewerWait is the longest reset a reviewer's stop may have and still be
	// waited out (hk 5355, hk 5749). Defaults to fleet.QuotaReviewerWait when the
	// policy has no line; reviewerWaitLimit clamps it to that ceiling and MaxWait.
	ReviewerWait time.Duration
	// UrgentWait is the longest an urgent task's reset may still be ahead for its
	// stop to be judged like a non-urgent one (hk 11944); zero means the policy
	// has no urgent_wait line. Never above quotaUrgentWaitMax.
	UrgentWait time.Duration
	ResumeText string
}

// quotaUrgentWaitMax caps the policy's urgent_wait line.
const quotaUrgentWaitMax = 10 * time.Minute

// urgentHandsOver reports whether a stop is handed over for being urgent: every
// urgent task's is, except one whose reset is known and is passed or at most
// urgent_wait ahead (hk 11944).
func (p quotaPolicy) urgentHandsOver(priority int, reset, now time.Time) bool {
	if !p.Urgent[priority] {
		return false
	}
	return p.UrgentWait <= 0 || reset.IsZero() || reset.Sub(now) > p.UrgentWait
}

// resetBeyondMaxWait reports whether the reset is further away than the policy's
// max_wait allows. A policy without the line never reports it.
func (p quotaPolicy) resetBeyondMaxWait(reset, now time.Time) bool {
	return p.MaxWait > 0 && reset.Sub(now) > p.MaxWait
}

// reviewerWaitLimit is the longest reset a reviewer's stop may have and still be
// waited out: the policy's reviewer_wait (default fleet.QuotaReviewerWait), never
// above that ceiling and never above max_wait (hk 5355).
func (p quotaPolicy) reviewerWaitLimit() time.Duration {
	limit := p.ReviewerWait
	if limit > fleet.QuotaReviewerWait {
		limit = fleet.QuotaReviewerWait
	}
	if p.MaxWait > 0 && p.MaxWait < limit {
		limit = p.MaxWait
	}
	return limit
}

func quotaDuration(v string) (time.Duration, bool) {
	if strings.HasSuffix(v, "d") {
		n, err := strconv.ParseUint(strings.TrimSuffix(v, "d"), 10, 31)
		if err != nil || n == 0 || n > uint64((1<<63-1)/int64(24*time.Hour)) {
			return 0, false
		}
		return time.Duration(n) * 24 * time.Hour, true
	}
	d, err := time.ParseDuration(v)
	return d, err == nil && d > 0
}

func parseQuotaPolicy(body string) (quotaPolicy, bool) {
	var p quotaPolicy
	values := map[string]string{}
	in := false
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "## ") {
			if in {
				break
			}
			in = line == "## Values"
			continue
		}
		if !in || !strings.HasPrefix(line, "- ") {
			continue
		}
		key, value, ok := strings.Cut(strings.TrimPrefix(line, "- "), ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		switch key {
		case "default_expected", "urgent_priorities", "max_waits", "max_wait", "reviewer_wait", "urgent_wait", "resume_text":
			if _, exists := values[key]; exists {
				return quotaPolicy{}, false
			}
			values[key] = strings.TrimSpace(value)
		}
	}
	fields := strings.Fields(values["default_expected"])
	if len(fields) == 0 {
		return p, false
	}
	d, ok := quotaDuration(fields[0])
	if !ok {
		return p, false
	}
	p.Expected = d
	raw := values["urgent_priorities"]
	if !strings.HasPrefix(raw, "[") || !strings.HasSuffix(raw, "]") {
		return p, false
	}
	p.Urgent = map[int]bool{}
	inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(raw, "["), "]"))
	if inner != "" {
		for _, item := range strings.Split(inner, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(item))
			if err != nil || n < 1 {
				return quotaPolicy{}, false
			}
			p.Urgent[n] = true
		}
	}
	n, err := strconv.Atoi(values["max_waits"])
	if err != nil || n < 0 || n > 1 {
		return quotaPolicy{}, false
	}
	p.MaxWaits = n
	if raw, present := values["max_wait"]; present {
		fields := strings.Fields(raw)
		if len(fields) == 0 {
			return quotaPolicy{}, false
		}
		d, ok := quotaDuration(fields[0])
		if !ok {
			return quotaPolicy{}, false
		}
		p.MaxWait = d
	}
	p.ReviewerWait = fleet.QuotaReviewerWait
	if raw, present := values["reviewer_wait"]; present {
		fields := strings.Fields(raw)
		if len(fields) == 0 {
			return quotaPolicy{}, false
		}
		d, ok := quotaDuration(fields[0])
		if !ok {
			return quotaPolicy{}, false
		}
		p.ReviewerWait = d
	}
	if raw, present := values["urgent_wait"]; present {
		fields := strings.Fields(raw)
		if len(fields) == 0 {
			return quotaPolicy{}, false
		}
		d, ok := quotaDuration(fields[0])
		if !ok {
			return quotaPolicy{}, false
		}
		p.UrgentWait = min(d, quotaUrgentWaitMax)
	}
	text, err := strconv.Unquote(values["resume_text"])
	if err != nil || strings.TrimSpace(text) == "" || strings.ContainsAny(text, "\r\n") {
		return quotaPolicy{}, false
	}
	p.ResumeText = text
	return p, true
}

// quotaActsFor reports the roles whose quota stop the manager acts on even in
// shadow mode (hk 3334): an implementer either waits for the reset and is
// resumed once, or is handed over to another pool. Every other role stays
// observe-only unless --quota-stop-act is set.
func quotaActsFor(role string) bool { return role == "implementer" }

// quotaActsOn is quotaActsFor for a recorded decision: a decision with no
// proven quota screen (pool "unknown": a failed or timed-out screen read) is
// never acted on in shadow mode, because nothing showed the pane is stopped.
func quotaActsOn(role, pool string) bool {
	return (quotaActsFor(role) || role == "reviewer") && pool != "unknown"
}

// quotaWaits reports whether a wait decision will actually be waited out,
// which is also whether the pane shows its wait token: tick skips the action
// of every other role in shadow mode.
func (q *quotaStopManager) quotaWaits(role, pool string) bool {
	return q.act || quotaActsOn(role, pool)
}

// quotaDecisionJob is the decision for an implementer (policy/quota-stop,
// hk 3334): wait when the reset is at or before the job's start plus the
// task's expected time, which is the time left on the task. A task that names
// no expected time is judged on the policy's default_expected from now, as the
// generic decision does (hk 5349), so a short reset is waited out whether or
// not the task estimated its length. A reset already past is a wait that is due
// at once: the stop is over and the pane is resumed, never ended for it. An
// unknown reset, an urgent task (unless urgentHandsOver lets it through), a
// second stop after one resume, a dialog or a reset past the budget hand over. A reset further away than the policy's
// max_wait hands over before the budget comparison (hk 4503).
func quotaDecisionJob(policy quotaPolicy, policyOK bool, priority int, expected time.Duration, started time.Time, waits int, stop quotaStop, now time.Time) (string, string) {
	if !policyOK {
		return "handover", "policy_unavailable"
	}
	if policy.urgentHandsOver(priority, stop.Reset, now) {
		return "handover", "urgent"
	}
	if waits >= policy.MaxWaits {
		return "handover", "resume_limit"
	}
	if stop.Choice {
		return "handover", "choice_dialog"
	}
	if stop.Reset.IsZero() {
		return "handover", "reset_unknown"
	}
	if !stop.Reset.After(now) {
		return "wait", "reset_passed"
	}
	var limit time.Time
	reason := "reset_within_expected"
	switch {
	case expected > 0 && started.IsZero():
		return "handover", "start_unknown"
	case expected > 0:
		limit = started.Add(expected)
	default:
		limit, reason = now.Add(policy.Expected), "reset_within_default_expected"
	}
	if policy.resetBeyondMaxWait(stop.Reset, now) {
		return "handover", "reset_beyond_max_wait"
	}
	if stop.Reset.After(limit) {
		return "handover", "reset_too_late"
	}
	return "wait", reason
}

// quotaDecisionReviewer is the decision for a reviewer on a quota stop (hk 5355,
// restored behind the handshake of hk 5749). The reviewer waits and is resumed
// once at its reset when the reset is within the reviewer bound (reviewerWaitLimit)
// and before the review deadline, which is the job's start plus the task's
// expected time, or the policy's default when the task names none. A reset
// already past is due at once. A wait is only a decision: the manager resumes
// the pane only after the job's watcher has adopted it. Everything else is
// handed over, as every reviewer stop is without a wait: an urgent priority
// (unless urgentHandsOver lets it through), a second stop after one resume, a dialog, an unknown reset, a reset beyond the
// bound or past the deadline, or a start the job does not show.
func quotaDecisionReviewer(policy quotaPolicy, policyOK bool, priority int, started time.Time, expected time.Duration, waits int, stop quotaStop, now time.Time) (string, string) {
	if !policyOK {
		return "handover", "policy_unavailable"
	}
	if policy.urgentHandsOver(priority, stop.Reset, now) {
		return "handover", "urgent"
	}
	if waits >= policy.MaxWaits {
		return "handover", "resume_limit"
	}
	if stop.Choice {
		return "handover", "choice_dialog"
	}
	if stop.Reset.IsZero() {
		return "handover", "reset_unknown"
	}
	// A reset already past is due at once, whatever the start says: the stop is
	// over and the pane is resumed, not handed over (hk 5349, as quotaDecisionJob).
	if !stop.Reset.After(now) {
		return "wait", "reset_passed"
	}
	if stop.Reset.Sub(now) > policy.reviewerWaitLimit() {
		return "handover", "reset_beyond_reviewer_wait"
	}
	if started.IsZero() {
		return "handover", "start_unknown"
	}
	budget := expected
	if budget <= 0 {
		budget = policy.Expected
	}
	if stop.Reset.After(started.Add(budget)) {
		return "handover", "reset_past_review_deadline"
	}
	return "wait", "reset_within_reviewer_wait"
}

func quotaDecision(policy quotaPolicy, policyOK bool, priority int, expected time.Duration, waits int, stop quotaStop, now time.Time) (string, string) {
	if !policyOK {
		return "handover", "policy_unavailable"
	}
	if policy.Urgent[priority] {
		return "handover", "urgent"
	}
	if waits >= policy.MaxWaits {
		return "handover", "resume_limit"
	}
	if stop.Choice {
		return "handover", "choice_dialog"
	}
	if stop.Reset.IsZero() || !stop.Reset.After(now) {
		return "handover", "reset_unknown"
	}
	if expected <= 0 {
		expected = policy.Expected
	}
	if policy.resetBeyondMaxWait(stop.Reset, now) {
		return "handover", "reset_beyond_max_wait"
	}
	if stop.Reset.Sub(now) > expected {
		return "handover", "reset_too_late"
	}
	return "wait", "reset_within_expected"
}
