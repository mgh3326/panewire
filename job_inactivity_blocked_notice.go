package panewire

import (
	"context"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// blockedHeadNoticeLine is the one line of a mergewake BLOCKED notice that names
// the head it was raised on: "[mergewake] BLOCKED <owner>/<repo>#<n> head=<sha> |".
// The head group is lowercase hex of 7 to 40 digits.
var blockedHeadNoticeLine = regexp.MustCompile(`^\[mergewake\] BLOCKED [A-Za-z0-9._-]+/[A-Za-z0-9._-]+#[0-9]+ head=([0-9a-f]{7,40}) \|`)

// blockedHeadHex is the shape a head must have before it is passed to git.
var blockedHeadHex = regexp.MustCompile(`^[0-9a-f]{7,40}$`)

// laneEventBody is the notice part of a delivered text: the text after the exact
// lane.event prefix (laneEventRelayPrefix) the node types in front of it. A text
// without that prefix is returned as it is.
func laneEventBody(text string) string {
	rest, ok := strings.CutPrefix(text, laneEventRelayHint+"[event] ")
	if !ok {
		return text
	}
	_, body, found := strings.Cut(rest, " :: ")
	if !found {
		return text
	}
	return body
}

// blockedHeadNotice returns the head a relay text names when the text is one
// blocked-head notice, and "" for every other text. The notice is read after the
// lane.event prefix the node types in front of it (laneEventBody). The notice
// must be a single line with exactly one [mergewake] marker, and that line must
// match blockedHeadNoticeLine. A FINDINGS or REVIEW BLOCKED notice, a batch of
// several events, an order from a lane and a non-hex head are all other
// deliveries.
func blockedHeadNotice(text string) string {
	line := strings.TrimSpace(laneEventBody(text))
	if strings.ContainsAny(line, "\r\n") || strings.Count(line, "[mergewake]") != 1 {
		return ""
	}
	match := blockedHeadNoticeLine.FindStringSubmatch(line)
	if match == nil {
		return ""
	}
	return match[1]
}

// stallRelayNotice is what the blocked-notice rule reads of a pane's relay
// deliveries: the newest first delivery (At, and BlockedHead when it is a
// blocked-head notice) and the newest other delivery (OtherAt).
type stallRelayNotice struct {
	Found       bool
	At          time.Time
	BlockedHead string
	OtherAt     time.Time
}

// relayNoticeReader reads the pane's newest first delivery from the node store.
// OtherAt is the largest of the store's other deliveries, the job's own prompts
// (StallLastDelivery) and the proven prompt submissions (ProvenDeliveryLastAt):
// the same sources lastDelivery reads, minus the relay's own first deliveries.
func relayNoticeReader(q *quotaStopManager) func(context.Context, HubActiveJob, string) (stallRelayNotice, error) {
	return func(ctx context.Context, job HubActiveJob, pane string) (stallRelayNotice, error) {
		first, found, err := q.store.RelayFirstDeliveryNotice(ctx, pane)
		if err != nil || !found {
			return stallRelayNotice{}, err
		}
		notice := stallRelayNotice{Found: true, At: first.At, BlockedHead: first.BlockedHead, OtherAt: first.OtherAt}
		a := &fleet.App{Jobs: filepath.Join(q.root, "jobs")}
		prompted, ok, err := a.StallLastDelivery(job.JobID)
		if err != nil {
			return stallRelayNotice{}, err
		}
		if ok && prompted.After(notice.OtherAt) {
			notice.OtherAt = prompted
		}
		proven, ok, err := q.store.ProvenDeliveryLastAt(ctx, pane)
		if err != nil {
			return stallRelayNotice{}, err
		}
		if ok && proven.After(notice.OtherAt) {
			notice.OtherAt = proven
		}
		return notice, nil
	}
}

// blockedNoticeForOlderHead reports whether the author on the pane has moved past
// the head its blocked-head notice names. It holds only when all of these do:
// the order is the pane's newest relay delivery and that delivery is a
// blocked-head notice; HEAD of the worktree at the agent's cwd equals its
// upstream; the named head resolves to one local commit that is not HEAD and is
// an ancestor of HEAD; and HEAD's committer time, at whole seconds, is not before
// the newest other delivery. The last condition keeps a real miss visible:
// findings delivered after HEAD's commit are still examined. It reads local state
// only, and any failed or unknown read answers false.
func (m *stallSafetyManager) blockedNoticeForOlderHead(ctx context.Context, job HubActiveJob, agent HerdrAgentState, orderAt time.Time) bool {
	if m.relayNotice == nil || agent.CWD == "" {
		return false
	}
	notice, err := m.relayNotice(ctx, job, agent.PaneID)
	if err != nil || !notice.Found || notice.BlockedHead == "" || !notice.At.Equal(orderAt) {
		return false
	}
	// The head reaches git only after it matches the hex shape again.
	if !blockedHeadHex.MatchString(notice.BlockedHead) {
		return false
	}
	dir := agent.CWD
	head, ok := m.pushedHead(ctx, dir)
	if !ok {
		return false
	}
	gitRead := m.gitReader()
	named, err := gitRead(ctx, dir, "rev-parse", "--verify", "--quiet", notice.BlockedHead+"^{commit}")
	if err != nil {
		return false
	}
	commit := strings.TrimSpace(string(named))
	if commit == head {
		return false
	}
	if _, err := gitRead(ctx, dir, "merge-base", "--is-ancestor", commit, head); err != nil {
		return false
	}
	// git stores the commit time floored to whole seconds, so the commit itself
	// happened at or after that second. Passing when the floored commit time is at
	// or after the delivery therefore never skips a delivery made after the commit;
	// rounding the delivery down to whole seconds would.
	committed, ok := m.commitTime(ctx, dir, head)
	return ok && !committed.Before(notice.OtherAt)
}
