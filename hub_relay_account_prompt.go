package panewire

// The hub's side of a row refused at Claude's account choice (hk 11019). Its
// notice is the pane's, not the host's: a person acts on one pane, so the
// design lane is told once for that pane until a delivery to it is accepted.
// Contract: docs/relay-harness-delivery.md, "The account choice".

import (
	"context"
	"time"
)

// paneNoticeScope takes the machine's place in the incident key of an account
// choice, which makes the incident and its notice slot the pane's.
func paneNoticeScope(machine, pane string) string { return machine + " " + pane }

// noticeHeld reports whether the notice stored at slot still speaks for key.
// An account choice notice holds until a delivery releases it, however long.
func noticeHeld(key incidentKey, slot int64, now time.Time) bool {
	if key.fault == relayDroppedAccountPrompt {
		return slot > 0
	}
	return noticeSlotHeld(slot, now)
}

// releaseAccountPromptNotice forgets that the design lane was told of an
// account choice on the pane: a delivery to it was accepted.
func (h *HubServer) releaseAccountPromptNotice(ctx context.Context, machine, pane string) {
	if h.inbox == nil {
		h.legacyNotices.releasePane(machine, pane)
		return
	}
	store := h.inbox.store
	if err := store.releasePaneNotice(ctx, machine, pane); err != nil {
		h.logger.Warn("account choice notice was not released", "machine", machine, "pane", pane, "error", store.loggable("release notice", err))
	}
}

func (s *laneInboxStore) releasePaneNotice(parent context.Context, machine, pane string) error {
	key := incidentKey{machine: paneNoticeScope(machine, pane), fault: relayDroppedAccountPrompt}.bounded()
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE delivery_notice_slots SET notice_at=0 WHERE machine=? AND fault=? AND notice_at>0`), key.machine, key.fault)
	return err
}

// paneTold, tellPane and releasePane are the same memory on a hub with no inbox
// store. A restart forgets it.
func (n *legacyNoticeWindows) paneTold(machine, pane string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.panes[paneNoticeScope(machine, pane)]
}

func (n *legacyNoticeWindows) tellPane(machine, pane string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.panes == nil {
		n.panes = make(map[string]bool)
	}
	n.panes[paneNoticeScope(machine, pane)] = true
}

func (n *legacyNoticeWindows) releasePane(machine, pane string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.panes, paneNoticeScope(machine, pane))
}
