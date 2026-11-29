package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// launchFaultEpisode returns the durable event for the current host/reason
// episode, opening a new generation only after an observed recovery.
func (s *laneInboxStore) launchFaultEpisode(ctx context.Context, machine, reason string, makeEvent func(string) hubJobEventPayload) (hubJobEventPayload, bool, error) {
	ctx, done := s.op(ctx)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return hubJobEventPayload{}, false, err
	}
	defer tx.Rollback()
	if err = s.lockLaunchFaultMachine(ctx, tx, machine); err != nil {
		return hubJobEventPayload{}, false, err
	}
	var delivered int
	var eventID, payload string
	err = tx.QueryRowContext(ctx, s.q(`SELECT event_id,payload,delivered FROM launch_fault_episodes WHERE machine=? AND reason=? AND active=1 ORDER BY generation DESC LIMIT 1`), machine, reason).Scan(&eventID, &payload, &delivered)
	if err == nil {
		var event hubJobEventPayload
		if err = json.Unmarshal([]byte(payload), &event); err != nil {
			return hubJobEventPayload{}, false, err
		}
		return event, delivered != 0, tx.Commit()
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return hubJobEventPayload{}, false, err
	}
	var generation int64
	if err = tx.QueryRowContext(ctx, s.q(`SELECT COALESCE(MAX(generation),0) FROM launch_fault_episodes WHERE machine=? AND reason=?`), machine, reason).Scan(&generation); err != nil {
		return hubJobEventPayload{}, false, err
	}
	generation++
	sum := sha256.Sum256([]byte(machine + "\x00" + reason))
	eventID = fmt.Sprintf("launch-fault-%s-%d", hex.EncodeToString(sum[:8]), generation)
	event := makeEvent(eventID)
	raw, err := json.Marshal(event)
	if err != nil {
		return hubJobEventPayload{}, false, err
	}
	_, err = tx.ExecContext(ctx, s.q(`INSERT INTO launch_fault_episodes(machine,reason,generation,active,event_id,payload,delivered) VALUES(?,?,?,1,?,?,0)`), machine, reason, generation, eventID, string(raw))
	if err != nil {
		return hubJobEventPayload{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return hubJobEventPayload{}, false, err
	}
	return event, false, nil
}

func (s *laneInboxStore) acknowledgeLaunchFaultEpisode(ctx context.Context, machine, reason, eventID string) error {
	ctx, done := s.op(ctx)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE launch_fault_episodes SET delivered=1 WHERE machine=? AND reason=? AND event_id=?`), machine, reason, eventID)
	return err
}

type launchFaultOutboxItem struct {
	machine string
	reason  string
	event   hubJobEventPayload
}

func (s *laneInboxStore) pendingLaunchFaultEpisodes(ctx context.Context) ([]launchFaultOutboxItem, error) {
	ctx, done := s.op(ctx)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT machine,reason,payload FROM launch_fault_episodes WHERE delivered=0 ORDER BY machine,reason`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []launchFaultOutboxItem
	for rows.Next() {
		var item launchFaultOutboxItem
		var payload string
		if err = rows.Scan(&item.machine, &item.reason, &payload); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(payload), &item.event); err != nil {
			return nil, err
		}
		pending = append(pending, item)
	}
	return pending, rows.Err()
}

func (s *laneInboxStore) closeLaunchFaultEpisodes(ctx context.Context, machine string) error {
	ctx, done := s.op(ctx)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.lockLaunchFaultMachine(ctx, tx, machine); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, s.q(`UPDATE launch_fault_episodes SET active=0 WHERE machine=? AND active=1`), machine); err != nil {
		return err
	}
	return tx.Commit()
}

// lockLaunchFaultMachine serializes episode creation with recovery across
// store handles. The row is stable for the machine and the no-op update holds
// the database write lock until the surrounding transaction commits.
func (s *laneInboxStore) lockLaunchFaultMachine(ctx context.Context, tx *sql.Tx, machine string) error {
	if _, err := tx.ExecContext(ctx, s.q(s.dialect.insertIgnore(`INSERT INTO launch_fault_episode_locks(machine) VALUES(?)`, "machine")), machine); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, s.q(`UPDATE launch_fault_episode_locks SET machine=machine WHERE machine=?`), machine)
	return err
}

func (h *HubServer) runLaunchFaultOutbox(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	deliver := func() {
		pending, err := h.inbox.store.pendingLaunchFaultEpisodes(h.closeCtx)
		if err != nil {
			if h.closeCtx.Err() == nil {
				h.logger.Warn("host launch fault outbox read failed", "error", err)
			}
			return
		}
		for _, item := range pending {
			h.deliverLaunchFaultEvent(item)
		}
	}
	deliver()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.closeCtx.Done():
			return
		case <-ticker.C:
			deliver()
		}
	}
}

func (h *HubServer) deliverLaunchFaultEvent(item launchFaultOutboxItem) {
	if relayed := h.relayLaneEventContext(h.closeCtx, item.event, nil); relayed.ID == 0 {
		h.logger.Warn("host launch fault event not persisted", "host", item.machine, "reason", item.reason, "event_id", item.event.EventID)
		return
	}
	if err := h.inbox.store.acknowledgeLaunchFaultEpisode(h.closeCtx, item.machine, item.reason, item.event.EventID); err != nil {
		h.logger.Warn("host launch fault delivery state not recorded", "host", item.machine, "reason", item.reason, "event_id", item.event.EventID)
	}
}
