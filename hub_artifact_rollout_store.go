package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"maps"
	"slices"
	"time"
)

// The artifact rollout state the hub keeps across a restart (docs/config.md,
// "[artifacts]"). observeArtifactsLocked and enrollArtifactLane only mark
// rows; the artifact pass writes them, so no store call is made under h.mu or
// on a node's heartbeat reader.

// artifactRolloutSchema and artifactLaneHeadSchema are also installed by
// Postgres migration 0062 and MySQL migrations 0060 and 0061.
const artifactRolloutSchema = `CREATE TABLE IF NOT EXISTS artifact_rollouts (
 artifact TEXT NOT NULL, head TEXT NOT NULL,
 observed_ms BIGINT NOT NULL, installed_ms BIGINT NOT NULL,
 notice TEXT NOT NULL, parents TEXT NOT NULL, lanes TEXT NOT NULL,
 settled BIGINT NOT NULL,
 PRIMARY KEY (artifact, head))`

const artifactLaneHeadSchema = `CREATE TABLE IF NOT EXISTS artifact_lane_heads (
 artifact TEXT NOT NULL, lane TEXT NOT NULL,
 head TEXT NOT NULL, told_ms BIGINT NOT NULL,
 PRIMARY KEY (artifact, lane))`

// artifactRolloutRow is one seen head of an artifact.
type artifactRolloutRow struct {
	key                     hubArtifactRolloutKey
	observedMS, installedMS int64
	text                    string
	parents                 []string
	lanes                   artifactRolloutLanes
	settled                 bool
}

// artifactRolloutLanes is a row's per-lane state, stored as JSON.
type artifactRolloutLanes struct {
	Delivered  map[string]bool  `json:"delivered,omitempty"`  // false is still owed
	Registered map[string]int64 `json:"registered,omitempty"` // Unix ms, inside the window
}

// artifactToldRow is the last head of an artifact told to a lane.
type artifactToldRow struct {
	key    hubArtifactLaneKey
	head   string
	toldMS int64
}

// allTold reports whether the row has recipients and every one was told.
func (l artifactRolloutLanes) allTold() bool {
	for lane := range l.Registered {
		if !l.Delivered[lane] {
			return false
		}
	}
	for _, told := range l.Delivered {
		if !told {
			return false
		}
	}
	return len(l.Delivered) != 0
}

// artifactChanges is what one transaction writes.
type artifactChanges struct {
	rollouts []artifactRolloutRow
	gone     []hubArtifactRolloutKey
	told     []artifactToldRow
	forgot   []hubArtifactLaneKey
}

func (c artifactChanges) empty() bool {
	return len(c.rollouts)+len(c.gone)+len(c.told)+len(c.forgot) == 0
}

func (s *laneInboxStore) artifactRolloutState(parent context.Context) ([]artifactRolloutRow, []artifactToldRow, error) {
	ctx, cancel := s.op(parent)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT artifact,head,observed_ms,installed_ms,notice,parents,lanes,settled FROM artifact_rollouts`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var rollouts []artifactRolloutRow
	for rows.Next() {
		var row artifactRolloutRow
		var parents, lanes string
		var settled int64
		if err := rows.Scan(&row.key.name, &row.key.head, &row.observedMS, &row.installedMS, &row.text, &parents, &lanes, &settled); err != nil {
			return nil, nil, err
		}
		if err := json.Unmarshal([]byte(parents), &row.parents); err != nil {
			return nil, nil, err
		}
		if err := json.Unmarshal([]byte(lanes), &row.lanes); err != nil {
			return nil, nil, err
		}
		row.settled = settled != 0
		rollouts = append(rollouts, row)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	// SQLite has one connection: the first result is closed before the next read.
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	toldRows, err := s.db.QueryContext(ctx, `SELECT artifact,lane,head,told_ms FROM artifact_lane_heads`)
	if err != nil {
		return nil, nil, err
	}
	defer toldRows.Close()
	var told []artifactToldRow
	for toldRows.Next() {
		var row artifactToldRow
		if err := toldRows.Scan(&row.key.name, &row.key.lane, &row.head, &row.toldMS); err != nil {
			return nil, nil, err
		}
		told = append(told, row)
	}
	return rollouts, told, toldRows.Err()
}

func (s *laneInboxStore) writeArtifactChanges(parent context.Context, changes artifactChanges) error {
	ctx, cancel := s.op(parent)
	defer cancel()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	saveRollout := s.q(s.dialect.upsert(`INSERT INTO artifact_rollouts(artifact,head,observed_ms,installed_ms,notice,parents,lanes,settled) VALUES(?,?,?,?,?,?,?,?)`,
		"artifact,head", s.dialect.assignIncoming("observed_ms", "installed_ms", "notice", "parents", "lanes", "settled")))
	for _, row := range changes.rollouts {
		parents, err := json.Marshal(row.parents)
		if err != nil {
			return err
		}
		lanes, err := json.Marshal(row.lanes)
		if err != nil {
			return err
		}
		settled := 0
		if row.settled {
			settled = 1
		}
		if _, err := tx.ExecContext(ctx, saveRollout, row.key.name, row.key.head, row.observedMS, row.installedMS, row.text, string(parents), string(lanes), settled); err != nil {
			return err
		}
	}
	for _, key := range changes.gone {
		if _, err := tx.ExecContext(ctx, s.q(`DELETE FROM artifact_rollouts WHERE artifact=? AND head=?`), key.name, key.head); err != nil {
			return err
		}
	}
	saveTold := s.q(s.dialect.upsert(`INSERT INTO artifact_lane_heads(artifact,lane,head,told_ms) VALUES(?,?,?,?)`,
		"artifact,lane", s.dialect.assignIncoming("head", "told_ms")))
	for _, row := range changes.told {
		if _, err := tx.ExecContext(ctx, saveTold, row.key.name, row.key.lane, row.head, row.toldMS); err != nil {
			return err
		}
	}
	for _, key := range changes.forgot {
		if _, err := tx.ExecContext(ctx, s.q(`DELETE FROM artifact_lane_heads WHERE artifact=? AND lane=?`), key.name, key.lane); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// artifactNoticeReceipt is the inbox row of a filed notice: its id, which grows
// in filing order, and when it was filed.
func (s *laneInboxStore) artifactNoticeReceipt(key string) (int64, time.Time, bool, error) {
	ctx, done := s.op(s.life)
	defer done()
	where, args := s.eventKeyPredicate(key)
	var id, created int64
	err := s.db.QueryRowContext(ctx, s.q(`SELECT id,created_at FROM lane_inbox WHERE `+where), args...).Scan(&id, &created)
	if err == sql.ErrNoRows {
		return 0, time.Time{}, false, nil
	}
	return id, time.UnixMilli(created).UTC(), err == nil, err
}

// recoverFiledArtifactNotices marks told each owed lane whose notice its inbox
// already holds: the hub filed it and stopped before storing that. It moves the
// lane's entry in last to the last such notice filed, and returns the rows and
// lanes it changed.
func (s *laneInboxStore) recoverFiledArtifactNotices(rows []artifactRolloutRow, last map[hubArtifactLaneKey]hubArtifactTold) (map[hubArtifactRolloutKey]bool, []hubArtifactLaneKey, error) {
	changed := make(map[hubArtifactRolloutKey]bool)
	type receipt struct {
		id   int64
		told hubArtifactTold
	}
	filedLast := make(map[hubArtifactLaneKey]receipt)
	for _, row := range rows {
		if row.settled {
			continue
		}
		for lane, told := range row.lanes.Delivered {
			if told {
				continue
			}
			notice := hubJobEventPayload{OwnerLane: lane, EventID: artifactNoticeID(row.key, lane)}
			id, at, filed, err := s.artifactNoticeReceipt(relayEventDedupeKey("lane.event", notice))
			if err != nil {
				return nil, nil, err
			}
			// The id carries no time: a notice from before this row was
			// observed belongs to an earlier rollout of the same head.
			if !filed || at.UnixMilli() < row.observedMS {
				continue
			}
			row.lanes.Delivered[lane] = true
			changed[row.key] = true
			// Filing times can tie within a millisecond; the ids do not.
			key := hubArtifactLaneKey{row.key.name, lane}
			if id > filedLast[key].id {
				filedLast[key] = receipt{id, hubArtifactTold{head: row.key.head, at: at}}
			}
		}
	}
	var moved []hubArtifactLaneKey
	for key, notice := range filedLast {
		// A lane gets no later head until its result is written, so a recovered
		// notice is its newest, a tie with a stored one included.
		if !notice.told.at.Before(last[key].at) {
			last[key] = notice.told
			moved = append(moved, key)
		}
	}
	return changed, moved, nil
}

// loadArtifactRollouts reads the stored rollout state. serveHub calls it before
// nodes can report. While it fails the hub holds only what it saw itself,
// writes nothing over the stored rows and tells no lane, and the artifact pass
// calls it again.
func (h *HubServer) loadArtifactRollouts(ctx context.Context) error {
	rollouts, told, err := h.inbox.store.artifactRolloutState(ctx)
	last := make(map[hubArtifactLaneKey]hubArtifactTold, len(told))
	for _, row := range told {
		last[row.key] = hubArtifactTold{head: row.head, at: time.UnixMilli(row.toldMS).UTC()}
	}
	var recovered map[hubArtifactRolloutKey]bool
	var moved []hubArtifactLaneKey
	if err == nil {
		recovered, moved, err = h.inbox.store.recoverFiledArtifactNotices(rollouts, last)
	}
	if err != nil {
		h.mu.Lock()
		h.artifactLoadFailed = true
		h.mu.Unlock()
		h.logger.Warn("artifact rollout state could not be read; no rollout notice is sent until it is", "error", h.inbox.store.loggable("artifact rollout load", err))
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, row := range rollouts {
		h.restoreArtifactRolloutLocked(row, recovered[row.key])
	}
	// A lane that registered while the rows were unread found no entry for a
	// stored rollout, nor for a head first seen after it registered.
	for lane, at := range h.artifactEarlyLanes {
		h.registerArtifactLaneLocked(lane, at)
	}
	for _, key := range moved {
		h.markArtifactToldLocked(key)
	}
	now := h.now().UTC()
	for key, told := range last {
		if now.Sub(told.at) > artifactStateRetention {
			h.markArtifactToldLocked(key) // not held, so the next write deletes it
			continue
		}
		h.setArtifactToldLocked(key, told)
	}
	h.artifactLoaded, h.artifactLoadFailed, h.artifactEarlyLanes = true, false, nil
	return nil
}

// restoreArtifactRolloutLocked puts a stored head back. The hub may have seen
// it before it could read the row: the stored observation time and outcome
// stand, and its new parents and in-time registrations are added. A row whose
// recipients were all told is settled even if that write never happened.
func (h *HubServer) restoreArtifactRolloutLocked(row artifactRolloutRow, recovered bool) {
	rollout := &hubArtifactRollout{
		text:      row.text,
		installed: time.UnixMilli(row.installedMS).UTC(),
		observed:  time.UnixMilli(row.observedMS).UTC(),
		delivered: row.lanes.Delivered,
	}
	if rollout.delivered == nil {
		rollout.delivered = map[string]bool{}
	}
	for lane, at := range row.lanes.Registered {
		rollout.register(lane, time.UnixMilli(at).UTC())
	}
	settled := row.settled || row.lanes.allTold()
	changed := recovered || settled != row.settled
	if seen := h.artifactRolloutSeen[row.key]; seen != nil && !settled {
		for lane, at := range seen.registered {
			if at.Before(rollout.observed.Add(artifactRolloutRetention)) {
				changed = rollout.register(lane, at) || changed
			}
		}
	}
	parents := make(map[string]bool, len(row.parents))
	for _, parent := range row.parents {
		parents[parent] = true
	}
	for parent := range h.artifactParents[row.key] {
		if !parents[parent] {
			parents[parent], changed = true, true
		}
	}
	if h.artifactParents == nil {
		h.artifactParents = make(map[hubArtifactRolloutKey]map[string]bool)
	}
	h.artifactParents[row.key] = parents
	h.holdArtifactRolloutLocked(row.key, rollout, !settled)
	if changed {
		h.markArtifactRolloutLocked(row.key)
	} else {
		delete(h.artifactChanged, row.key)
	}
}

func (h *HubServer) markArtifactRolloutLocked(key hubArtifactRolloutKey) {
	if h.artifactChanged == nil {
		h.artifactChanged = make(map[hubArtifactRolloutKey]bool)
	}
	h.artifactChanged[key] = true
}

func (h *HubServer) markArtifactToldLocked(key hubArtifactLaneKey) {
	if h.artifactToldChanged == nil {
		h.artifactToldChanged = make(map[hubArtifactLaneKey]bool)
	}
	h.artifactToldChanged[key] = true
}

// storeArtifactChanges writes every marked row in one transaction; a marked key
// the hub no longer holds is deleted. When the write fails the marks stay for a
// later pass, and it reports false. Only the artifact pass calls it.
func (h *HubServer) storeArtifactChanges() bool {
	h.mu.Lock()
	var changes artifactChanges
	for key := range h.artifactChanged {
		rollout := h.artifactRolloutSeen[key]
		if rollout == nil {
			changes.gone = append(changes.gone, key)
			continue
		}
		row := artifactRolloutRow{
			key:         key,
			observedMS:  rollout.observed.UnixMilli(),
			installedMS: rollout.installed.UnixMilli(),
			text:        rollout.text,
			parents:     slices.Sorted(maps.Keys(h.artifactParents[key])),
			lanes:       artifactRolloutLanes{Delivered: maps.Clone(rollout.delivered), Registered: map[string]int64{}},
			settled:     h.artifactRollouts[key] == nil,
		}
		for lane, at := range rollout.registered {
			row.lanes.Registered[lane] = at.UnixMilli()
		}
		changes.rollouts = append(changes.rollouts, row)
	}
	for key := range h.artifactToldChanged {
		if told, held := h.artifactLatestDelivery[key]; held {
			changes.told = append(changes.told, artifactToldRow{key: key, head: told.head, toldMS: told.at.UnixMilli()})
		} else {
			changes.forgot = append(changes.forgot, key)
		}
	}
	clear(h.artifactChanged)
	clear(h.artifactToldChanged)
	h.mu.Unlock()
	if changes.empty() {
		return true
	}
	err := h.inbox.store.writeArtifactChanges(h.closeCtx, changes)
	if err == nil {
		return true
	}
	h.mu.Lock()
	for _, row := range changes.rollouts {
		h.markArtifactRolloutLocked(row.key)
	}
	for _, key := range changes.gone {
		h.markArtifactRolloutLocked(key)
	}
	for _, row := range changes.told {
		h.markArtifactToldLocked(row.key)
	}
	for _, key := range changes.forgot {
		h.markArtifactToldLocked(key)
	}
	h.mu.Unlock()
	h.logger.Warn("artifact rollout state could not be stored", "error", h.inbox.store.loggable("artifact rollout store", err))
	return false
}
