package panewire

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	defaultIdleWakeSettle      = 60 * time.Second
	idleWakeRouteRetry         = 10 * time.Second
	idleWakeObservationPoll    = 5 * time.Second
	idleWakeNamespaceKey       = "sequence_namespace_v1"
	idleWakeDecisionAssigned   = "assigned"
	idleWakeDecisionCancelled  = "cancelled"
	idleWakeDecisionSuppressed = "suppressed"
	// idleWakeSuppressionLogWindow bounds how often a suppressed-candidate
	// tally is flushed as a log line. Suppressions run in the hundreds per
	// day (observed: 439/651 candidates over 36h), so logging one line per
	// candidate would itself become the noise; a periodic aggregate keeps
	// the signal ("how many, which reasons") visible outside the DB without
	// adding per-event volume.
	idleWakeSuppressionLogWindow = 10 * time.Minute
)

// HerdrAgentState is the bounded subset of agent.list used by idle-wake.
type HerdrAgentState struct {
	PaneID, WorkspaceID, Label, Status string
	// AgentName is the raw agent.list name — the only canonical agent
	// identity. DisplayLabel is the tab.list join result; both stay separate
	// from the legacy mixed-provenance Label. Harness is the pane's reported
	// agent CLI (claude, codex, ...) — the value the hub's agents: policy
	// block keys on.
	AgentName, DisplayLabel, Harness string
	Revision, SourceStateChangeSeq   int64
	InteractiveReady                 *bool
	// Authoritative is true for an agent.list snapshot. Only a snapshot may
	// declare that herdr's revision or state-change namespace moved backwards;
	// an older event racing a newer snapshot is ignored instead.
	Authoritative bool
}

type idleWakeCandidate struct {
	PaneID, WorkspaceID, Label, Status string
	EventID, OwnerLane, Text, JobID    string
	StateChangeSeq, EpisodeSeq         uint64
	ChangedAt, DueAt, SettledAt        time.Time
}

type idleWakeRouteRequest struct {
	EventID        string `json:"event_id"`
	Pane           string `json:"pane"`
	WorkspaceID    string `json:"workspace_id,omitempty"`
	Label          string `json:"label,omitempty"`
	State          string `json:"state"`
	ChangedAt      string `json:"changed_at"`
	StateChangeSeq uint64 `json:"state_change_seq"`
}

type hubIdleWakeRouteEvent struct {
	Type     string `json:"type"`
	EventID  string `json:"event_id"`
	Pane     string `json:"pane"`
	Eligible bool   `json:"eligible"`
	Lane     string `json:"lane,omitempty"`
	Text     string `json:"text,omitempty"`
	JobID    string `json:"job_id,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type idleWakeManager struct {
	mu          sync.Mutex
	store       *Store
	inboxRoot   string
	settle      time.Duration
	now         func() time.Time
	request     func(idleWakeRouteRequest) bool
	enqueue     func(hubScannedRelayEvent) bool
	writeRecord func(string, emitRecord) (string, error)
	logger      *slog.Logger
	quota       *quotaStopManager
	// suppressCounts/suppressWindowStart tally suppressed idle-wake
	// candidates by decision_reason for the periodic aggregate log in
	// flushSuppressionLogLocked. Guarded by mu.
	suppressCounts      map[string]int
	suppressWindowStart time.Time
	// quotaNoJob holds, per suppressed candidate whose pane had no local job,
	// when to look again. Guarded by mu.
	quotaNoJob map[string]time.Time
}

func newIdleWakeManager(store *Store, inboxRoot string, settle time.Duration, request func(idleWakeRouteRequest) bool, enqueue func(hubScannedRelayEvent) bool, logger *slog.Logger) (*idleWakeManager, error) {
	if store == nil || inboxRoot == "" || request == nil || enqueue == nil {
		return nil, errors.New("idle-wake configuration is incomplete")
	}
	if settle <= 0 {
		settle = defaultIdleWakeSettle
	}
	if logger == nil {
		logger = slog.Default()
	}
	manager := &idleWakeManager{store: store, inboxRoot: inboxRoot, settle: settle, now: time.Now, request: request, enqueue: enqueue, writeRecord: ensureLaneEmitRecord, logger: logger, suppressCounts: make(map[string]int)}
	if _, err := store.idleWakeNamespace(context.Background()); err != nil {
		return nil, err
	}
	return manager, nil
}

func validIdleWakePane(value string) bool {
	if value == "" || len(value) > 128 || !utf8.ValidString(value) {
		return false
	}
	for _, character := range value {
		if character <= 0x1f || (character >= 0x7f && character <= 0x9f) {
			return false
		}
	}
	return true
}

func validIdleWakeMetadata(value string) bool {
	if len(value) > 512 || !utf8.ValidString(value) {
		return false
	}
	for _, character := range value {
		if character <= 0x1f || (character >= 0x7f && character <= 0x9f) {
			return false
		}
	}
	return true
}

// Optional display metadata must never make a valid pane/state observation
// disappear. Invalid or overlong values are dropped before they can cross the
// typed hub protocol; pane identity itself remains strict and fail-closed.
func normalizedIdleWakeMetadata(value string) string {
	if !validIdleWakeMetadata(value) {
		return ""
	}
	return value
}

func eligibleIdleWakeStatus(status string) bool {
	return status == "idle" || status == "done"
}

func validObservedAgentStatus(status string) bool {
	switch status {
	case "idle", "working", "blocked", "done", "unknown":
		return true
	default:
		return false
	}
}

func idleWakeEventID(namespace, pane string, sequence uint64) string {
	return "idle-wake:" + namespace + ":" + base64.RawURLEncoding.EncodeToString([]byte(pane)) + ":" + strconv.FormatUint(sequence, 10)
}

func validIdleWakeEventID(value, pane string, sequence uint64) bool {
	parts := strings.Split(value, ":")
	if len(parts) != 4 || parts[0] != "idle-wake" || len(parts[1]) != 32 || parts[3] != strconv.FormatUint(sequence, 10) {
		return false
	}
	if _, err := hex.DecodeString(parts[1]); err != nil {
		return false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(parts[2])
	return err == nil && string(decoded) == pane && validLaneEventID(value)
}

func canonicalIdleWakeTime(value string) (time.Time, bool) {
	if !strings.HasSuffix(value, "Z") {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || parsed.IsZero() || parsed.UTC().Format(time.RFC3339Nano) != value {
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

func idleWakeRouteRequestFor(candidate idleWakeCandidate) idleWakeRouteRequest {
	return idleWakeRouteRequest{
		EventID: candidate.EventID, Pane: candidate.PaneID, WorkspaceID: candidate.WorkspaceID,
		Label: candidate.Label, State: candidate.Status, ChangedAt: candidate.ChangedAt.UTC().Format(time.RFC3339Nano),
		StateChangeSeq: candidate.StateChangeSeq,
	}
}

func validIdleWakeRouteRequest(request idleWakeRouteRequest) bool {
	_, validTime := canonicalIdleWakeTime(request.ChangedAt)
	return validIdleWakePane(request.Pane) && validIdleWakeMetadata(request.WorkspaceID) && validIdleWakeMetadata(request.Label) &&
		eligibleIdleWakeStatus(request.State) && request.StateChangeSeq > 0 && validIdleWakeEventID(request.EventID, request.Pane, request.StateChangeSeq) && validTime
}

func (s *Store) idleWakeNamespace(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var namespace string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM idle_wake_meta WHERE key=?`, idleWakeNamespaceKey).Scan(&namespace)
	if err == nil {
		if len(namespace) != 32 {
			return "", errors.New("invalid idle-wake sequence namespace")
		}
		if _, decodeErr := hex.DecodeString(namespace); decodeErr != nil {
			return "", errors.New("invalid idle-wake sequence namespace")
		}
		return namespace, nil
	}
	if err != sql.ErrNoRows {
		return "", err
	}
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	namespace = hex.EncodeToString(bytes)
	if _, err := s.db.ExecContext(ctx, `INSERT INTO idle_wake_meta(key,value) VALUES(?,?)`, idleWakeNamespaceKey, namespace); err != nil {
		return "", err
	}
	return namespace, nil
}

type idleWakePaneState struct {
	WorkspaceID, Label, Status                                   string
	StateChangeSeq, EpisodeSeq                                   uint64
	UpstreamRevision, UpstreamStateChangeSeq, UpstreamGeneration int64
	ChangedAt                                                    time.Time
}

func scanIdleWakePaneState(row *sql.Row) (idleWakePaneState, bool, error) {
	var state idleWakePaneState
	var sequence, episode, changedAt int64
	err := row.Scan(&state.WorkspaceID, &state.Label, &state.Status, &sequence, &episode, &state.UpstreamRevision, &state.UpstreamStateChangeSeq, &state.UpstreamGeneration, &changedAt)
	if err == sql.ErrNoRows {
		return idleWakePaneState{}, false, nil
	}
	if err != nil {
		return idleWakePaneState{}, false, err
	}
	state.StateChangeSeq = uint64(sequence)
	if episode == 0 {
		episode = sequence
	}
	state.EpisodeSeq = uint64(episode)
	state.ChangedAt = time.UnixMilli(changedAt).UTC()
	return state, true, nil
}

// Observe records a state change before starting its settle. state_change_seq
// is node-journal local and monotonic per pane; upstream herdr revision and
// state_change_seq are only ordering/reset evidence and are never idempotency
// keys.
func (m *idleWakeManager) Observe(ctx context.Context, observation HerdrAgentState, at time.Time) error {
	if !validIdleWakePane(observation.PaneID) || !validObservedAgentStatus(observation.Status) {
		return errors.New("invalid idle-wake observation")
	}
	observation.WorkspaceID = normalizedIdleWakeMetadata(observation.WorkspaceID)
	observation.Label = normalizedIdleWakeMetadata(observation.Label)
	if at.IsZero() {
		at = m.now()
	}
	at = at.UTC()
	namespace, err := m.store.idleWakeNamespace(ctx)
	if err != nil {
		return err
	}
	m.store.mu.Lock()
	defer m.store.mu.Unlock()
	tx, err := m.store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, found, err := scanIdleWakePaneState(tx.QueryRowContext(ctx, `SELECT workspace_id,label,agent_status,state_change_seq,episode_seq,upstream_revision,upstream_state_change_seq,upstream_generation,changed_at FROM idle_wake_panes WHERE pane_id=?`, observation.PaneID))
	if err != nil {
		return err
	}
	if !found {
		_, err = tx.ExecContext(ctx, `INSERT INTO idle_wake_panes(pane_id,workspace_id,label,agent_status,state_change_seq,episode_seq,upstream_revision,upstream_state_change_seq,upstream_generation,changed_at) VALUES(?,?,?,?,?,?,?,?,?,?)`, observation.PaneID, observation.WorkspaceID, observation.Label, observation.Status, 1, 1, observation.Revision, observation.SourceStateChangeSeq, 1, at.UnixMilli())
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	workspace, label := state.WorkspaceID, state.Label
	if observation.WorkspaceID != "" {
		workspace = observation.WorkspaceID
	}
	if observation.Label != "" {
		label = observation.Label
	}
	generation := state.UpstreamGeneration
	nextRevision := observation.Revision
	nextSourceSequence := observation.SourceStateChangeSeq
	revisionReset := observation.Authoritative && state.UpstreamRevision > 0 && (observation.Revision == 0 || observation.Revision < state.UpstreamRevision)
	sourceReset := observation.Authoritative && state.UpstreamStateChangeSeq > 0 && (observation.SourceStateChangeSeq == 0 || observation.SourceStateChangeSeq < state.UpstreamStateChangeSeq)
	sourceCollision := observation.SourceStateChangeSeq > 0 && state.UpstreamStateChangeSeq > 0 && observation.SourceStateChangeSeq == state.UpstreamStateChangeSeq && observation.Status != state.Status
	// A journal created before the upstream state sequence was persisted has no
	// comparison point. Rebaseline its first differing authoritative snapshot
	// instead of manufacturing a cross-version transition.
	sourceIntroducedAcrossChange := observation.Authoritative && state.UpstreamStateChangeSeq == 0 && observation.SourceStateChangeSeq > 0 && observation.Status != state.Status
	unsequencedSnapshotConflict := observation.Authoritative && state.UpstreamStateChangeSeq == 0 && observation.SourceStateChangeSeq == 0 && state.UpstreamRevision > 0 && observation.Revision == state.UpstreamRevision && observation.Status != state.Status
	upstreamReset := revisionReset || sourceReset || (observation.Authoritative && sourceCollision) || sourceIntroducedAcrossChange || unsequencedSnapshotConflict
	if nextRevision == 0 && !revisionReset {
		// Some event variants omit revision. They may carry state, but must not
		// erase the last comparable revision and manufacture a later reset.
		nextRevision = state.UpstreamRevision
	}
	if nextSourceSequence == 0 && !sourceReset {
		// Real status subscription events can omit state_change_seq. Their live
		// receive order may carry state, but cannot erase the snapshot sequence.
		nextSourceSequence = state.UpstreamStateChangeSeq
	}
	if observation.Revision > 0 && state.UpstreamRevision > 0 && observation.Revision < state.UpstreamRevision && !observation.Authoritative {
		return tx.Commit()
	}
	if observation.SourceStateChangeSeq > 0 && state.UpstreamStateChangeSeq > 0 && observation.SourceStateChangeSeq < state.UpstreamStateChangeSeq && !observation.Authoritative {
		return tx.Commit()
	}
	if sourceCollision && !observation.Authoritative {
		// A single herdr state_change_seq cannot prove two different states.
		// Authoritative conflicts rebaseline below; stale stream conflicts are
		// ignored rather than inventing a local transition.
		return tx.Commit()
	}
	if upstreamReset {
		generation++
		// A not-yet-settled candidate cannot prove continuous non-working
		// across a lost herdr revision namespace. Already-settled candidates
		// retain their right to route and remain idempotent.
		if _, err = tx.ExecContext(ctx, `UPDATE idle_wake_candidates SET decision=?,decision_reason=? WHERE pane_id=? AND decision='' AND settled_at IS NULL`, idleWakeDecisionCancelled, "source_namespace_reset", observation.PaneID); err != nil {
			return err
		}
	}
	if observation.Status == state.Status {
		_, err = tx.ExecContext(ctx, `UPDATE idle_wake_panes SET workspace_id=?,label=?,upstream_revision=?,upstream_state_change_seq=?,upstream_generation=? WHERE pane_id=?`, workspace, label, nextRevision, nextSourceSequence, generation, observation.PaneID)
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	if !upstreamReset && eligibleIdleWakeStatus(state.Status) {
		if _, err = tx.ExecContext(ctx, `UPDATE idle_wake_candidates SET settled_at=due_at WHERE pane_id=? AND decision='' AND settled_at IS NULL AND due_at<=?`, observation.PaneID, at.UnixMilli()); err != nil {
			return err
		}
	}
	sequence := state.StateChangeSeq + 1
	episode := state.EpisodeSeq
	if episode == 0 {
		episode = state.StateChangeSeq
	}
	if upstreamReset || !eligibleIdleWakeStatus(state.Status) || !eligibleIdleWakeStatus(observation.Status) {
		episode = sequence
	}
	if !eligibleIdleWakeStatus(observation.Status) {
		if _, err = tx.ExecContext(ctx, `UPDATE idle_wake_candidates SET decision=?,decision_reason=? WHERE pane_id=? AND decision='' AND settled_at IS NULL`, idleWakeDecisionCancelled, "state_flap", observation.PaneID); err != nil {
			return err
		}
	}
	if !upstreamReset && state.Status == "working" && eligibleIdleWakeStatus(observation.Status) {
		due := at.Add(m.settle)
		eventID := idleWakeEventID(namespace, observation.PaneID, sequence)
		if _, err = tx.ExecContext(ctx, `INSERT INTO idle_wake_candidates(pane_id,state_change_seq,episode_seq,workspace_id,label,agent_status,changed_at,due_at,event_id) VALUES(?,?,?,?,?,?,?,?,?)`, observation.PaneID, int64(sequence), int64(episode), workspace, label, observation.Status, at.UnixMilli(), due.UnixMilli(), eventID); err != nil {
			return err
		}
	}
	if m.quota != nil && !upstreamReset && observation.Status == "blocked" {
		eventID := "quota-blocked:" + idleWakeEventID(namespace, observation.PaneID, sequence)
		if _, err = tx.ExecContext(ctx, `INSERT OR IGNORE INTO quota_observations(event_id,pane_id,workspace_id,label,agent_status,state_change_seq,episode_seq,changed_at,due_at,created) VALUES(?,?,?,?,?,?,?,?,?,?)`, eventID, observation.PaneID, workspace, label, "blocked", int64(sequence), int64(episode), at.UnixMilli(), at.Add(m.settle).UnixMilli(), at.UnixMilli()); err != nil {
			return err
		}
	}
	if m.quota != nil && !upstreamReset && eligibleIdleWakeStatus(state.Status) && eligibleIdleWakeStatus(observation.Status) {
		// An idle↔done continuation keeps the episode: reopen a completed
		// observation that found no stop, and clear an undecided reservation so
		// the same wake identity can be read again for this episode (hk 9397).
		if _, err = tx.ExecContext(ctx, `DELETE FROM quota_stop_decisions WHERE decision='' AND event_id IN (SELECT event_id FROM quota_observations WHERE pane_id=? AND episode_seq=?)`, observation.PaneID, int64(episode)); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE quota_observations SET completed=0,outcome='',due_at=?,claimed_until=0,attempts=0 WHERE pane_id=? AND episode_seq=? AND completed=1 AND event_id NOT IN (SELECT event_id FROM quota_stop_decisions WHERE decision<>'')`, at.UnixMilli(), observation.PaneID, int64(episode)); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE idle_wake_panes SET workspace_id=?,label=?,agent_status=?,state_change_seq=?,episode_seq=?,upstream_revision=?,upstream_state_change_seq=?,upstream_generation=?,changed_at=? WHERE pane_id=?`, workspace, label, observation.Status, int64(sequence), int64(episode), nextRevision, nextSourceSequence, generation, at.UnixMilli(), observation.PaneID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// ObserveSnapshot applies one complete agent.list view and then records panes
// missing from that authoritative view as unknown. A disappeared pane cannot
// keep settling from its last remembered idle state, while its local sequence
// remains monotonic if herdr later reuses the pane identity.
func (m *idleWakeManager) ObserveSnapshot(ctx context.Context, observations []HerdrAgentState, at time.Time) error {
	if at.IsZero() {
		at = m.now()
	}
	at = at.UTC()
	seen := make(map[string]struct{}, len(observations))
	for _, observation := range observations {
		observation.Authoritative = true
		if err := m.Observe(ctx, observation, at); err != nil {
			return err
		}
		seen[observation.PaneID] = struct{}{}
	}
	return m.store.markIdleWakePanesMissing(ctx, seen, at)
}

func (s *Store) markIdleWakePanesMissing(ctx context.Context, seen map[string]struct{}, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT pane_id FROM idle_wake_panes WHERE agent_status!='unknown'`)
	if err != nil {
		return err
	}
	var missing []string
	for rows.Next() {
		var pane string
		if err := rows.Scan(&pane); err != nil {
			_ = rows.Close()
			return err
		}
		if _, exists := seen[pane]; !exists {
			missing = append(missing, pane)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, pane := range missing {
		if _, err := tx.ExecContext(ctx, `UPDATE idle_wake_candidates SET decision=?,decision_reason=? WHERE pane_id=? AND decision='' AND settled_at IS NULL`, idleWakeDecisionCancelled, "pane_missing", pane); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE idle_wake_panes SET agent_status='unknown',episode_seq=state_change_seq+1,state_change_seq=state_change_seq+1,changed_at=? WHERE pane_id=? AND agent_status!='unknown'`, at.UTC().UnixMilli(), pane); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func scanIdleWakeCandidate(rows *sql.Rows) (idleWakeCandidate, error) {
	var candidate idleWakeCandidate
	var sequence, episode, changedAt, dueAt, settledAt int64
	if err := rows.Scan(&candidate.PaneID, &sequence, &episode, &candidate.WorkspaceID, &candidate.Label, &candidate.Status, &changedAt, &dueAt, &settledAt, &candidate.EventID, &candidate.OwnerLane, &candidate.Text, &candidate.JobID); err != nil {
		return idleWakeCandidate{}, err
	}
	candidate.StateChangeSeq = uint64(sequence)
	if episode == 0 {
		episode = sequence
	}
	candidate.EpisodeSeq = uint64(episode)
	candidate.ChangedAt = time.UnixMilli(changedAt).UTC()
	candidate.DueAt = time.UnixMilli(dueAt).UTC()
	candidate.SettledAt = time.UnixMilli(settledAt).UTC()
	return candidate, nil
}

func (s *Store) idleWakeCandidatesReady(ctx context.Context, now time.Time, advanceSettle bool) ([]idleWakeCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if advanceSettle {
		// Only a currently eligible state can cross the settle boundary. A flap
		// is cancelled synchronously by Observe; this join is the restart-safe
		// guard. Recovery-only scans deliberately skip this update until herdr
		// has supplied a current observation in this process.
		if _, err = tx.ExecContext(ctx, `UPDATE idle_wake_candidates SET settled_at=due_at
		 WHERE decision='' AND settled_at IS NULL AND due_at<=? AND EXISTS (
		  SELECT 1 FROM idle_wake_panes p WHERE p.pane_id=idle_wake_candidates.pane_id AND p.agent_status IN ('idle','done')
		 )`, now.UnixMilli()); err != nil {
			return nil, err
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT pane_id,state_change_seq,episode_seq,workspace_id,label,agent_status,changed_at,due_at,settled_at,event_id,owner_lane,text,job_id
	 FROM idle_wake_candidates WHERE decision='' AND settled_at IS NOT NULL AND (route_requested_at IS NULL OR route_requested_at<=?) ORDER BY settled_at,pane_id,state_change_seq`, now.Add(-idleWakeRouteRetry).UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []idleWakeCandidate
	for rows.Next() {
		candidate, scanErr := scanIdleWakeCandidate(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return candidates, nil
}

func (s *Store) dueIdleWakeCandidates(ctx context.Context, now time.Time) ([]idleWakeCandidate, error) {
	return s.idleWakeCandidatesReady(ctx, now, true)
}

func (s *Store) settledIdleWakeCandidates(ctx context.Context, now time.Time) ([]idleWakeCandidate, error) {
	return s.idleWakeCandidatesReady(ctx, now, false)
}

func (s *Store) markIdleWakeRouteRequested(ctx context.Context, eventID string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE idle_wake_candidates SET route_requested_at=? WHERE event_id=? AND decision=''`, at.UnixMilli(), eventID)
	return err
}

func (s *Store) decideIdleWakeRoute(ctx context.Context, decision hubIdleWakeRouteEvent) (idleWakeCandidate, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return idleWakeCandidate{}, false, err
	}
	defer tx.Rollback()
	var existing, pane string
	if err := tx.QueryRowContext(ctx, `SELECT decision,pane_id FROM idle_wake_candidates WHERE event_id=? AND settled_at IS NOT NULL`, decision.EventID).Scan(&existing, &pane); err == sql.ErrNoRows {
		return idleWakeCandidate{}, false, nil
	} else if err != nil {
		return idleWakeCandidate{}, false, err
	}
	if pane != decision.Pane || existing != "" {
		return idleWakeCandidate{}, false, nil
	}
	if !decision.Eligible {
		if _, err := tx.ExecContext(ctx, `UPDATE idle_wake_candidates SET decision=?,decision_reason=? WHERE event_id=? AND decision=''`, idleWakeDecisionSuppressed, decision.Reason, decision.EventID); err != nil {
			return idleWakeCandidate{}, false, err
		}
	} else if _, err := tx.ExecContext(ctx, `UPDATE idle_wake_candidates SET decision=?,owner_lane=?,text=?,job_id=? WHERE event_id=? AND decision=''`, idleWakeDecisionAssigned, decision.Lane, decision.Text, decision.JobID, decision.EventID); err != nil {
		return idleWakeCandidate{}, false, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT pane_id,state_change_seq,episode_seq,workspace_id,label,agent_status,changed_at,due_at,settled_at,event_id,owner_lane,text,job_id FROM idle_wake_candidates WHERE event_id=?`, decision.EventID)
	if err != nil {
		return idleWakeCandidate{}, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return idleWakeCandidate{}, false, errors.New("idle-wake route decision disappeared")
	}
	candidate, err := scanIdleWakeCandidate(rows)
	if err != nil {
		return idleWakeCandidate{}, false, err
	}
	if err := rows.Close(); err != nil {
		return idleWakeCandidate{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return idleWakeCandidate{}, false, err
	}
	return candidate, true, nil
}

func (s *Store) assignedIdleWakeCandidates(ctx context.Context) ([]idleWakeCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT pane_id,state_change_seq,episode_seq,workspace_id,label,agent_status,changed_at,due_at,settled_at,event_id,owner_lane,text,job_id FROM idle_wake_candidates WHERE decision=? AND materialized_at IS NULL ORDER BY settled_at,pane_id,state_change_seq`, idleWakeDecisionAssigned)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []idleWakeCandidate
	for rows.Next() {
		candidate, scanErr := scanIdleWakeCandidate(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

// suppressedIdleWakeCandidates returns settled candidates whose wake the route
// suppressed, whatever the reason, that the quota observer has not read yet and
// whose pane is still in the idle episode they describe. Suppression is about
// waking, not reading: a suppressed candidate gets no event, so without this
// read a worker's quota stop on a design-lane, ambiguous_owner or
// parentless_lane pane was never observed (hk 4233, hk 4507). The
// quota_stop_decisions row keyed by event_id makes each candidate a one-time
// read; the episode join drops candidates of panes that moved on.
func (s *Store) suppressedIdleWakeCandidates(ctx context.Context) ([]idleWakeCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT c.pane_id,c.state_change_seq,COALESCE(NULLIF(c.episode_seq,0),c.state_change_seq),c.workspace_id,c.label,c.agent_status,c.changed_at,c.due_at,c.settled_at,c.event_id,c.owner_lane,c.text,c.job_id FROM idle_wake_candidates c JOIN idle_wake_panes p ON p.pane_id=c.pane_id AND CASE WHEN p.episode_seq=0 THEN p.state_change_seq ELSE p.episode_seq END=CASE WHEN c.episode_seq=0 THEN c.state_change_seq ELSE c.episode_seq END AND p.agent_status IN ('idle','done') WHERE c.decision=? AND c.settled_at IS NOT NULL AND c.event_id NOT IN (SELECT event_id FROM quota_observations) ORDER BY c.settled_at,c.pane_id,c.state_change_seq`, idleWakeDecisionSuppressed)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []idleWakeCandidate
	for rows.Next() {
		candidate, scanErr := scanIdleWakeCandidate(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

func (s *Store) ensureQuotaObservation(ctx context.Context, c idleWakeCandidate) error {
	episode := c.EpisodeSeq
	if episode == 0 {
		episode = c.StateChangeSeq
	}
	// A route decision is already settled: its observation is due at the next
	// available read, even if the candidate's settle clock is ahead of now.
	due := int64(0)
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO quota_observations(event_id,pane_id,workspace_id,label,agent_status,state_change_seq,episode_seq,changed_at,due_at,created) VALUES(?,?,?,?,?,?,?,?,?,?)`, c.EventID, c.PaneID, c.WorkspaceID, c.Label, c.Status, int64(c.StateChangeSeq), int64(episode), c.ChangedAt.UnixMilli(), due, c.ChangedAt.UnixMilli())
	return err
}

func (s *Store) markIdleWakeMaterialized(ctx context.Context, eventID string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE idle_wake_candidates SET materialized_at=? WHERE event_id=? AND decision=?`, at.UnixMilli(), eventID, idleWakeDecisionAssigned)
	return err
}

func (m *idleWakeManager) Tick(ctx context.Context, at time.Time) {
	m.tick(ctx, at, true)
}

// RetrySettled recovers only decisions that had already crossed the settle
// boundary. It is safe while herdr is unavailable: an unverified, merely-due
// candidate cannot become settled through this path.
func (m *idleWakeManager) RetrySettled(ctx context.Context, at time.Time) {
	m.tick(ctx, at, false)
}

func (m *idleWakeManager) tick(ctx context.Context, at time.Time, advanceSettle bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if at.IsZero() {
		at = m.now()
	}
	at = at.UTC()
	m.flushSuppressionLogLocked(at)
	var candidates []idleWakeCandidate
	var err error
	if advanceSettle {
		candidates, err = m.store.dueIdleWakeCandidates(ctx, at)
	} else {
		candidates, err = m.store.settledIdleWakeCandidates(ctx, at)
	}
	if err != nil {
		m.logger.Warn("idle-wake settle scan unavailable")
		return
	}
	for _, candidate := range candidates {
		if m.request(idleWakeRouteRequestFor(candidate)) {
			if err := m.store.markIdleWakeRouteRequested(ctx, candidate.EventID, at); err != nil {
				m.logger.Warn("idle-wake route request was not recorded")
			}
		}
	}
	m.materializeAssigned(ctx, at)
	if m.quota != nil {
		m.quota.tick(ctx, at, advanceSettle)
	}
}

func (m *idleWakeManager) ApplyRoute(ctx context.Context, decision hubIdleWakeRouteEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !validHubIdleWakeRouteEvent(decision) {
		m.logger.Warn("idle-wake route decision rejected")
		return
	}
	candidate, recorded, err := m.store.decideIdleWakeRoute(ctx, decision)
	if err != nil {
		m.logger.Warn("idle-wake route decision was not recorded")
		return
	}
	at := m.now().UTC()
	if recorded && m.quota != nil {
		if err := m.store.ensureQuotaObservation(ctx, candidate); err != nil {
			m.logger.Warn("quota observation was not recorded")
		}
	}
	if !decision.Eligible && decision.Reason != idleWakeReasonDesignLane {
		// A design-lane suppression is the hub's class and is logged there once
		// per event; the node's aggregate WARN tally is for routes the hub could
		// not resolve, not for lanes that deliberately hear no wake (hk 3410).
		m.recordSuppressionLocked(decision.Reason, at)
	}
	m.materializeAssigned(ctx, at)
	if m.quota != nil {
		m.quota.drainObservations(ctx, at)
	}
}

// recordSuppressionLocked tallies one suppressed idle-wake candidate by
// reason. The decision itself already landed as a DB row via
// decideIdleWakeRoute above -- this only makes it countable outside the DB
// too, without changing which candidates get suppressed. Caller holds m.mu.
func (m *idleWakeManager) recordSuppressionLocked(reason string, at time.Time) {
	if m.suppressWindowStart.IsZero() {
		m.suppressWindowStart = at
	}
	m.suppressCounts[reason]++
	m.flushSuppressionLogLocked(at)
}

// flushSuppressionLogLocked emits one aggregated log line per
// idleWakeSuppressionLogWindow summarizing suppressions tallied since the
// last flush, then resets the window. A window with zero suppressions emits
// nothing, so quiet periods stay quiet. Caller holds m.mu.
func (m *idleWakeManager) flushSuppressionLogLocked(at time.Time) {
	if len(m.suppressCounts) == 0 || at.Sub(m.suppressWindowStart) < idleWakeSuppressionLogWindow {
		return
	}
	total := 0
	args := make([]any, 0, 2*len(m.suppressCounts)+6)
	for _, reason := range []string{idleWakeReasonUnknown, idleWakeReasonAmbiguous, idleWakeReasonParentless, idleWakeReasonInvalid} {
		count, ok := m.suppressCounts[reason]
		if !ok {
			continue
		}
		args = append(args, reason, count)
		total += count
	}
	args = append([]any{"total", total}, args...)
	args = append(args, "since", m.suppressWindowStart.UTC().Format(time.RFC3339), "until", at.UTC().Format(time.RFC3339))
	m.logger.Warn("idle-wake suppressed wake candidates", args...)
	m.suppressCounts = make(map[string]int)
	m.suppressWindowStart = at
}

// materializeAssigned publishes the idle-wake of assigned candidates
// independently of quota observation (which lives in quota_observations), and
// transfers assigned/suppressed candidates into that journal first.
func (m *idleWakeManager) materializeAssigned(ctx context.Context, at time.Time) {
	if m.quota != nil {
		m.observeSuppressed(ctx, at)
	}
	candidates, err := m.store.assignedIdleWakeCandidates(ctx)
	if err != nil {
		m.logger.Warn("idle-wake materialization scan unavailable")
		return
	}
	for _, candidate := range candidates {
		if m.quota != nil {
			if err := m.store.ensureQuotaObservation(ctx, candidate); err != nil {
				m.logger.Warn("quota observation was not recorded")
			}
		}
		record := emitRecord{NotifyType: "idle-wake", Type: "lane.event", Epoch: 1, CreatedAt: candidate.ChangedAt.UTC().Format(time.RFC3339Nano), OwnerLane: candidate.OwnerLane, Label: candidate.Label, PaneID: candidate.PaneID, EventID: candidate.EventID, Text: candidate.Text}
		if _, err := m.writeRecord(m.inboxRoot, record); err != nil {
			m.logger.Warn("idle-wake durable event file unavailable")
			continue
		}
		event := hubScannedRelayEvent{NotifyType: "idle-wake", Kind: "lane.event", HubActiveJob: HubActiveJob{JobID: laneEventTransportID(candidate.OwnerLane, candidate.EventID), Epoch: 1, OwnerLane: candidate.OwnerLane, Label: candidate.Label}, PaneID: candidate.PaneID, EventID: candidate.EventID, Text: candidate.Text}
		m.enqueue(event)
		if err := m.store.markIdleWakeMaterialized(ctx, candidate.EventID, at); err != nil {
			m.logger.Warn("idle-wake materialization was not recorded")
		}
	}
}

// observeSuppressed transfers suppressed idle-wake candidates into the
// quota observation journal. It does not read the screen itself: the journal
// retries quota observation independently of idle-wake delivery.
func (m *idleWakeManager) observeSuppressed(ctx context.Context, _ time.Time) {
	candidates, err := m.store.suppressedIdleWakeCandidates(ctx)
	if err != nil {
		m.logger.Warn("idle-wake suppressed quota scan unavailable")
		return
	}
	for _, candidate := range candidates {
		if err := m.store.ensureQuotaObservation(ctx, candidate); err != nil {
			m.logger.Warn("quota observation was not recorded")
		}
	}
}

type idleWakeOwnerResolution struct {
	Lane, JobID, Label, Reason string
}

const (
	idleWakeReasonUnknown    = "unknown_owner"
	idleWakeReasonAmbiguous  = "ambiguous_owner"
	idleWakeReasonParentless = "parentless_lane"
	idleWakeReasonInvalid    = "invalid_route"
	// idleWakeReasonDesignLane suppresses a wake whose resolved owner lane is a
	// design-session lane: those lanes hear decisions and failures only (hk
	// 3410). The hub classifies the lane and logs one DEBUG line per event; the
	// node records the suppression without its aggregate WARN tally.
	idleWakeReasonDesignLane = "design_lane"
)

func validIdleWakeDecisionReason(reason string) bool {
	switch reason {
	case idleWakeReasonUnknown, idleWakeReasonAmbiguous, idleWakeReasonParentless, idleWakeReasonInvalid, idleWakeReasonDesignLane:
		return true
	default:
		return false
	}
}

func (h *HubServer) resolveIdleWakeOwner(machineID, pane string) idleWakeOwnerResolution {
	// Direct ownership comes from the existing hot-loaded reportRelayRoute
	// Machine/Pane/Parent fields. The fallback is the latest authenticated
	// heartbeat's hubNodeRecord.activeJobs, originally proven by
	// scanHubActiveJobsWithPanes from job.claimed plus job.spawned metadata.
	routes, err := loadReportRelayRoutesResult(h.reportRelayPath)
	if err != nil {
		return idleWakeOwnerResolution{Reason: idleWakeReasonInvalid}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	var direct []string
	for lane, route := range routes {
		if !route.Sink && route.Machine == machineID && route.Pane == pane {
			direct = append(direct, lane)
		}
	}
	if len(direct) > 1 {
		return idleWakeOwnerResolution{Reason: idleWakeReasonAmbiguous}
	}
	if len(direct) == 1 {
		route := routes[direct[0]]
		if route.Parent == "" {
			return idleWakeOwnerResolution{Reason: idleWakeReasonParentless}
		}
		if _, exists := routes[route.Parent]; !exists || !validLaneReference(route.Parent) {
			return idleWakeOwnerResolution{Reason: idleWakeReasonInvalid}
		}
		return idleWakeOwnerResolution{Lane: route.Parent, Label: direct[0]}
	}
	record := h.nodes[machineID]
	if record == nil {
		return idleWakeOwnerResolution{Reason: idleWakeReasonUnknown}
	}
	var matches []HubActiveJob
	for _, job := range record.activeJobs {
		if job.Pane == pane && job.OwnerLane != "" {
			matches = append(matches, job)
		}
	}
	if len(matches) == 0 {
		return idleWakeOwnerResolution{Reason: idleWakeReasonUnknown}
	}
	if len(matches) > 1 {
		return idleWakeOwnerResolution{Reason: idleWakeReasonAmbiguous}
	}
	job := matches[0]
	if _, exists := routes[job.OwnerLane]; !exists || !validLaneReference(job.OwnerLane) {
		return idleWakeOwnerResolution{Reason: idleWakeReasonInvalid}
	}
	return idleWakeOwnerResolution{Lane: job.OwnerLane, JobID: job.JobID, Label: job.AgentLabel}
}

// idleWakeRoute resolves one settled candidate and applies the hub's
// design-lane class. A design lane receives no idle-wake at all, so the node is
// told to suppress the candidate and never emits an event, an injection or an
// inbox item. Every other decision is unchanged.
func (h *HubServer) idleWakeRoute(machineID string, request idleWakeRouteRequest) hubIdleWakeRouteEvent {
	resolution := h.resolveIdleWakeOwner(machineID, request.Pane)
	if resolution.Lane != "" && h.inbox != nil && h.inbox.policy.designLane(resolution.Lane) {
		h.logger.Debug("idle-wake suppressed for design lane", "lane", resolution.Lane, "pane", request.Pane, "event_id", request.EventID)
		resolution = idleWakeOwnerResolution{Reason: idleWakeReasonDesignLane}
	}
	return idleWakeRouteDecision(request, resolution)
}

func idleWakeRouteText(request idleWakeRouteRequest, resolution idleWakeOwnerResolution) string {
	label := request.Label
	if label == "" {
		label = resolution.Label
	}
	wake := struct {
		Kind           string `json:"kind"`
		Pane           string `json:"pane"`
		Label          string `json:"label,omitempty"`
		State          string `json:"state"`
		ChangedAt      string `json:"changed_at"`
		StateChangeSeq uint64 `json:"state_change_seq"`
		JobID          string `json:"job_id,omitempty"`
	}{Kind: "idle-wake", Pane: request.Pane, Label: label, State: request.State, ChangedAt: request.ChangedAt, StateChangeSeq: request.StateChangeSeq, JobID: resolution.JobID}
	encoded, _ := json.Marshal(wake)
	if len(encoded) > laneEventTextLimit {
		// Label is optional display context and the only field whose JSON
		// escaping can expand enough to exceed the direct-lane bound. Dropping
		// it keeps the durable text both bounded and valid JSON.
		wake.Label = ""
		encoded, _ = json.Marshal(wake)
	}
	return string(encoded)
}

func validHubIdleWakeRouteEvent(event hubIdleWakeRouteEvent) bool {
	if event.Type != "idle-wake.route" || !validIdleWakePane(event.Pane) || !validLaneEventID(event.EventID) {
		return false
	}
	if event.Eligible {
		return validLaneReference(event.Lane) && validLaneEventText(event.Text) && len(event.Text) <= laneEventTextLimit && event.Reason == "" && (event.JobID == "" || hubJobIDPattern.MatchString(event.JobID))
	}
	return event.Lane == "" && event.Text == "" && event.JobID == "" && validIdleWakeDecisionReason(event.Reason)
}

func idleWakeRouteDecision(request idleWakeRouteRequest, resolution idleWakeOwnerResolution) hubIdleWakeRouteEvent {
	decision := hubIdleWakeRouteEvent{Type: "idle-wake.route", EventID: request.EventID, Pane: request.Pane}
	if resolution.Lane == "" {
		decision.Reason = resolution.Reason
		return decision
	}
	decision.Eligible, decision.Lane, decision.JobID = true, resolution.Lane, resolution.JobID
	decision.Text = idleWakeRouteText(request, resolution)
	return decision
}

func decodeIdleWakeRouteRequest(payload []byte) (idleWakeRouteRequest, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || len(fields) < 5 || len(fields) > 7 {
		return idleWakeRouteRequest{}, false
	}
	for name := range fields {
		if name != "event_id" && name != "pane" && name != "workspace_id" && name != "label" && name != "state" && name != "changed_at" && name != "state_change_seq" {
			return idleWakeRouteRequest{}, false
		}
	}
	var request idleWakeRouteRequest
	if json.Unmarshal(payload, &request) != nil || !validIdleWakeRouteRequest(request) {
		return idleWakeRouteRequest{}, false
	}
	return request, true
}
