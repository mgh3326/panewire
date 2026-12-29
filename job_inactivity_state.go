package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"
)

// stallSafetyState stores the start and examination status of the current
// uninterrupted inactive episode. A busy foreground command starts a fresh
// interval; a later return to work removes the episode altogether.
type stallSafetyState struct{ store *Store }

func newStallSafetyState(store *Store) (*stallSafetyState, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	_, err := store.db.Exec(`CREATE TABLE IF NOT EXISTS stall_safety_episodes (job TEXT NOT NULL, pane TEXT NOT NULL, attempt TEXT NOT NULL, since_ms INTEGER NOT NULL, state_seq INTEGER NOT NULL, examined INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(job,pane))`)
	if err != nil {
		return nil, err
	}
	_, err = store.db.Exec(`CREATE TABLE IF NOT EXISTS stall_safety_examinations (id INTEGER PRIMARY KEY AUTOINCREMENT, job TEXT NOT NULL, pane TEXT NOT NULL, attempt TEXT NOT NULL, since_ms INTEGER NOT NULL, screen TEXT NOT NULL, explanation TEXT NOT NULL, details TEXT NOT NULL DEFAULT '', hk_done INTEGER NOT NULL DEFAULT 0, action_done INTEGER NOT NULL DEFAULT 0, action_result TEXT NOT NULL DEFAULT '', observed_ns INTEGER NOT NULL DEFAULT 0, raised INTEGER NOT NULL DEFAULT 0, legacy_identity INTEGER NOT NULL DEFAULT 0)`)
	if err != nil {
		return nil, err
	}
	for _, column := range []string{"observed_ns INTEGER NOT NULL DEFAULT 0", "raised INTEGER NOT NULL DEFAULT 0", "legacy_identity INTEGER NOT NULL DEFAULT 0"} {
		if _, err := store.db.Exec(`ALTER TABLE stall_safety_examinations ADD COLUMN ` + column); err != nil && !strings.Contains(err.Error(), "duplicate column") {
			return nil, err
		}
	}
	if err := migrateStallExaminationIdentity(store.db); err != nil {
		return nil, err
	}
	if err := migrateStallExaminationWatermarks(store.db); err != nil {
		return nil, err
	}
	if err := ensureStallAccountLookTable(store.db); err != nil {
		return nil, err
	}
	if err := ensureStallIdleTable(store.db); err != nil {
		return nil, err
	}
	return &stallSafetyState{store: store}, nil
}

func migrateStallExaminationIdentity(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(stall_safety_examinations)`)
	if err != nil {
		return err
	}
	var hasID bool
	for rows.Next() {
		var cid, notNull, primaryKey int
		var name, kind string
		var defaultValue sql.NullString
		if err := rows.Scan(&cid, &name, &kind, &notNull, &defaultValue, &primaryKey); err != nil {
			_ = rows.Close()
			return err
		}
		if name == "id" && primaryKey == 1 {
			hasID = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if hasID {
		return nil
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE stall_safety_examinations_new (id INTEGER PRIMARY KEY AUTOINCREMENT, job TEXT NOT NULL, pane TEXT NOT NULL, attempt TEXT NOT NULL, since_ms INTEGER NOT NULL, screen TEXT NOT NULL, explanation TEXT NOT NULL, details TEXT NOT NULL DEFAULT '', hk_done INTEGER NOT NULL DEFAULT 0, action_done INTEGER NOT NULL DEFAULT 0, action_result TEXT NOT NULL DEFAULT '', observed_ns INTEGER NOT NULL DEFAULT 0, raised INTEGER NOT NULL DEFAULT 0, legacy_identity INTEGER NOT NULL DEFAULT 0)`); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO stall_safety_examinations_new(job,pane,attempt,since_ms,screen,explanation,details,hk_done,action_done,action_result,observed_ns,raised,legacy_identity) SELECT job,pane,attempt,since_ms,screen,explanation,details,hk_done,action_done,action_result,observed_ns,raised,1 FROM stall_safety_examinations ORDER BY rowid`); err != nil {
		return err
	}
	if _, err := tx.Exec(`DROP TABLE stall_safety_examinations`); err != nil {
		return err
	}
	if _, err := tx.Exec(`ALTER TABLE stall_safety_examinations_new RENAME TO stall_safety_examinations`); err != nil {
		return err
	}
	return tx.Commit()
}

func migrateStallExaminationWatermarks(db *sql.DB) error {
	rows, err := db.Query(`SELECT id,job,pane,attempt,details,action_result,observed_ns FROM stall_safety_examinations WHERE details<>'' AND (observed_ns=0 OR (raised=0 AND action_done=1))`)
	if err != nil {
		return err
	}
	type prior struct {
		job, pane, attempt, result string
		id, observed               int64
		details                    string
	}
	var candidates []prior
	for rows.Next() {
		var row prior
		if err := rows.Scan(&row.id, &row.job, &row.pane, &row.attempt, &row.details, &row.result, &row.observed); err != nil {
			_ = rows.Close()
			return err
		}
		candidates = append(candidates, row)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, row := range candidates {
		var details stallSafetyDetails
		if err := json.Unmarshal([]byte(row.details), &details); err != nil {
			continue
		}
		observed := row.observed
		if observed == 0 && !details.Observed.IsZero() {
			observed = details.Observed.UnixNano()
		}
		raised := strings.HasPrefix(row.result, "blocked event recorded for ") || row.result == "quota stop submitted to policy"
		if _, err := db.Exec(`UPDATE stall_safety_examinations SET observed_ns=?,raised=CASE WHEN ? THEN 1 ELSE raised END WHERE id=?`, observed, raised, row.id); err != nil {
			return err
		}
	}
	return nil
}

func (s *stallSafetyState) observe(ctx context.Context, job, pane, attempt string, working, busy bool, seq int64, now time.Time, limit time.Duration) (bool, error) {
	return s.observeFrom(ctx, job, pane, attempt, working, busy, seq, now, now, limit)
}

func (s *stallSafetyState) observeFrom(ctx context.Context, job, pane, attempt string, working, busy bool, seq int64, now, started time.Time, limit time.Duration) (bool, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	if working {
		_, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_safety_episodes WHERE job=? AND pane=?`, job, pane)
		return false, err
	}
	if busy {
		_, err := s.store.db.ExecContext(ctx, `INSERT INTO stall_safety_episodes(job,pane,attempt,since_ms,state_seq,examined) VALUES(?,?,?,?,?,0) ON CONFLICT(job,pane) DO UPDATE SET attempt=excluded.attempt,since_ms=excluded.since_ms,state_seq=excluded.state_seq,examined=0`, job, pane, attempt, now.UnixMilli(), seq)
		return false, err
	}
	var since, previousSeq int64
	var previousAttempt string
	var examined int
	err := s.store.db.QueryRowContext(ctx, `SELECT since_ms,state_seq,examined,attempt FROM stall_safety_episodes WHERE job=? AND pane=?`, job, pane).Scan(&since, &previousSeq, &examined, &previousAttempt)
	if err == sql.ErrNoRows {
		_, err = s.store.db.ExecContext(ctx, `INSERT INTO stall_safety_episodes(job,pane,attempt,since_ms,state_seq) VALUES(?,?,?,?,?)`, job, pane, attempt, started.UnixMilli(), seq)
		return err == nil && now.After(started.Add(limit)), err
	}
	if err != nil {
		return false, err
	}
	if attempt != previousAttempt || (seq != previousSeq && examined == 0) {
		_, err := s.store.db.ExecContext(ctx, `UPDATE stall_safety_episodes SET attempt=?,since_ms=?,state_seq=?,examined=0 WHERE job=? AND pane=?`, attempt, started.UnixMilli(), seq, job, pane)
		return err == nil && now.After(started.Add(limit)), err
	}
	if started.Before(now) && started.UnixMilli() > since {
		_, err := s.store.db.ExecContext(ctx, `UPDATE stall_safety_episodes SET since_ms=?,state_seq=?,examined=0 WHERE job=? AND pane=?`, started.UnixMilli(), seq, job, pane)
		return err == nil && now.After(started.Add(limit)), err
	}
	if seq != previousSeq {
		_, err := s.store.db.ExecContext(ctx, `UPDATE stall_safety_episodes SET state_seq=? WHERE job=? AND pane=?`, seq, job, pane)
		return false, err
	}
	return examined == 0 && now.After(time.UnixMilli(since).Add(limit)), nil
}

// markWorking ends the pane's episodes on a confirmed working event, so the
// next idle stretch starts a new episode. It also drops the account look: a
// look that outlived a brief working spell would hide the new episode's notice,
// and the idle stretch's row, whose command ages and logged reasons are over.
func (s *stallSafetyState) markWorking(ctx context.Context, pane string) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	if _, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_safety_episodes WHERE pane=?`, pane); err != nil {
		return err
	}
	if _, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_account_looks WHERE pane=?`, pane); err != nil {
		return err
	}
	_, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_safety_idle WHERE pane=?`, pane)
	return err
}

func (s *stallSafetyState) retainPanes(ctx context.Context, agents []HerdrAgentState) error {
	seen := make(map[string]bool, len(agents))
	for _, agent := range agents {
		seen[agent.PaneID] = true
	}
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	rows, err := s.store.db.QueryContext(ctx, `SELECT pane FROM stall_safety_episodes UNION SELECT pane FROM stall_safety_idle`)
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
		if !seen[pane] {
			missing = append(missing, pane)
		}
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return err
	}
	for _, pane := range missing {
		if _, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_safety_episodes WHERE pane=?`, pane); err != nil {
			return err
		}
		if _, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_safety_idle WHERE pane=?`, pane); err != nil {
			return err
		}
	}
	return nil
}

func (s *stallSafetyState) episodeSequence(ctx context.Context, job, pane, attempt string, since int64) (int64, bool, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	var seq int64
	err := s.store.db.QueryRowContext(ctx, `SELECT state_seq FROM stall_safety_episodes WHERE job=? AND pane=? AND attempt=? AND since_ms=? AND examined=1`, job, pane, attempt, since).Scan(&seq)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	return seq, err == nil, err
}

func (s *stallSafetyState) episodeStart(ctx context.Context, job, pane, attempt string) (int64, bool, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	var since int64
	err := s.store.db.QueryRowContext(ctx, `SELECT since_ms FROM stall_safety_episodes WHERE job=? AND pane=? AND attempt=? AND examined=0`, job, pane, attempt).Scan(&since)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	return since, err == nil, err
}

// lastExaminationWatermark returns the newest raised notice's scan observation
// for this job attempt. A later idle episode only warrants another non-quota
// examination after a newer delivery or worker lane event.
func (s *stallSafetyState) lastExaminationWatermark(ctx context.Context, job, pane, attempt string) (time.Time, bool, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	var observed int64
	var count int
	if err := s.store.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(observed_ns),0),COUNT(*) FROM stall_safety_examinations WHERE job=? AND pane=? AND attempt=? AND raised=1`, job, pane, attempt).Scan(&observed, &count); err != nil {
		return time.Time{}, false, err
	}
	return time.Unix(0, observed), count != 0, nil
}

// recordExamination saves the bounded, redacted evidence before publishing any
// external effects. The first writer owns the episode's evidence.
func (s *stallSafetyState) recordExamination(ctx context.Context, job, pane, attempt string, since int64, observed time.Time, screen, explanation, details string) (bool, error) {
	screen = stallExaminationExcerpt(redactSecrets(screen))
	explanation = stallExaminationExcerpt(redactSecrets(explanation))
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	tx, err := s.store.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO stall_safety_examinations(job,pane,attempt,since_ms,screen,explanation,details,observed_ns) VALUES(?,?,?,?,?,?,?,?)`, job, pane, attempt, since, screen, explanation, details, observed.UnixNano())
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE stall_safety_episodes SET examined=1 WHERE job=? AND pane=? AND attempt=? AND since_ms=?`, job, pane, attempt, since); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (s *stallSafetyState) markRaised(ctx context.Context, id int64) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `UPDATE stall_safety_examinations SET raised=1 WHERE id=?`, id)
	return err
}
