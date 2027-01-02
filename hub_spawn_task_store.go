package panewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

var errSpawnClaimed = errors.New("job_already_claimed")

type hubSpawnOutcome struct {
	RC      int    `json:"rc"`
	Stage   string `json:"stage"`
	Fix     string `json:"fix,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Host    string `json:"host,omitempty"`
	Pane    string `json:"pane,omitempty"`
	Profile string `json:"profile,omitempty"`
	Model   string `json:"model,omitempty"`
	Role    string `json:"role,omitempty"`
	// Pool and AccountKey are the placement record of the job: what the
	// executing host launched it on. Empty on an operation placed before they
	// were recorded, which the exhausted-pool sweep never touches.
	Pool       string `json:"pool,omitempty"`
	AccountKey string `json:"account_key,omitempty"`
	// E6Arm is the experiment marker the submission carried, kept on the
	// operation record so a run stays visible after the fact.
	E6Arm string `json:"e6_arm,omitempty"`
	// LaneUnregistered: the pane exists but hub lane registration failed.
	LaneUnregistered bool `json:"lane_unregistered,omitempty"`
	// AfterUnresolved marks a SPAWNED notice whose landing followed an
	// unresolved notice of the same attempt (hk 5267). It is set on the notice
	// payload only, never on the stored operation outcome.
	AfterUnresolved bool `json:"after_unresolved,omitempty"`
	Retryable       bool `json:"retryable,omitempty"`
	NodeResult      bool `json:"node_result,omitempty"`
	// CheckoutMode is the node's answer for a checkout spec, "sparse",
	// "full" or "branch" (hk 5098, hk 5118): the stored outcome keeps it for a
	// status read after the immediate spawn answer is gone.
	CheckoutMode string `json:"checkout_mode,omitempty"`
	// QuotaRefresh names the shared quota refresh a timeout waited on and its
	// last recorded failure (hub_quota_refresh.go). It is set only when the
	// deadline expired before any node binding.
	QuotaRefresh *hubSpawnRefreshOutcome `json:"quota_refresh,omitempty"`
	// Tried is what the attempt asked and why each candidate was dropped, so
	// a request that ends without a candidate says what it tried instead of
	// only that time ran out (hk 5456).
	Tried   []hubSpawnTried  `json:"tried,omitempty"`
	StageMS map[string]int64 `json:"stage_ms,omitempty"`
}

// hubSpawnTried is one candidate an attempt asked, and why it was dropped. The
// pool is empty for a placement candidate the fleet layer reports without one.
type hubSpawnTried struct {
	Host   string `json:"host,omitempty"`
	Pool   string `json:"pool,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// String is one list entry: pool and host, then the reason it was dropped.
func (t hubSpawnTried) String() string {
	where := t.Pool
	if t.Host != "" {
		if where != "" {
			where += "/"
		}
		where += t.Host
	}
	if where == "" {
		return t.Reason
	}
	if t.Reason == "" {
		return where
	}
	return where + ": " + t.Reason
}

// mergeTried concatenates tried lists, dropping a later entry that repeats an
// earlier pool/host pair, so a wait and a parked pass that name the same seat
// are listed once.
func mergeTried(lists ...[]hubSpawnTried) []hubSpawnTried {
	var merged []hubSpawnTried
	for _, list := range lists {
		for _, tried := range list {
			if slices.ContainsFunc(merged, func(have hubSpawnTried) bool {
				return have.Host == tried.Host && have.Pool == tried.Pool && have.Reason == tried.Reason
			}) {
				continue
			}
			merged = append(merged, tried)
		}
	}
	return merged
}

// spawnTriedText is the tried list as one readable list, or "" when empty.
func spawnTriedText(tried []hubSpawnTried) string {
	parts := make([]string, 0, len(tried))
	for _, t := range tried {
		parts = append(parts, t.String())
	}
	return strings.Join(parts, "; ")
}

// hubSpawnRefreshWait is one shared quota refresh a request is parked on: the
// machine that measures the pool. It is stored with the operation
// (spawn_operations.refresh_waits) so the link survives a hub restart.
// StartedAt is when this request asked for that refresh: a last outcome seen
// before it belongs to an earlier attempt, not the one the request waited on.
// A link stored without it gates nothing.
type hubSpawnRefreshWait struct {
	Machine   string    `json:"machine"`
	Pool      string    `json:"pool"`
	StartedAt time.Time `json:"started_at,omitzero"`
}

// hubSpawnRefreshOutcome is the last finished attempt for the refresh a timed
// out request waited on. FailedAgoS is set with Reason when it failed;
// SucceededAgoS is set when it finished without a failure, so the timeout can
// tell a failed measurement from one that ran and from one that never ran.
type hubSpawnRefreshOutcome struct {
	Machine       string `json:"machine"`
	Pool          string `json:"pool"`
	Reason        string `json:"reason,omitempty"`
	FailedAgoS    int64  `json:"failed_ago_s,omitempty"`
	SucceededAgoS int64  `json:"succeeded_ago_s,omitempty"`
}

type hubSpawnTask struct {
	Request            fleet.Submission
	Job, Owner, Status string
	// ReplacedFrom is the job a quota-stop successor replaces (hk 5300). Empty
	// for every other spawn: the column is NULL there.
	ReplacedFrom string
	// ReplacedReason is "claim" when the claim itself wrote replaced_from (a
	// quota-stop or hand-over successor), and empty for a row whose replaced_from
	// was derived from its name by the startup backfill: a derived lineage is no
	// proof that the job replaced anything (hk 5690). A terminal pane-less
	// ladder checkout can carry ladderCheckoutStaleReason without lineage.
	ReplacedReason string
	// OpenDispatches and QueuedSpawns are the node's queue as this attempt's
	// first scheduling pass counted it (hk 7125): the in-flight dispatches, and
	// the other operations on the same machine in flight or waiting ahead. -1
	// (the column default) means no pass recorded them.
	OpenDispatches, QueuedSpawns int
	Created, Deadline            time.Time
	// Expires is the request's time limit (hk 4660): past it, a request whose
	// start is not unproven ends given_up. Zero on a row from before the
	// column: such a row is never given up.
	Expires time.Time
	// ConditionsMet is when the queue last saw every start condition hold
	// (hk 4736). Zero means the row never passed the queue; a conditioned row
	// with zero here is never launched, whatever status it reached.
	ConditionsMet time.Time
	// ConditionResult is the last start-condition evaluation of a waiting row,
	// so GET /v1/spawns shows why it still waits.
	ConditionResult fleet.StartConditionResult
	// LastRun is when a coordinator worker last took the request (zero: never).
	LastRun time.Time
	// Placed is when the request was bound to its node, the decision the
	// placement count rests on (zero: never bound).
	Placed  time.Time
	Attempt int
	// PlacedAccountKey and PlacedAttempt are the in-flight occupancy of the
	// attempt: the account (and the attempt number) the bind chose, cleared
	// by every status change that leaves the attempt (hk 5124). Empty/zero
	// when the attempt holds no seat.
	PlacedAccountKey string
	PlacedAttempt    int
	Node             *hubSpawnRequest
	Outcome          hubSpawnOutcome
	// ClaimedHost survives attempts: handoffkeep binds a claimed job to a host.
	ClaimedHost string
	// RefreshWaits are the shared quota refreshes an unbound attempt parked
	// on. A timeout before binding names them (and their last failure) instead
	// of the queue-starved cause; binding clears them.
	RefreshWaits []hubSpawnRefreshWait
	// Exclusions are definitive host or harness refusals for this request.
	// They carry across its attempts (hk 4661); only a client's replay of an
	// ended request starts them over.
	Exclusions []hubSpawnExclusion
	// ParkReason and NextCheck park an accepted row no candidate can take now
	// (hk 4661, hub_spawn_park.go): placement skips it until NextCheck or an
	// event that wakes its reason. FailedAttempts counts its failed launches
	// for the re-placement back-off.
	ParkReason     string
	NextCheck      time.Time
	FailedAttempts int
	// ParkSince is when the request's current wait began, kept across its
	// re-parks and binds and restarted by a new attempt; ParkPriority is its
	// bound task's hk priority read for that wait (-1: not read yet). The
	// durable owner-notice marker (hk 4662) is ParkJudgedReason — the park
	// reason set the pass last judged — and ParkNoticeAt, when the owner was
	// told. ParkDeskNoticeReason is the needs-person desk-notice marker (hk
	// 7320). Both key their durable judgement by reason set across restarts.
	ParkSince            time.Time
	ParkPriority         int
	ParkNoticeAt         time.Time
	ParkJudgedReason     string
	ParkDeskNoticeReason string
	// ParkReasonSince is when the current park reason set started: the wait
	// start on the first park, then the moment the stored set changed. The
	// fleet page's "since" reads it (hk 7319).
	ParkReasonSince time.Time
	// ParkPriorityFailures counts the passes that could not read the task for
	// this wait, so a row hk will not answer for leaves the candidate page
	// instead of blocking it forever.
	ParkPriorityFailures int
	// ClaimResult is the node refusal that proved an hk job claim on
	// ClaimedHost (hk 4661): written once, never by a later pre-claim
	// refusal or not-started attestation. A request with one ends with it.
	ClaimResult *hubSpawnOutcome
	// Tried is what the parked pass asked and why each candidate was dropped
	// (hk 5456). A parked row keeps it (spawn_operations.tried), so a request
	// that reaches its limit while parked still names what it tried. It is
	// cleared when the attempt ends or binds.
	Tried []hubSpawnTried
}

type hubSpawnExclusion struct {
	Machine string `json:"machine"`
	Profile string `json:"profile,omitempty"`
	Reason  string `json:"reason"`
	RC      int    `json:"rc"`
	// ExpiresMS is when a host-local refusal (nextHostRefusals) stops ruling its
	// host out, in Unix milliseconds. Zero rules it out for the request's life.
	// It is stored with the row, so the expiry survives a hub restart (hk 5214).
	ExpiresMS int64 `json:"expires_ms,omitempty"`
	// Pool is the quota band a full-quota refusal ruled out (devin-free,
	// claude, ...). The request's next attempt excludes it from selection
	// (--exclude-pool) until the exclusion expires: the refusal's reset, or
	// the request's life when the refusal names none (hk 5358). Empty for
	// every other refusal.
	Pool string `json:"pool,omitempty"`
	// Account is the account the refused seat ran on, when the placement pass
	// recorded one. It is evidence for the refusal text: a quota refusal of an
	// account-scoped pool excludes the seat (and, for CommandCode credit, the
	// account mark), never the pool's other accounts.
	Account string `json:"account,omitempty"`
}

// liveAt reports whether the exclusion still rules its host (or profile) out
// at now. An exclusion with no expiry always does.
func (e hubSpawnExclusion) liveAt(now time.Time) bool {
	return e.ExpiresMS == 0 || now.UnixMilli() < e.ExpiresMS
}

// liveExclusions returns the exclusions that still rule a host out at now.
func liveExclusions(exclusions []hubSpawnExclusion, now time.Time) []hubSpawnExclusion {
	live := make([]hubSpawnExclusion, 0, len(exclusions))
	for _, excluded := range exclusions {
		if excluded.liveAt(now) {
			live = append(live, excluded)
		}
	}
	return live
}

func (s *laneInboxStore) ensureSpawnTasks() error {
	if !s.dialect.ownsSchema() {
		// The schema is migrated; the outboxes still reconcile with the history
		// at every start (hk 5298).
		ctx, done := s.opWithin(s.life, laneInboxStartupTimeout)
		defer done()
		// replaced_from is backfilled at every start, not only by migration
		// 0031: a rollback to a binary that predates the column writes "-q<n>"
		// rows with NULL, and a later upgrade must mark them too (hk 5300).
		if err := s.backfillSpawnReplacedFrom(ctx); err != nil {
			return err
		}
		// The park reason set's start is hk 7319's column; a row parked before
		// it keeps its wait start, the closest answer that is never later than
		// the reason set.
		if err := s.backfillSpawnParkReasonSince(ctx); err != nil {
			return err
		}
		// The columns come from a migration file; the values of rows bound
		// before them are decoded in Go, once (hk 6433).
		if err := s.backfillSpawnBoundMachines(s.life); err != nil {
			return err
		}
		// Before the hub takes an idle wake (hk 6820).
		if err := s.markEarlierObligationCopies(s.life); err != nil {
			return err
		}
		if err := s.reconcileSpawnQueue(ctx); err != nil {
			return err
		}
		// And at every start, the columns of the attempts in flight are
		// repaired (hk 6433), read through the queue reconciled above.
		if err := s.repairSpawnBoundMachines(s.life); err != nil {
			return err
		}
		return s.reconcileSpawnOutboxes(ctx)
	}
	ctx, done := s.op(s.life)
	defer done()
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS spawn_operations (request_id TEXT PRIMARY KEY,job TEXT NOT NULL,owner TEXT NOT NULL,fingerprint TEXT NOT NULL,payload TEXT NOT NULL,status TEXT NOT NULL,created_ms BIGINT NOT NULL,deadline_ms BIGINT NOT NULL,node_id TEXT UNIQUE,node_payload TEXT NOT NULL DEFAULT '',result TEXT NOT NULL DEFAULT '{}',trace_recorded INTEGER NOT NULL DEFAULT 0,last_run_ms BIGINT NOT NULL DEFAULT 0,attempt INTEGER NOT NULL DEFAULT 1,conditions_met_ms BIGINT NOT NULL DEFAULT 0,condition_result TEXT NOT NULL DEFAULT '',terminal_ms BIGINT NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS spawn_reservations (job TEXT PRIMARY KEY,request_id TEXT NOT NULL UNIQUE,task_role TEXT UNIQUE)`,
		`CREATE TABLE IF NOT EXISTS spawn_notifications (event_id TEXT PRIMARY KEY,request_id TEXT NOT NULL,job TEXT NOT NULL,owner TEXT NOT NULL,result TEXT NOT NULL,created_ms BIGINT NOT NULL,delivered INTEGER NOT NULL DEFAULT 0,telemetry_recorded INTEGER NOT NULL DEFAULT 0)`,
		spawnAttemptGrantsTable,
		spawnAttemptStartByTable,
		`CREATE TABLE IF NOT EXISTS spawn_placement_snapshots (request_id TEXT NOT NULL,attempt INTEGER NOT NULL,payload TEXT NOT NULL,recorded INTEGER NOT NULL DEFAULT 0,delivery TEXT NOT NULL DEFAULT '',PRIMARY KEY(request_id,attempt))`,
		`CREATE TABLE IF NOT EXISTS quota_refresh_attempts (machine TEXT NOT NULL,pool TEXT NOT NULL,outcome TEXT NOT NULL,seen_ms BIGINT NOT NULL,PRIMARY KEY(machine,pool))`,
		`CREATE TABLE IF NOT EXISTS launch_fault_episodes (machine TEXT NOT NULL,reason TEXT NOT NULL,generation BIGINT NOT NULL,active INTEGER NOT NULL,event_id TEXT NOT NULL,payload TEXT NOT NULL,delivered INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(machine,reason,generation))`,
		`CREATE TABLE IF NOT EXISTS launch_fault_episode_locks (machine TEXT PRIMARY KEY)`,
		spawnQueueTable,
		spawnQueueNextCheckIndex,
		taskFailNoticeOutboxTable,
		taskFailNoticeOutboxIndex,
		ladderDeferralTable,
	} {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	// Stores from before hk 4460 lack the placement columns. A restart restores
	// counts from these two columns, and refresh_waits arrived with hk 4600. The
	// four parked notice columns are hk 4662's; the placed seat columns are hk
	// 5124's, task_fail_notice_ms and task_fail_retry_ms are hk 5137's,
	// replaced_from is hk 5300's, replaced_reason is hk 5690's, trace_history is
	// hk 6074's (mysql: 0030), bound_machine and exclusive are hk 6433's (mysql:
	// 0037), open_dispatches and queued_spawns are hk 7125's (mysql: 0045),
	// park_reason_since_ms is hk 7319's (mysql: 0046) and
	// park_desk_notice_reason is hk 7320's (mysql: 0049).
	for _, column := range []string{`placed_ms BIGINT NOT NULL DEFAULT 0`, `claimed_ms BIGINT NOT NULL DEFAULT 0`, `exclusions TEXT NOT NULL DEFAULT '[]'`, `claimed_host TEXT NOT NULL DEFAULT ''`, `refresh_waits TEXT NOT NULL DEFAULT '[]'`, `tried TEXT NOT NULL DEFAULT '[]'`, `expires_ms BIGINT NOT NULL DEFAULT 0`, `conditions_met_ms BIGINT NOT NULL DEFAULT 0`, `condition_result TEXT NOT NULL DEFAULT ''`, `park_reason TEXT NOT NULL DEFAULT ''`, `next_check_ms BIGINT NOT NULL DEFAULT 0`, `failed_attempts INTEGER NOT NULL DEFAULT 0`, `claim_result TEXT NOT NULL DEFAULT ''`, `park_since_ms BIGINT NOT NULL DEFAULT 0`, `park_priority INTEGER NOT NULL DEFAULT -1`, `park_notice_ms BIGINT NOT NULL DEFAULT 0`, `park_judged_reason TEXT NOT NULL DEFAULT ''`, `park_priority_failures INTEGER NOT NULL DEFAULT 0`, `placed_account_key TEXT NOT NULL DEFAULT ''`, `placed_attempt INTEGER NOT NULL DEFAULT 0`, `task_fail_notice_ms BIGINT NOT NULL DEFAULT 0`, `task_fail_retry_ms BIGINT NOT NULL DEFAULT 0`, `replaced_from TEXT`, `replaced_reason TEXT NOT NULL DEFAULT ''`, `start_receipt_ms BIGINT NOT NULL DEFAULT 0`, `trace_history TEXT NOT NULL DEFAULT '[]'`, `bound_machine TEXT NOT NULL DEFAULT ''`, `exclusive INTEGER NOT NULL DEFAULT 0`, `open_dispatches INTEGER NOT NULL DEFAULT -1`, `queued_spawns INTEGER NOT NULL DEFAULT -1`, `park_reason_since_ms BIGINT NOT NULL DEFAULT 0`, `park_desk_notice_reason TEXT NOT NULL DEFAULT ''`} {
		if _, err := s.db.ExecContext(ctx, `ALTER TABLE spawn_operations ADD COLUMN `+column); err != nil {
			if err := ignoreDuplicateColumn(err); err != nil {
				return err
			}
		}
	}
	if _, err := s.db.ExecContext(ctx, `ALTER TABLE spawn_placement_snapshots ADD COLUMN delivery TEXT NOT NULL DEFAULT ''`); err != nil {
		if err := ignoreDuplicateColumn(err); err != nil {
			return err
		}
	}
	// park_reason_since_ms is hk 7319's (mysql: 0046): a row
	// parked before the column keeps its wait start.
	if err := s.backfillSpawnParkReasonSince(ctx); err != nil {
		return err
	}
	// The retention clocks (hk 5297): when an operation became
	// terminal, and when a pool action became final. Rows final before the
	// column exists are dated at this start, so they keep a full window.
	for _, column := range []string{`ALTER TABLE spawn_operations ADD COLUMN terminal_ms BIGINT NOT NULL DEFAULT 0`, `ALTER TABLE pool_actions ADD COLUMN final_ms BIGINT NOT NULL DEFAULT 0`} {
		if _, err := s.db.ExecContext(ctx, column); err != nil {
			if err := ignoreDuplicateColumn(err); err != nil {
				return err
			}
		}
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE spawn_operations SET terminal_ms=? WHERE terminal_ms=0 AND status IN (`+spawnTerminalStatuses+`)`, time.Now().UTC().UnixMilli()); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE pool_actions SET final_ms=? WHERE final_ms=0 AND phase IN ('done','refused')`, time.Now().UTC().UnixMilli()); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS spawn_operations_terminal ON spawn_operations(terminal_ms) WHERE status IN (`+spawnTerminalStatuses+`)`); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS pool_actions_final ON pool_actions(final_ms) WHERE phase IN ('done','refused')`); err != nil {
		return err
	}
	// The coordinator's periodic spawn scans (hk 4889): each statement reads
	// one small key set, and without an index it read the whole table every
	// tick.
	for _, index := range []string{
		`CREATE INDEX IF NOT EXISTS spawn_notifications_delivered ON spawn_notifications(delivered,created_ms)`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_status ON spawn_operations(status)`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_queue ON spawn_operations(last_run_ms,created_ms,request_id) WHERE status IN ('accepted','bound','dispatching','reconciling','bound_grant','dispatching_grant','reconciling_grant')`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_parked_wake ON spawn_operations(next_check_ms,request_id) WHERE status='accepted' AND node_id IS NULL`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_park_notice ON spawn_operations(park_since_ms,request_id) WHERE status='accepted' AND node_id IS NULL AND park_reason<>''`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_bound_unclaimed ON spawn_operations(placed_ms) WHERE node_id IS NOT NULL AND claimed_ms=0`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_succeeded ON spawn_operations(created_ms DESC,request_id DESC) WHERE status='succeeded'`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_succeeded_run ON spawn_operations(last_run_ms) WHERE status='succeeded'`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_job ON spawn_operations(job)`,
		`CREATE INDEX IF NOT EXISTS spawn_operations_replaced_from ON spawn_operations(replaced_from)`,
		spawnBoundExclusiveIndex,
	} {
		if _, err := s.db.ExecContext(ctx, index); err != nil {
			return err
		}
	}
	if err := s.backfillSpawnReplacedFrom(ctx); err != nil {
		return err
	}
	// A row an older hub left executable with a start condition belongs to
	// the queue now (hk 4736). This is only a fast path for rows written
	// before the executeSpawnTask guard: it never takes a row the ladder owns
	// (staged) or one whose reservation completeSpawn deleted (retryable — the
	// replay path re-creates the reservation, and the guard then waits it).
	// node_id IS NULL keeps a bound legacy row on its own guard; a bound
	// deadline_exceeded row may still be running on its node.
	if _, err := s.db.ExecContext(ctx, `UPDATE spawn_operations SET status='waiting' WHERE status IN ('accepted','deadline_exceeded','deadline_exceeded_grant') AND node_id IS NULL AND conditions_met_ms=0 AND payload LIKE '%"start_conditions":%'`); err != nil {
		return err
	}
	// The spawn-failure task comment mark is hk 5137's: when the sweep judged
	// the row's final failure; the retry column holds a row hk did not take's
	// next attempt. Failed and refused
	// rows that predate the columns are stamped judged once, so the first
	// sweep after deploy does not repost history; rows that turn final later
	// keep mark 0 and post normally. The mark suppresses a repost once its
	// write lands; a hub that stops between the hk post and the mark reposts
	// on the next sweep, so the guarantee is at-least-once across that window.
	if err := s.backfillSpawnTaskFailNotices(ctx, time.Now().UTC()); err != nil {
		return err
	}
	// spawn_queue and task_fail_notice_outbox are hk 5299's.
	// They reconcile with the operations at every start, after the stamp
	// above: a failure that backfill judged has its mark set and is not owed
	// again. Like the outboxes below, the reconcile takes the startup deadline
	// from the store's life.
	if err := s.reconcileSpawnQueueWithin(s.life); err != nil {
		return err
	}
	// Succeeded outcomes' notices written before they were inserted recorded
	// (hk 6283; mysql: 0032).
	if err := s.backfillSucceededSpawnNotices(s.life); err != nil {
		return err
	}
	// Rows bound before bound_machine and exclusive existed get them once
	// (hk 6433), before the coordinator reads them.
	if err := s.backfillSpawnBoundMachines(s.life); err != nil {
		return err
	}
	// Before the hub takes an idle wake (hk 6820). It records a later
	// user_version than the two backfills above, so it follows them.
	if err := s.markEarlierObligationCopies(s.life); err != nil {
		return err
	}
	// And at every start, the columns of the attempts in flight are repaired
	// (hk 6433), read through the queue reconciled above.
	if err := s.repairSpawnBoundMachines(s.life); err != nil {
		return err
	}
	// The placement-record and notice outboxes (hk 5298). They
	// take the startup deadline from the store's life, not what is left of this
	// call's ordinary one: the reconcile reads the history's owed rows.
	return s.ensureSpawnOutboxes(s.life)
}

func (s *laneInboxStore) claimSpawn(parent context.Context, request fleet.Submission, job, owner string, now time.Time) (hubSpawnTask, bool, error) {
	return s.claimSpawnFrom(parent, request, job, owner, now, "")
}

// claimSpawnFrom is claimSpawn for a row that succeeds replacedFrom, a quota-stop
// job (hk 5300). Empty replacedFrom is any other spawn.
func (s *laneInboxStore) claimSpawnFrom(parent context.Context, request fleet.Submission, job, owner string, now time.Time, replacedFrom string) (hubSpawnTask, bool, error) {
	// A request with a start condition waits in the queue (hk 4736): the
	// coordinator releases it to accepted once every predicate holds. This is
	// the only place a conditioned row is created; a later reader must not
	// assume accepted implies the condition was met, because an ungated writer
	// (unbind, replay resume, staged activation) may leave it for the
	// executeSpawnTask guard.
	status := "accepted"
	if len(request.StartConditions) != 0 {
		status = "waiting"
	}
	return s.claimSpawnReplacing(parent, request, job, owner, now, "", "", status, replacedFrom)
}

// claimSpawnReplacing transfers the task role in the same transaction as the
// successor claim, so another worker cannot claim the gap between them. With
// no previousID but a roleKey it claims that role fresh, for a predecessor
// whose own hold is already released.
func (s *laneInboxStore) claimSpawnReplacing(parent context.Context, request fleet.Submission, job, owner string, now time.Time, previousID, roleKey, status, replacedFrom string) (hubSpawnTask, bool, error) {
	// A batch of the old-rows clearing reads the live operations and commits
	// with no claim in between. The wait is not part of the claim's own limit.
	s.claimGate.RLock()
	defer s.claimGate.RUnlock()
	ctx, done := s.op(parent)
	defer done()
	spawn, err := fleet.ValidateSubmission(request)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	sum := sha256.Sum256(raw)
	fingerprint := hex.EncodeToString(sum[:])
	tx, err := s.beginTx(ctx)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	defer tx.Rollback()
	var oldHash, oldOwner string
	err = tx.QueryRowContext(ctx, s.q(`SELECT fingerprint,owner FROM spawn_operations WHERE request_id=?`), request.RequestID).Scan(&oldHash, &oldOwner)
	if err == nil {
		if oldHash != fingerprint || oldOwner != owner {
			return hubSpawnTask{}, false, errSpawnClaimed
		}
		if err = tx.Commit(); err != nil {
			return hubSpawnTask{}, false, err
		}
		task, err := s.spawnTask(parent, request.RequestID)
		return task, false, err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return hubSpawnTask{}, false, err
	}
	// Every spawn producer creates its row here: under a rollback drain none
	// may (hk 4661). A replay of an existing row (above) still answers it, so
	// a staged ladder step or a queued request can settle.
	if s.spawnFrozen {
		return hubSpawnTask{}, false, errSpawnRollbackDrain
	}

	var taskRole any
	if spawn.HoldsTaskRole() {
		taskRole = spawn.RoleKey()
	}
	if previousID != "" {
		result, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_reservations SET task_role=NULL WHERE request_id=? AND task_role=?`), previousID, roleKey)
		if err != nil {
			return hubSpawnTask{}, false, err
		}
		if n, _ := s.dialect.rowsMatched(result); n != 1 {
			return hubSpawnTask{}, false, errSpawnClaimed
		}
		taskRole = roleKey
	} else if roleKey != "" {
		// A role nobody holds (the completed author's, hk 5521) is claimed
		// fresh by a successor that inherits its task and so holds none by its
		// own submission; another holder makes the insert a refused claim.
		taskRole = roleKey
	}
	claimed, err := s.insertOnce(ctx, tx, `INSERT INTO spawn_reservations(job,request_id,task_role) VALUES(?,?,?)`, "", job, request.RequestID, taskRole)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	if !claimed {
		tx.Rollback()
		prior, lookupErr := s.spawnTask(parent, request.RequestID)
		if lookupErr == nil && prior.Owner == owner {
			stored, _ := json.Marshal(prior.Request)
			if bytes.Equal(stored, raw) {
				return prior, false, nil
			}
		}
		return hubSpawnTask{}, false, errSpawnClaimed
	}
	expires := now.Add(fleet.SpawnExpiresFor(spawn.Role, request.ExpiresSeconds))
	deadline := spawnAttemptDeadline(now, request.DeadlineSeconds, expires)
	// replaced_from is NULL for every spawn but a quota-stop successor.
	var replaced any
	replacedReason := ""
	if replacedFrom != "" {
		replaced = replacedFrom
		// Written by this claim, not derived from the job's name: the only lineage
		// quotaLineageHolds accepts (hk 5690).
		replacedReason = "claim"
	}
	_, err = tx.ExecContext(ctx, s.q(`INSERT INTO spawn_operations(request_id,job,owner,fingerprint,payload,status,created_ms,deadline_ms,expires_ms,replaced_from,replaced_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?)`), request.RequestID, job, owner, fingerprint, string(raw), status, now.UnixMilli(), deadline.UnixMilli(), expires.UnixMilli(), replaced, replacedReason)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	if err = s.enqueueSpawn(ctx, tx, request.RequestID); err != nil {
		return hubSpawnTask{}, false, err
	}
	accepted := hubSpawnTask{Request: request, Job: job, Owner: owner, Status: status, ReplacedFrom: replacedFrom, ReplacedReason: replacedReason, Created: now, Deadline: deadline, Expires: expires, Attempt: 1}
	// A successor that may owe its parent's close is armed with the fence
	// generation current when it is accepted, in the same transaction: a
	// request accepted while the switch is off is never armed, so replaying
	// its landing later cannot create an intent (hk 5195).
	if s.landingIntent != nil {
		if landing, ok := s.landingIntent(accepted); ok {
			if err = s.insertSupersedeLanding(ctx, tx, landing, supersedeLandingArmed); err != nil {
				return hubSpawnTask{}, false, err
			}
		}
	}
	if err = s.commitNoting(tx, readSpawnScan); err != nil {
		return hubSpawnTask{}, false, err
	}
	return accepted, true, nil
}

// bindStagedClose freezes the close binding on a staged ladder successor before
// any close is sent (hk 5865). The first binding wins: a stage that has one
// returns it unchanged, so a second step for the same K reuses it.
func (s *laneInboxStore) bindStagedClose(parent context.Context, id string, binding fleet.LadderCloseBinding) (fleet.LadderCloseBinding, error) {
	return s.bindStagedCloseBeforeExpiry(parent, id, binding, nil)
}

var errStagedCloseExpired = errors.New("stage expired before the first close binding was saved")

// bindStagedCloseBeforeExpiry checks expiry after the write, while the first
// binding can still roll back independently of any withdrawal that follows.
func (s *laneInboxStore) bindStagedCloseBeforeExpiry(parent context.Context, id string, binding fleet.LadderCloseBinding, expired func() bool) (fleet.LadderCloseBinding, error) {
	ctx, done := s.op(parent)
	defer done()
	var store interface {
		laneInboxExecer
		QueryRowContext(context.Context, string, ...any) *sql.Row
	} = s.db
	var tx *sql.Tx
	if expired != nil {
		var err error
		tx, err = s.beginTx(ctx)
		if err != nil {
			return fleet.LadderCloseBinding{}, err
		}
		defer tx.Rollback()
		store = tx
	}
	var raw string
	if err := store.QueryRowContext(ctx, s.q(`SELECT payload FROM spawn_operations WHERE request_id=? AND status='staged' AND node_id IS NULL`), id).Scan(&raw); err != nil {
		return fleet.LadderCloseBinding{}, err
	}
	var request fleet.Submission
	if err := json.Unmarshal([]byte(raw), &request); err != nil || request.LadderStep == nil {
		return fleet.LadderCloseBinding{}, errSpawnClaimed
	}
	if stored := request.LadderStep.Close; stored != nil {
		return *stored, nil
	}
	request.LadderStep.Close = &binding
	next, err := json.Marshal(request)
	if err != nil {
		return fleet.LadderCloseBinding{}, err
	}
	result, err := store.ExecContext(ctx, s.q(`UPDATE spawn_operations SET payload=? WHERE request_id=? AND status='staged' AND node_id IS NULL AND payload=?`), string(next), id, raw)
	if err != nil {
		return fleet.LadderCloseBinding{}, err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return fleet.LadderCloseBinding{}, errSpawnClaimed
	}
	if tx != nil {
		if expired() {
			return fleet.LadderCloseBinding{}, errStagedCloseExpired
		}
		if err := tx.Commit(); err != nil {
			return fleet.LadderCloseBinding{}, err
		}
	}
	return binding, nil
}

func (s *laneInboxStore) activateStagedSpawn(parent context.Context, id string, now time.Time, deadlineSeconds int) error {
	ctx, done := s.op(parent)
	defer done()
	// The landing wait never outlasts the request's limit: a successor
	// activated at or past it has a deadline already passed, and the first
	// pass gives it up unsent instead of placing it (hk 4660).
	deadline := now.Add(time.Duration(deadlineSeconds) * time.Second).UnixMilli()
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET status='accepted', claimed_ms=0, deadline_ms=CASE WHEN expires_ms>0 AND expires_ms<? THEN expires_ms ELSE ? END WHERE request_id=? AND status='staged'`), deadline, deadline, id)
	if err != nil {
		return err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return errSpawnClaimed
	}
	s.noteWork(readSpawnScan)
	return nil
}

// stagedNote writes a row in the transaction that releases a staged step.
type stagedNote func(ctx context.Context, tx *sql.Tx) error

func writeStagedNote(ctx context.Context, tx *sql.Tx, note stagedNote) error {
	if note == nil {
		return nil
	}
	return note(ctx, tx)
}

// cancelStagedSpawn restores the old holder only while the staged step has
// not been activated. Both changes commit together.
func (s *laneInboxStore) cancelStagedSpawn(parent context.Context, id, previousID, roleKey string) error {
	return s.cancelStagedSpawnNoting(parent, id, previousID, roleKey, nil)
}

// cancelStagedSpawnNoting is cancelStagedSpawn with a note written in the same
// transaction: the note lands only when the release commits (hk 6115).
func (s *laneInboxStore) cancelStagedSpawnNoting(parent context.Context, id, previousID, roleKey string, note stagedNote) error {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, s.q(`DELETE FROM spawn_operations WHERE request_id=? AND status='staged'`), id)
	if err != nil {
		return err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return errSpawnClaimed
	}
	if err = s.dequeueSpawn(ctx, tx, id); err != nil {
		return err
	}
	result, err = tx.ExecContext(ctx, s.q(`DELETE FROM spawn_reservations WHERE request_id=? AND task_role=?`), id, roleKey)
	if err != nil {
		return err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return errSpawnClaimed
	}
	result, err = tx.ExecContext(ctx, s.q(`UPDATE spawn_reservations SET task_role=? WHERE request_id=? AND task_role IS NULL`), roleKey, previousID)
	if err != nil {
		return err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return errSpawnClaimed
	}
	if err = writeStagedNote(ctx, tx, note); err != nil {
		return err
	}
	return s.commitStagedNoting(tx, note)
}

// commitStagedNoting commits a staged release. A release that wrote a note
// gives the spawn notice loop work, so the notice is relayed on the commit
// instead of waiting for the backstop (hk 6152). A withdraw without a note
// gives no work.
func (s *laneInboxStore) commitStagedNoting(tx *sql.Tx, note stagedNote) error {
	if note == nil {
		return tx.Commit()
	}
	return s.commitNoting(tx, readSpawnNotice)
}

// discardStagedSpawn releases a staged role when its predecessor ended for a
// different reason. It never restores a reservation to a terminal job.
func (s *laneInboxStore) discardStagedSpawn(parent context.Context, id, roleKey string) error {
	return s.discardStagedSpawnNoting(parent, id, roleKey, nil)
}

// discardStagedSpawnNoting is discardStagedSpawn with a note written in the same
// transaction (hk 6115).
func (s *laneInboxStore) discardStagedSpawnNoting(parent context.Context, id, roleKey string, note stagedNote) error {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, s.q(`DELETE FROM spawn_operations WHERE request_id=? AND status='staged'`), id)
	if err != nil {
		return err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return errSpawnClaimed
	}
	if err = s.dequeueSpawn(ctx, tx, id); err != nil {
		return err
	}
	result, err = tx.ExecContext(ctx, s.q(`DELETE FROM spawn_reservations WHERE request_id=? AND task_role=?`), id, roleKey)
	if err != nil {
		return err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return errSpawnClaimed
	}
	if err = writeStagedNote(ctx, tx, note); err != nil {
		return err
	}
	return s.commitStagedNoting(tx, note)
}

// Bind the immutable destination without claiming it was sent. Only the
// bound-to-dispatching transition permits a first send.
func (s *laneInboxStore) bindSpawn(parent context.Context, id string, attempt int, node hubSpawnRequest, now time.Time) (hubSpawnTask, error) {
	return s.bindSpawnPlaced(parent, id, attempt, node, "", now)
}

// bindSpawnPlaced binds attempt N to its host and account in one write: the
// placed columns name the seat the occupancy gate counted, so a second
// admission on the same account sees this bind (hk 5124). A bind with no
// account leaves the columns empty.
func (s *laneInboxStore) bindSpawnPlaced(parent context.Context, id string, attempt int, node hubSpawnRequest, accountKey string, now time.Time) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	raw, err := json.Marshal(node)
	if err != nil {
		return hubSpawnTask{}, err
	}
	// The placement stamp is written with the binding, so no dispatch can run
	// on a bound row that a restart would not count (restorePlacementCounts).
	// A new bound attempt is unclaimed: a claim an earlier attempt left on the
	// row does not describe this placement.
	placedAttempt := 0
	if accountKey != "" {
		placedAttempt = attempt
	}
	// bound_machine and exclusive let the coordinator find each machine's
	// oldest waiting exclusive in one query (hk 6433). Every statement that
	// sets node_id=NULL clears them.
	_, err = s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET node_id=?,node_payload=?,status=?,placed_ms=?,claimed_ms=0,start_receipt_ms=0,refresh_waits='[]',tried='[]',park_reason='',placed_account_key=?,placed_attempt=?,bound_machine=?,exclusive=?,open_dispatches=-1,queued_spawns=-1 WHERE request_id=? AND attempt=? AND node_id IS NULL AND status='accepted' AND (claimed_host='' OR claimed_host=?)`), node.RequestID, string(raw), spawnStoredStatus("bound", &node), now.UnixMilli(), accountKey, placedAttempt, node.Machine, spawnExclusiveMark(&node), id, attempt, node.Machine)
	if err != nil {
		return hubSpawnTask{}, err
	}
	task, err := s.spawnTask(parent, id)
	if err == nil && (task.Attempt != attempt || task.Node == nil) {
		return task, errSpawnClaimed
	}
	if err == nil {
		bound, _ := json.Marshal(task.Node)
		if !bytes.Equal(raw, bound) {
			return task, errSpawnClaimed
		}
	}
	return task, err
}

// beginSpawnSend commits the send boundary, or revalidates a replay, using the
// complete durable identity and the state the caller actually read. Old
// dispatching rows remain uncertain; a restart never makes them bound again.
func (s *laneInboxStore) beginSpawnSend(parent context.Context, task hubSpawnTask) (bool, error) {
	if task.Node == nil {
		return false, nil
	}
	ctx, done := s.op(parent)
	defer done()
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET status=CASE WHEN status IN ('bound','bound_grant') THEN ? ELSE status END WHERE request_id=? AND attempt=? AND node_id=? AND status=? AND status IN ('bound','dispatching','reconciling','deadline_exceeded','bound_grant','dispatching_grant','reconciling_grant','deadline_exceeded_grant')`), spawnStoredStatus("dispatching", task.Node), task.Request.RequestID, task.Attempt, task.Node.RequestID, spawnStoredStatus(task.Status, task.Node))
	if err != nil {
		return false, err
	}
	n, err := s.dialect.rowsMatched(result)
	return n == 1, err
}

// Unknown observations retain the reservation. Only a definitive result may
// release it, and only when the executing node has attested complete cleanup.
func (s *laneInboxStore) completeSpawn(parent context.Context, task hubSpawnTask, outcome hubSpawnOutcome, now time.Time) (bool, error) {
	changed, err := s.writeSpawnOutcome(parent, task, outcome, now)
	if changed && err == nil {
		// The write may have ended the operation (its notice, task comment and
		// placement record are owed), returned it to the queue (an unstarted
		// attempt) or moved it between in-flight states: each loop reads.
		s.noteWork(spawnEndedReads...)
	}
	return changed, err
}

// writeSpawnOutcome is completeSpawn's transaction; the caller notes the
// loops its commit gave work.
func (s *laneInboxStore) writeSpawnOutcome(parent context.Context, task hubSpawnTask, outcome hubSpawnOutcome, now time.Time) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	if outcome.Host == "" {
		outcome.Host = spawnPinnedHost(task)
	}
	tx, err := s.beginTx(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if outcome.Reason == "timeout" {
		var node sql.NullString
		var currentStatus string
		if err = tx.QueryRowContext(ctx, s.q(`SELECT node_id,status FROM spawn_operations WHERE request_id=? AND attempt=?`), task.Request.RequestID, task.Attempt).Scan(&node, &currentStatus); err != nil {
			return false, err
		}
		outcome.Retryable = !node.Valid || spawnLogicalStatus(currentStatus) == "bound" || outcome.NodeResult && outcome.Retryable
	}
	outcome.Retryable = outcome.Retryable && spawnRefusalReplayable(outcome.Reason)
	status := spawnOutcomeStatus(outcome)
	if status == "deadline_exceeded" || status == "reconciling" {
		outcome.Retryable = false
	}
	raw, err := json.Marshal(outcome)
	if err != nil {
		return false, err
	}
	nodeID := ""
	if task.Node != nil {
		nodeID = task.Node.RequestID
	}
	stored := spawnStoredStatus(status, task.Node)
	// A terminal post-claim node result is the claim proof a replay keeps; a
	// claim inferred from an older hub's saved result is made durable before
	// this write replaces it.
	legacyHost, legacyProof := spawnLegacyClaim(task)
	proof := spawnClaimProof(outcome, string(raw))
	if proof == "" {
		proof = legacyProof
	}
	result, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET status=?,result=?,claim_result=CASE WHEN claim_result='' THEN ? ELSE claim_result END,claimed_host=CASE WHEN claimed_host='' THEN ? ELSE claimed_host END,placed_account_key=CASE WHEN ? IN ('reconciling','reconciling_grant') THEN placed_account_key ELSE '' END,placed_attempt=CASE WHEN ? IN ('reconciling','reconciling_grant') THEN placed_attempt ELSE 0 END WHERE request_id=? AND attempt=? AND status IN ('accepted','bound','dispatching','reconciling','deadline_exceeded','bound_grant','dispatching_grant','reconciling_grant','deadline_exceeded_grant') AND status<>? AND NOT (status IN ('deadline_exceeded','deadline_exceeded_grant') AND ?='reconciling') AND ((?='' AND node_id IS NULL) OR node_id=?) AND (? NOT IN ('accepted','bound') OR status=?) AND (node_id IS NULL OR status IN ('bound','bound_grant') OR ?<>'timeout' OR ?<>'retryable' OR ?)`), stored, string(raw), proof, legacyHost, stored, stored, task.Request.RequestID, task.Attempt, stored, status, nodeID, nodeID, task.Status, spawnStoredStatus(task.Status, task.Node), outcome.Reason, status, outcome.NodeResult)
	if err != nil {
		return false, err
	}
	n, _ := s.dialect.rowsMatched(result)
	if n == 0 {
		return false, nil
	}
	if spawnTerminalStatus(status) {
		// The retention clock starts at the terminal write (hk 5297).
		if _, err = tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET terminal_ms=? WHERE request_id=? AND attempt=? AND terminal_ms=0`), now.UnixMilli(), task.Request.RequestID, task.Attempt); err != nil {
			return false, err
		}
		// The status UPDATE above and the queue row move together: a terminal
		// status leaves the queue (and, failed, owes its hk task comment) in
		// this transaction, so no crash leaves an ended operation queued or
		// an unqueued one running (hk 5299).
		if status == "failed" && proof == "" && staleLadderPRCheckout(task, outcome) {
			// Keep the terminal operation for the placement recorder. Release
			// its claim and mark it supersedable even if no caller is waiting.
			marked, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET replaced_reason=? WHERE request_id=? AND attempt=? AND claimed_host='' AND claim_result=''`), ladderCheckoutStaleReason, task.Request.RequestID, task.Attempt)
			if err != nil {
				return false, err
			}
			n, err := s.dialect.rowsMatched(marked)
			if err != nil {
				return false, err
			}
			if n == 1 {
				if _, err = tx.ExecContext(ctx, s.q(`DELETE FROM spawn_reservations WHERE request_id=?`), task.Request.RequestID); err != nil {
					return false, err
				}
				if err = s.dequeueSpawn(ctx, tx, task.Request.RequestID); err != nil {
					return false, err
				}
				return true, tx.Commit()
			}
		}
		if err = s.endSpawnQueue(ctx, tx, task.Request.RequestID, status); err != nil {
			return false, err
		}
	}
	if status == "retryable" && spawnAttemptEndedUnstarted(task, outcome, now) {
		// An attempt that ended with the start provably absent no longer ends
		// the request: it goes back to pending, or is given up at its limit.
		return s.endUnstartedAttempt(ctx, tx, task, outcome, now)
	}
	if status == "retryable" {
		if err = s.dequeueSpawn(ctx, tx, task.Request.RequestID); err != nil {
			return false, err
		}
		if _, err = tx.ExecContext(ctx, s.q(`DELETE FROM spawn_reservations WHERE job=? AND request_id=?`), task.Job, task.Request.RequestID); err != nil {
			return false, err
		}
	} else if code, _, _ := strings.Cut(outcome.Reason, ": "); status == "cancelled" && spawnCancelledReason(code) || status == "failed" && code == spawnAbandonedReason && (task.Status == "bound" || task.Node == nil) {
		// Release the role in the same transaction as its outcome and outbox
		// notification. A withdrawal does this whatever the attempt's earlier
		// status, so a failed release write cannot leave a cancelled request
		// holding its slot (hk 5429 review). An operator abandon does it for a
		// bound request and for an unbound one (hk 5214). Any prior hk claim was
		// handled before completion.
		if _, err = tx.ExecContext(ctx, s.q(`UPDATE spawn_reservations SET task_role=NULL WHERE request_id=?`), task.Request.RequestID); err != nil {
			return false, err
		}
	}
	// reconciling is not an outcome: ownership stays and neither lane is told.
	// A later verified landing notifies SPAWNED, a terminal failure SPAWN_FAILED.
	if status == "reconciling" {
		return true, tx.Commit()
	}
	// A bound deadline_exceeded is not final either (hk 5267): a late node
	// result settles it, or the stale probe's final answer does, and until one
	// does the owner hears nothing. The probe's horizon notice is
	// noteUnresolvedSpawn. An unbound deadline is final and notifies below.
	if status == "deadline_exceeded" && task.Node != nil {
		return true, tx.Commit()
	}
	// A successor armed at acceptance becomes a pending intent in the same
	// transaction as its outcome, only while the fence is still the one it was
	// armed under: a store failure here rolls the outcome back, so a landing
	// is never committed without it (hk 5195).
	if status == "succeeded" && s.landingIntent != nil {
		if landing, ok := s.landingIntent(task); ok {
			if err = s.activateSupersedeLanding(ctx, tx, landing.RequestID); err != nil {
				return false, err
			}
		}
	}
	// A landing that follows an unresolved notice of the same attempt is told
	// as a correction. The flag rides on the notice only; the operation keeps
	// the plain outcome. The status UPDATE above holds the row's write lock, so
	// the unresolved notice either committed before this check or never will.
	noticeRaw := string(raw)
	afterUnresolved := false
	if status == "succeeded" && task.Node != nil {
		noticed, err := spawnUnresolvedNoticed(ctx, s, tx, task)
		if err != nil {
			return false, err
		}
		if noticed {
			afterUnresolved = true
			outcome.AfterUnresolved = true
			corrected, err := json.Marshal(outcome)
			if err != nil {
				return false, err
			}
			noticeRaw = string(corrected)
		}
	}
	// hk 5491: the hub withdrew a queued hand-over successor. Its owner hears one
	// info line, and nothing when the task is terminal. The submitter copy does
	// not apply: the hub ended the request, not its submitter.
	if cause, ok := spawnHandoverWithdrawCause(outcome.Reason); ok {
		if cause != handoverCauseTerminal {
			if err = queueSpawnNoticeRows(ctx, s, tx, task, spawnNoticeEventID(task, status), noticeRaw, now, false); err != nil {
				return false, err
			}
		}
		return true, tx.Commit()
	}
	if err = queueSpawnNotifications(ctx, s, tx, task, status, noticeRaw, now, afterUnresolved); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// spawnNoticeEventID is the event id of the notice an outcome of task's attempt
// queues: the dedupe key across restarts.
func spawnNoticeEventID(task hubSpawnTask, status string) string {
	return fmt.Sprintf("%s:%d:%s", task.Request.RequestID, task.Attempt, status)
}

// queueSpawnNotifications writes the outbox rows an outcome owes: one for the
// owner lane, and for a refusal or an unstarted end one for the submitting
// lane too.
func queueSpawnNotifications(ctx context.Context, s *laneInboxStore, tx *sql.Tx, task hubSpawnTask, status, raw string, now time.Time, afterUnresolved bool) error {
	eventID := spawnNoticeEventID(task, status)
	// A correction goes to every recipient that was told the unresolved
	// failure, the submitter included (hk 5267 review).
	submitterCopy := afterUnresolved || status == "failed" || status == "retryable" || status == "given_up" || status == "refused" || status == "cancelled"
	return queueSpawnNoticeRows(ctx, s, tx, task, eventID, raw, now, submitterCopy)
}

// queueSpawnNoticeRows writes one outbox row per recipient in the caller's
// transaction. The owner keeps the bare event id. A failure that submitterCopy
// names also tells the submitting lane, whose only other sign of it was
// ACCEPTED; its event id is the same id with `:<lane>` appended. The event id
// is the dedupe key across restarts, so a repeated write is a no-op.
func queueSpawnNoticeRows(ctx context.Context, s *laneInboxStore, tx *sql.Tx, task hubSpawnTask, eventID, raw string, now time.Time, submitterCopy bool) error {
	lanes := []struct{ id, lane string }{{eventID, task.Owner}}
	if submitterCopy {
		if lane := spawnSubmitterLane(task.Request.Args); lane != "" && lane != task.Owner {
			lanes = append(lanes, struct{ id, lane string }{eventID + ":" + lane, lane})
		}
	}
	// Every copy tells the same outcome, so it takes the mark of the bare id.
	recorded := spawnNoticeRecordedAtInsert(eventID)
	for _, n := range lanes {
		if _, err := tx.ExecContext(ctx, s.q(s.dialect.insertIgnore(`INSERT INTO spawn_notifications(event_id,request_id,job,owner,result,created_ms,telemetry_recorded) VALUES(?,?,?,?,?,?,?)`, "")), n.id, task.Request.RequestID, task.Job, n.lane, raw, now.UnixMilli(), recorded); err != nil {
			return err
		}
		if err := s.enqueueSpawnNotice(ctx, tx, n.id); err != nil {
			return err
		}
	}
	return nil
}

func scanSpawnTask(row interface{ Scan(...any) error }) (hubSpawnTask, error) {
	var task hubSpawnTask
	var payload, result, node, exclusions, refreshWaits, conditionResult, claimResult, parkJudgedReason, parkDeskNoticeReason, placedAccountKey, tried string
	var created, deadline, lastRun, placed, expires, conditionsMet, nextCheck, parkSince, parkNoticeAt, placedAttempt int64
	var replacedFrom sql.NullString
	var replacedReason string
	var openDispatches, queuedSpawns int
	var parkReasonSince int64
	err := row.Scan(&task.Job, &task.Owner, &payload, &task.Status, &created, &deadline, &node, &result, &task.Attempt, &lastRun, &placed, &exclusions, &task.ClaimedHost, &refreshWaits, &expires, &conditionsMet, &conditionResult, &task.ParkReason, &nextCheck, &task.FailedAttempts, &claimResult, &parkSince, &task.ParkPriority, &parkNoticeAt, &parkJudgedReason, &task.ParkPriorityFailures, &placedAccountKey, &placedAttempt, &replacedFrom, &tried, &replacedReason, &openDispatches, &queuedSpawns, &parkReasonSince, &parkDeskNoticeReason)
	if err != nil {
		return task, err
	}
	task.ReplacedFrom = replacedFrom.String
	task.ReplacedReason = replacedReason
	task.OpenDispatches, task.QueuedSpawns = openDispatches, queuedSpawns
	task.PlacedAccountKey = placedAccountKey
	if placedAttempt > 0 {
		task.PlacedAttempt = int(placedAttempt)
	}
	task.ParkJudgedReason = parkJudgedReason
	task.ParkDeskNoticeReason = parkDeskNoticeReason
	if tried != "" {
		if err := json.Unmarshal([]byte(tried), &task.Tried); err != nil {
			return task, err
		}
	}
	if parkSince > 0 {
		task.ParkSince = time.UnixMilli(parkSince)
	}
	if parkReasonSince > 0 {
		task.ParkReasonSince = time.UnixMilli(parkReasonSince)
	}
	if parkNoticeAt > 0 {
		task.ParkNoticeAt = time.UnixMilli(parkNoticeAt)
	}
	stored := task.Status
	task.Status = spawnLogicalStatus(stored)
	task.Created = time.UnixMilli(created)
	task.Deadline = time.UnixMilli(deadline)
	if lastRun > 0 {
		task.LastRun = time.UnixMilli(lastRun)
	}
	if placed > 0 {
		task.Placed = time.UnixMilli(placed)
	}
	if expires > 0 {
		task.Expires = time.UnixMilli(expires)
	}
	if conditionsMet > 0 {
		task.ConditionsMet = time.UnixMilli(conditionsMet)
	}
	if nextCheck > 0 {
		task.NextCheck = time.UnixMilli(nextCheck)
	}
	if claimResult != "" {
		task.ClaimResult = &hubSpawnOutcome{}
		if err = json.Unmarshal([]byte(claimResult), task.ClaimResult); err != nil {
			return task, err
		}
	}
	if conditionResult != "" {
		if err = json.Unmarshal([]byte(conditionResult), &task.ConditionResult); err != nil {
			return task, err
		}
	}
	if err = json.Unmarshal([]byte(payload), &task.Request); err != nil {
		return task, err
	}
	if node != "" {
		task.Node = &hubSpawnRequest{}
		if err = json.Unmarshal([]byte(node), task.Node); err != nil {
			return task, err
		}
		// Provenance is the stored status, not the payload flag: a row an older
		// hub moved to a plain status may have gone out with no start_by, so
		// it is never treated as grant-required again.
		if spawnLogicalStatus(stored) == stored {
			task.Node.GrantRequired = false
		}
	}
	if err = json.Unmarshal([]byte(result), &task.Outcome); err != nil {
		return task, err
	}
	err = json.Unmarshal([]byte(exclusions), &task.Exclusions)
	if err != nil {
		return task, err
	}
	return task, json.Unmarshal([]byte(refreshWaits), &task.RefreshWaits)
}

// unbindRefusedSpawn records the refusal in the same CAS that releases the
// destination. A claimed refusal also pins the host and saves its node result.
// The refusal is a failed attempt: the request is parked launch_backoff until
// its back-off passes (hk 4661).
func (s *laneInboxStore) unbindRefusedSpawn(parent context.Context, task hubSpawnTask, exclusion hubSpawnExclusion, claimed *hubSpawnOutcome, now time.Time) (hubSpawnTask, error) {
	return s.unbindRefusedSpawnParked(parent, task, exclusion, claimed, nil, now)
}

// spawnUnbindPark replaces the re-placement back-off of an unbind. An empty
// reason places the request again at once; a reason holds it until `until`,
// capped at the request's limit. A full quota that moves a request on needs no
// back-off: its exclusion already keeps the refused seat out of the next
// selection, and the wait for a limit's end is a timer of its own (hk 5358).
type spawnUnbindPark struct {
	reason string
	until  time.Time
}

// unbindRefusedSpawnParked is unbindRefusedSpawn with an optional park; nil
// keeps the back-off. A pre-claim quota unread refusal also renews the
// attempt's deadline, so the wait already spent cannot end the attempt
// (hk 10117); no other refusal moves it.
func (s *laneInboxStore) unbindRefusedSpawnParked(parent context.Context, task hubSpawnTask, exclusion hubSpawnExclusion, claimed *hubSpawnOutcome, park *spawnUnbindPark, now time.Time) (hubSpawnTask, error) {
	// A completed pre-claim quota unread result can arrive on a reprobe
	// after the landing wait stored deadline_exceeded.
	lateUnread := task.Status == "deadline_exceeded" && exclusion.Reason == quotaUnreadReason && claimed == nil
	if task.Node == nil || (task.Status != "dispatching" && task.Status != "reconciling" && !lateUnread) {
		return hubSpawnTask{}, errSpawnClaimed
	}
	exclusions := append(append([]hubSpawnExclusion(nil), task.Exclusions...), exclusion)
	raw, err := json.Marshal(exclusions)
	if err != nil {
		return hubSpawnTask{}, err
	}
	claimedHost, claimedResult, claimProof := "", "", ""
	if claimed != nil {
		claimedHost = task.Node.Machine
		result, err := json.Marshal(claimed)
		if err != nil {
			return hubSpawnTask{}, err
		}
		claimedResult = string(result)
		// Only a refusal after the job claim proves one; the first such
		// proof stays (claim_result is set once).
		claimProof = spawnClaimProof(*claimed, claimedResult)
	}
	legacyHost, legacyProof := spawnLegacyClaim(task)
	if claimProof == "" {
		claimProof = legacyProof
	}
	if claimedHost == "" {
		claimedHost = legacyHost
	}
	// A claimed-harness retry is not backed off unless the caller explicitly
	// supplies a park: hk holds the claim on that host, and ordinary claimed
	// retries continue at once as before.
	parkReason, retryAt := "", int64(0)
	switch {
	case park != nil && park.reason != "":
		parkReason, retryAt = park.reason, spawnParkUntil(task, park.until).UnixMilli()
	case claimed != nil:
	case park != nil:
	default:
		parkReason, retryAt = spawnBackoffPark(s.spawnRetryAt(task, task.FailedAttempts+1, now))
	}
	// Zero leaves the stored deadline: it is never earlier than that.
	renewed := int64(0)
	if exclusion.Reason == quotaUnreadReason && claimed == nil {
		renewed = spawnAttemptDeadline(now, task.Request.DeadlineSeconds, task.Expires).UnixMilli()
	}
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return hubSpawnTask{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET park_reason_since_ms=CASE WHEN ?='' THEN 0 WHEN park_reason=? AND park_since_ms>0 THEN park_reason_since_ms WHEN park_since_ms=0 THEN `+s.dialect.castInt("?")+` ELSE `+s.dialect.castInt("?")+` END,node_id=NULL,node_payload='',bound_machine='',exclusive=0,status='accepted',exclusions=?,failed_attempts=failed_attempts+1,park_reason=?,next_check_ms=?,park_priority=CASE WHEN park_since_ms=0 THEN -1 ELSE park_priority END,park_priority_failures=CASE WHEN park_since_ms=0 THEN 0 ELSE park_priority_failures END,park_since_ms=CASE WHEN park_since_ms=0 AND ?<>'' THEN `+s.dialect.castInt("?")+` ELSE park_since_ms END,claimed_host=CASE WHEN ?='' THEN claimed_host ELSE ? END,result=CASE WHEN ?='' THEN result ELSE ? END,claim_result=CASE WHEN claim_result='' THEN ? ELSE claim_result END,deadline_ms=CASE WHEN deadline_ms<? THEN `+s.dialect.castInt("?")+` ELSE deadline_ms END,placed_account_key='',placed_attempt=0 WHERE request_id=? AND attempt=? AND node_id=? AND status=? AND (claimed_host='' OR ?='' OR claimed_host=?)`), parkReason, parkReason, now.UnixMilli(), now.UnixMilli(), string(raw), parkReason, retryAt, parkReason, now.UnixMilli(), claimedHost, claimedHost, claimedResult, claimedResult, claimProof, renewed, renewed, task.Request.RequestID, task.Attempt, task.Node.RequestID, spawnStoredStatus(task.Status, task.Node), claimedHost, claimedHost)
	if err != nil {
		return hubSpawnTask{}, err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return hubSpawnTask{}, errSpawnClaimed
	}
	if err = s.syncSpawnQueueNextCheck(ctx, tx, task.Request.RequestID); err != nil {
		return hubSpawnTask{}, err
	}
	if err = tx.Commit(); err != nil {
		return hubSpawnTask{}, err
	}
	return s.spawnTask(parent, task.Request.RequestID)
}

// An unsent binding can be returned to placement without a node result.
func (s *laneInboxStore) unbindUnsentSpawn(parent context.Context, id string, attempt int, nodeID string) (hubSpawnTask, error) {
	return s.unbindSpawn(parent, id, attempt, nodeID, "bound")
}

func (s *laneInboxStore) unbindSpawn(parent context.Context, id string, attempt int, nodeID, status string) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET node_id=NULL,node_payload='',bound_machine='',exclusive=0,status='accepted',placed_account_key='',placed_attempt=0 WHERE request_id=? AND attempt=? AND node_id=? AND status IN (?,?)`), id, attempt, nodeID, status, status+spawnGrantStatusSuffix)
	if err != nil {
		return hubSpawnTask{}, err
	}
	if n, _ := s.dialect.rowsMatched(result); n != 1 {
		return hubSpawnTask{}, errSpawnClaimed
	}
	return s.spawnTask(parent, id)
}

// spawnTaskColumnsOf is spawnTaskColumns qualified by a table alias, for a
// read that joins spawn_operations.
func spawnTaskColumnsOf(alias string) string {
	columns := strings.Split(spawnTaskColumns, ",")
	for i, column := range columns {
		columns[i] = alias + "." + column
	}
	return strings.Join(columns, ",")
}

const spawnTaskColumns = `job,owner,payload,status,created_ms,deadline_ms,node_payload,result,attempt,last_run_ms,placed_ms,exclusions,claimed_host,refresh_waits,expires_ms,conditions_met_ms,condition_result,park_reason,next_check_ms,failed_attempts,claim_result,park_since_ms,park_priority,park_notice_ms,park_judged_reason,park_priority_failures,placed_account_key,placed_attempt,replaced_from,tried,replaced_reason,open_dispatches,queued_spawns,park_reason_since_ms,park_desk_notice_reason`

func (s *laneInboxStore) spawnTask(parent context.Context, id string) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	return scanSpawnTask(s.db.QueryRowContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE request_id=?`), id))
}
func (s *laneInboxStore) latestSpawnForJob(parent context.Context, job string) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	return scanSpawnTask(s.db.QueryRowContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE job=? ORDER BY created_ms DESC,request_id DESC LIMIT 1`), job))
}

const ladderCheckoutStaleReason = "ladder_checkout_stale"

// latestLadderSpawnForJob excludes pre-claim stale attempts, which retain
// their operation for placement reporting but no longer own the successor.
func (s *laneInboxStore) latestLadderSpawnForJob(parent context.Context, job string) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	return scanSpawnTask(s.db.QueryRowContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE job=? AND replaced_reason<>? ORDER BY created_ms DESC,request_id DESC LIMIT 1`), job, ladderCheckoutStaleReason))
}

// boundLadderStageForParent reads the staged ladder successor of parent whose
// close binding is committed (hk 7934). It is the durable interlock ownership
// transfer checks under the per-job lock: while a bound close can still act,
// the job cannot move. An unreadable staged row is an error, so every caller
// fails closed.
func (s *laneInboxStore) boundLadderStageForParent(parent context.Context, job string) (hubSpawnTask, bool, error) {
	successor, _, ok := escalateAuthorJob(job)
	if !ok {
		return hubSpawnTask{}, false, nil
	}
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE job=? AND status='staged' AND replaced_reason<>?`), successor, ladderCheckoutStaleReason)
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return hubSpawnTask{}, false, err
		}
		id := task.Request.LadderStep
		if id == nil || id.Parent != job {
			return hubSpawnTask{}, false, errors.New("unreadable staged ladder successor")
		}
		if id.Close != nil {
			return task, true, nil
		}
	}
	return hubSpawnTask{}, false, rows.Err()
}

// hasStaleLadderSpawn makes the non-owed refusal replayable for its original
// step. Later rounds are free to use the released reservation.
func (s *laneInboxStore) hasStaleLadderSpawn(parent context.Context, job string, request hubEscalateAuthorRequest) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT payload FROM spawn_operations WHERE job=? AND replaced_reason=?`), job, ladderCheckoutStaleReason)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return false, err
		}
		var submission fleet.Submission
		if err := json.Unmarshal([]byte(raw), &submission); err != nil {
			return false, err
		}
		if id := submission.LadderStep; id != nil && id.Parent == request.Job && id.Round == request.Round && id.PR == request.PR {
			return true, nil
		}
	}
	return false, rows.Err()
}

// latestSpawnForJobBefore is latestSpawnForJob over the spawns created no later
// than atMS (unix milliseconds): the newest spawn of job as of that instant.
func (s *laneInboxStore) latestSpawnForJobBefore(parent context.Context, job string, atMS int64) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	return scanSpawnTask(s.db.QueryRowContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE job=? AND created_ms<=? ORDER BY created_ms DESC,request_id DESC LIMIT 1`), job, atMS))
}

// quotaSuccessorSpawns lists recent quota-stop successors (replaced_from set),
// newest first.
func (s *laneInboxStore) quotaSuccessorSpawns(parent context.Context) ([]hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE replaced_from IS NOT NULL ORDER BY created_ms DESC LIMIT 200`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []hubSpawnTask
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

// backfillSpawnReplacedFrom sets replaced_from on a "<old>-q<n>" row an older
// hub wrote before the column. It reads
// only rows still NULL, so once a row is set no later start rewrites it.
func (s *laneInboxStore) backfillSpawnReplacedFrom(ctx context.Context) error {
	type successor struct{ id, parent string }
	var found []successor
	if err := func() error {
		rows, err := s.db.QueryContext(ctx, s.q(`SELECT request_id,job FROM spawn_operations WHERE replaced_from IS NULL AND job LIKE '%-q%'`))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, job string
			if err := rows.Scan(&id, &job); err != nil {
				return err
			}
			if m := quotaSuccessorJob.FindStringSubmatch(job); m != nil {
				found = append(found, successor{id: id, parent: m[1]})
			}
		}
		return rows.Err()
	}(); err != nil {
		return err
	}
	for _, next := range found {
		if _, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET replaced_from=? WHERE request_id=? AND replaced_from IS NULL`), next.parent, next.id); err != nil {
			return err
		}
	}
	return nil
}

// backfillSpawnParkReasonSince dates a row parked before park_reason_since_ms
// existed (hk 7319) at its wait start. It runs at every start, so a rollback to
// a binary that predates the column is repaired by the next upgrade.
func (s *laneInboxStore) backfillSpawnParkReasonSince(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET park_reason_since_ms=park_since_ms WHERE park_reason_since_ms=0 AND park_reason<>'' AND park_since_ms>0`))
	return err
}

func (s *laneInboxStore) spawnTaskByNode(parent context.Context, id string) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	return scanSpawnTask(s.db.QueryRowContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE node_id=?`), id))
}

// markSpawnClaimed records that a job's claim reached the hub from the node it
// was placed on. A restart must not count that job again, even if it finished
// before the restart and no heartbeat will show it.
//
// It is placement accounting only. A heartbeat names a job, not the request that
// claimed it, so it is no evidence that a given attempt started (hk 5776): see
// markSpawnStarted.
func (s *laneInboxStore) markSpawnClaimed(parent context.Context, job string, now time.Time) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET claimed_ms=? WHERE job=? AND node_id IS NOT NULL AND claimed_ms=0`), now.UnixMilli(), job)
	return err
}

// markSpawnStarted records the start receipt of the attempt bound to nodeID
// (hk 5776): the node's own report, from the durable landing point of that
// execution (job.spawned committed), carrying the unique node request id the
// hub bound. It is accepted idempotently, only from the machine the attempt is
// bound to and only while the attempt is sent; a receipt for an id that is no
// longer bound (a refusal unbound it and another attempt was bound) matches no row.
func (s *laneInboxStore) markSpawnStarted(parent context.Context, nodeID, machine string, now time.Time) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	var payload string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT node_payload FROM spawn_operations WHERE node_id=?`), nodeID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var node hubSpawnRequest
	if json.Unmarshal([]byte(payload), &node) != nil || node.Machine != machine || node.RequestID != nodeID {
		return false, nil
	}
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET start_receipt_ms=? WHERE node_id=? AND start_receipt_ms=0 AND status IN ('dispatching','reconciling','deadline_exceeded','dispatching_grant','reconciling_grant','deadline_exceeded_grant')`), now.UnixMilli(), nodeID)
	if err != nil {
		return false, err
	}
	n, err := s.dialect.rowsMatched(result)
	return n == 1, err
}

// spawnStartReceipt reports whether attempt `attempt` of the request, bound to
// nodeID, is a sent attempt that carries the start receipt (hk 5776): the node it
// is bound to reported this node request id landed (markSpawnStarted), and, for a
// grant-required attempt, the hub granted that node request id. The state and the
// receipt are read in one statement, so a row a failure settled since a caller's
// read, which keeps its node and its stamp, is not taken for a start.
func (s *laneInboxStore) spawnStartReceipt(parent context.Context, requestID string, attempt int, nodeID string) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	var n int
	err := s.db.QueryRowContext(ctx, s.q(`SELECT count(*) FROM spawn_operations o WHERE o.request_id=? AND o.attempt=? AND o.node_id=? AND o.start_receipt_ms>0 AND o.status IN ('dispatching','reconciling','deadline_exceeded','dispatching_grant','reconciling_grant','deadline_exceeded_grant') AND (o.status NOT LIKE '%\_grant'`+s.dialect.escapeClause()+` OR EXISTS (SELECT 1 FROM spawn_attempt_grants g WHERE g.node_id=o.node_id AND g.state='granted'))`), requestID, attempt, nodeID).Scan(&n)
	return n == 1, err
}

// boundSpawnsSince lists the operations placed at or after since that are bound
// to a node, not yet claimed, and may still hold an unclaimed launch: in flight,
// reconciling, timed out while bound, or succeeded. Refused, failed and
// retryable ones released their count and are left out. Oldest placement first,
// so a job's newest placement is read last (restorePlacementCounts,
// placement_count.go).
func (s *laneInboxStore) boundSpawnsSince(parent context.Context, since time.Time) ([]hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE node_id IS NOT NULL AND placed_ms>=? AND claimed_ms=0 AND (status IN ('bound','dispatching','reconciling','succeeded','bound_grant','dispatching_grant','reconciling_grant','deadline_exceeded_grant') OR status='deadline_exceeded') ORDER BY placed_ms`), since.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []hubSpawnTask
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

// pendingSpawns returns the fresh runnable page and a bounded number of due
// stale rows. Conditioned rows wait as status waiting, so they hold no slot
// here until the start-condition check releases them.
func (s *laneInboxStore) pendingSpawns(parent context.Context, now time.Time) ([]hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	tasks, err := s.queryPendingSpawns(ctx, fmt.Sprintf(`o.status IN ('accepted','bound','dispatching','reconciling','bound_grant','dispatching_grant','reconciling_grant') AND (o.status<>'accepted' OR q.next_check_ms<=%d) ORDER BY o.last_run_ms,o.created_ms LIMIT 32`, now.UnixMilli()))
	if err != nil {
		return nil, err
	}
	stale, err := s.queryPendingSpawns(ctx, `o.status IN ('deadline_exceeded','deadline_exceeded_grant') ORDER BY o.last_run_ms,o.created_ms LIMIT 256`)
	if err != nil {
		return nil, err
	}
	due := 0
	for _, task := range stale {
		if due < spawnStaleBatch && spawnStaleProbeDue(task, now) {
			tasks = append(tasks, task)
			due++
		}
	}
	return tasks, nil
}

// queryPendingSpawns reads the queue joined to its operations: the queue is
// only the work still to do, so the read is as large as that work and not the
// history in spawn_operations. The status test stays on the operation, which
// owns it.
func (s *laneInboxStore) queryPendingSpawns(ctx context.Context, where string) ([]hubSpawnTask, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+spawnTaskColumnsOf("o")+` FROM spawn_queue q JOIN spawn_operations o ON o.request_id=q.request_id WHERE `+where)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []hubSpawnTask
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

type spawnScanPosition struct {
	lastRun, created int64
	id               string
	valid            bool
}

// pendingSpawnPage continues through the durable queue even when earlier rows
// are active or waiting for a busy node. No query loads an unbounded backlog.
// A parked row (hk 4661) is left out until its next check.
func (s *laneInboxStore) pendingSpawnPage(parent context.Context, after spawnScanPosition, now time.Time) ([]hubSpawnTask, spawnScanPosition, error) {
	ctx, done := s.op(parent)
	defer done()
	query := `SELECT ` + spawnTaskColumnsOf("o") + ` FROM spawn_queue q JOIN spawn_operations o ON o.request_id=q.request_id WHERE o.status IN ('accepted','bound','dispatching','reconciling','bound_grant','dispatching_grant','reconciling_grant') AND (o.status<>'accepted' OR q.next_check_ms<=?)`
	args := []any{now.UnixMilli()}
	if after.valid {
		query += ` AND (o.last_run_ms>? OR (o.last_run_ms=? AND (o.created_ms>? OR (o.created_ms=? AND o.request_id>?))))`
		args = append(args, after.lastRun, after.lastRun, after.created, after.created, after.id)
	}
	query += ` ORDER BY o.last_run_ms,o.created_ms,o.request_id LIMIT 32`
	rows, err := s.db.QueryContext(ctx, s.q(query), args...)
	if err != nil {
		return nil, after, err
	}
	defer rows.Close()
	var tasks []hubSpawnTask
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, after, err
		}
		tasks = append(tasks, task)
		lastRun := int64(0)
		if !task.LastRun.IsZero() {
			lastRun = task.LastRun.UnixMilli()
		}
		after = spawnScanPosition{lastRun: lastRun, created: task.Created.UnixMilli(), id: task.Request.RequestID, valid: true}
	}
	return tasks, after, rows.Err()
}

// A deliberate repeat of an identical, cleanup-confirmed submission starts a
// new attempt while preserving the logical idempotency key and old outbox rows.
func (s *laneInboxStore) resumeCleanedSpawn(parent context.Context, task hubSpawnTask, now time.Time) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return task, err
	}
	defer tx.Rollback()
	if err = s.freezeSpawnPlacementForRetry(ctx, tx, task); err != nil {
		return task, err
	}
	if briefCleared(task.Request) {
		return task, errBriefCleared
	}
	spawn, err := fleet.ValidateSubmission(task.Request)
	if err != nil {
		return task, err
	}
	var taskRole any
	if spawn.HoldsTaskRole() {
		taskRole = spawn.RoleKey()
	}
	claimed, err := s.insertOnce(ctx, tx, `INSERT INTO spawn_reservations(job,request_id,task_role) VALUES(?,?,?)`, "", task.Job, task.Request.RequestID, taskRole)
	if err != nil {
		return task, err
	}
	if !claimed {
		return task, errSpawnClaimed
	}
	// A deliberate repeat asks for the request again, so its time limit
	// starts over with the new attempt. The new attempt holds no seat yet:
	// the placed columns clear in this same write (hk 5124). The outcome
	// stays the attempt's terminal record.
	expires := now.Add(fleet.SpawnExpiresFor(spawn.Role, task.Request.ExpiresSeconds))
	result, err := tx.ExecContext(ctx, s.q(`UPDATE spawn_operations SET status='accepted',deadline_ms=?,expires_ms=?,node_id=NULL,node_payload='',bound_machine='',exclusive=0,attempt=attempt+1,trace_recorded=0,last_run_ms=0,exclusions='[]',claimed_host=?,refresh_waits='[]',tried='[]',park_since_ms=0,park_priority=-1,park_priority_failures=0,placed_account_key='',placed_attempt=0 WHERE request_id=? AND status='retryable' AND attempt=?`), spawnAttemptDeadline(now, task.Request.DeadlineSeconds, expires).UnixMilli(), expires.UnixMilli(), spawnPinnedHost(task), task.Request.RequestID, task.Attempt)
	if err != nil {
		return task, err
	}
	n, _ := s.dialect.rowsMatched(result)
	if n != 1 {
		return task, errSpawnClaimed
	}
	if err = s.enqueueSpawn(ctx, tx, task.Request.RequestID); err != nil {
		return task, err
	}
	if err = s.syncSpawnQueueNextCheck(ctx, tx, task.Request.RequestID); err != nil {
		return task, err
	}
	if err = s.appendSpawnTraceAttempt(ctx, tx, task.Request.RequestID, task.Attempt, task.Outcome, now); err != nil {
		return task, err
	}
	// The request is runnable again, and a notice held for its requester is
	// superseded by this replay.
	if err = s.commitNoting(tx, readSpawnScan, readSpawnNotice); err != nil {
		return task, err
	}
	return s.spawnTask(parent, task.Request.RequestID)
}
func (s *laneInboxStore) touchSpawn(parent context.Context, id string, now time.Time) {
	ctx, done := s.op(parent)
	defer done()
	_, _ = s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET last_run_ms=? WHERE request_id=?`), now.UnixMilli(), id)
}

func (s *laneInboxStore) spawnRoleOwner(parent context.Context, roleKey string) (id, job, status string, err error) {
	ctx, done := s.op(parent)
	defer done()
	err = s.db.QueryRowContext(ctx, s.q(`SELECT o.request_id,o.job,o.status FROM spawn_reservations r JOIN spawn_operations o ON r.request_id=o.request_id WHERE r.task_role=?`), roleKey).Scan(&id, &job, &status)
	status = spawnLogicalStatus(status)
	return
}

// spawnJobReserved reports whether a reservation already holds the job id, the
// collision a duplicate job id makes before any role is considered.
func (s *laneInboxStore) spawnJobReserved(parent context.Context, job string) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	var one int
	err := s.db.QueryRowContext(ctx, s.q(`SELECT 1 FROM spawn_reservations WHERE job=?`), job).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// spawnJobHolder reads the operation whose reservation holds the job id. held is
// false when no reservation does. op is zero when the reservation names an
// operation row that is gone, so the holder is known but its facts are not.
func (s *laneInboxStore) spawnJobHolder(parent context.Context, job string) (op hubSpawnTask, held bool, err error) {
	ctx, done := s.op(parent)
	defer done()
	var id string
	err = s.db.QueryRowContext(ctx, s.q(`SELECT request_id FROM spawn_reservations WHERE job=?`), job).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return hubSpawnTask{}, false, nil
	}
	if err != nil {
		return hubSpawnTask{}, false, err
	}
	op, err = scanSpawnTask(s.db.QueryRowContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE request_id=?`), id))
	if errors.Is(err, sql.ErrNoRows) {
		return hubSpawnTask{}, true, nil
	}
	return op, true, err
}

func (s *laneInboxStore) expiredStagedSpawns(parent context.Context, now time.Time) ([]hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE status='staged' AND deadline_ms<?`), now.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []hubSpawnTask
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

// retryableSpawns lists the operations that ended with verified cleanup and
// wait for a replay of their own request.
func (s *laneInboxStore) retryableSpawns(parent context.Context) ([]hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations WHERE status='retryable'`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []hubSpawnTask
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}
func (s *laneInboxStore) releaseCompletedSpawnRole(parent context.Context, id, roleKey string) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_reservations SET task_role=NULL WHERE request_id=? AND task_role=? AND EXISTS(SELECT 1 FROM spawn_operations WHERE request_id=? AND status IN ('succeeded','failed','cancelled'))`), id, roleKey, id)
	return err
}

// releaseCompletedSpawnRoleOf frees whatever slot the finished request id
// holds, whatever its key says. A withdrawn request (cancelled, hk 5429) ends
// like a failed one: its slot is free once its outcome is written.
func (s *laneInboxStore) releaseCompletedSpawnRoleOf(parent context.Context, id string) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_reservations SET task_role=NULL WHERE request_id=? AND task_role IS NOT NULL AND EXISTS(SELECT 1 FROM spawn_operations WHERE request_id=? AND status IN ('succeeded','failed','cancelled'))`), id, id)
	return err
}

func spawnOutcomeStatus(outcome hubSpawnOutcome) string {
	if outcome.RC == 0 {
		return "succeeded"
	}
	switch outcome.Reason {
	case "timeout":
		if outcome.Retryable {
			return "retryable"
		}
		return "deadline_exceeded"
	case "disconnected", "unknown":
		return "reconciling"
	}
	if outcome.Retryable {
		return "retryable"
	}
	// A requester's withdrawal ends the request cancelled, not failed (hk 5429).
	if code, _, _ := strings.Cut(outcome.Reason, ": "); spawnCancelledReason(code) {
		return "cancelled"
	}
	return "failed"
}

// With no persisted node binding this attempt cannot have dispatched a spawn.
// Recover placement under the existing reservation, never under a fresh key.
func (s *laneInboxStore) resumeUndispatchedSpawn(parent context.Context, task hubSpawnTask) (hubSpawnTask, error) {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET status='accepted',placed_account_key='',placed_attempt=0 WHERE request_id=? AND attempt=? AND node_id IS NULL AND status IN ('reconciling','reconciling_grant')`), task.Request.RequestID, task.Attempt)
	if err != nil {
		return task, err
	}
	return s.spawnTask(parent, task.Request.RequestID)
}

// noteSpawnRefreshWaits records the shared quota refreshes an unbound attempt
// is parked on. A timeout that later settles the attempt names them, and the
// last failure stored for each, instead of the queue-starved cause; binding
// the attempt clears them. It is a link, not a decision: a failed write leaves
// placement pending on its own terms.
func (s *laneInboxStore) noteSpawnRefreshWaits(parent context.Context, id string, attempt int, waits []hubSpawnRefreshWait) error {
	raw, err := json.Marshal(waits)
	if err != nil {
		return err
	}
	ctx, done := s.op(parent)
	defer done()
	_, err = s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET refresh_waits=? WHERE request_id=? AND attempt=? AND status='accepted' AND node_id IS NULL`), string(raw), id, attempt)
	return err
}

// recordQuotaRefreshAttempt persists the latest finished attempt for one
// machine/pool, success included (outcome ""), so a request that times out on
// that key can tell a failed measurement from one that finished and from one
// that never ran. The scheduler's in-memory copy only suppresses repeated logs.
func (s *laneInboxStore) recordQuotaRefreshAttempt(parent context.Context, machine, pool, outcome string, now time.Time) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(s.dialect.upsert(`INSERT INTO quota_refresh_attempts(machine,pool,outcome,seen_ms) VALUES(?,?,?,?)`, "machine,pool", s.dialect.assignIncoming("outcome", "seen_ms"))), machine, pool, outcome, now.UnixMilli())
	return err
}

// quotaRefreshAttempt reads the last finished attempt for one machine/pool.
func (s *laneInboxStore) quotaRefreshAttempt(parent context.Context, machine, pool string) (string, time.Time, bool, error) {
	ctx, done := s.op(parent)
	defer done()
	var outcome string
	var seen int64
	err := s.db.QueryRowContext(ctx, s.q(`SELECT outcome,seen_ms FROM quota_refresh_attempts WHERE machine=? AND pool=?`), machine, pool).Scan(&outcome, &seen)
	if errors.Is(err, sql.ErrNoRows) {
		return "", time.Time{}, false, nil
	}
	if err != nil {
		return "", time.Time{}, false, err
	}
	return outcome, time.UnixMilli(seen), true, nil
}

// clearSpawnRefreshWaits drops the link a previous placement pass recorded, so
// a pass that ends for another reason cannot leave a stale one behind.
func (s *laneInboxStore) clearSpawnRefreshWaits(parent context.Context, id string, attempt int) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE spawn_operations SET refresh_waits='[]' WHERE request_id=? AND attempt=? AND status='accepted' AND node_id IS NULL`), id, attempt)
	return err
}

// spawnClaimProof is the outcome to keep as claim_result: a node result from
// a stage after the job claim that is not a not-started attestation, or "".
func spawnClaimProof(outcome hubSpawnOutcome, raw string) string {
	// A timeout is never proof: uncertain when not cleaned up, and a cleaned-up
	// one is the not-started evidence the time limit renews on (hk 4660).
	code, _, _ := strings.Cut(outcome.Reason, ": ")
	if outcome.NodeResult && !spawnStageBeforeJobClaim(outcome.Stage) && !spawnOutcomeNotStarted(outcome) && code != "timeout" {
		return raw
	}
	return ""
}

// spawnLegacyClaim is a claim held only by an older hub's saved result (no
// claimed_host, no claim_result): its host and the result, to persist before
// a later write replaces that result. Empty when there is none.
func spawnLegacyClaim(task hubSpawnTask) (string, string) {
	if task.ClaimedHost != "" || task.ClaimResult != nil || !spawnReplayPinsHost(task.Outcome) {
		return "", ""
	}
	raw, err := json.Marshal(task.Outcome)
	if err != nil {
		return "", ""
	}
	return task.Outcome.Host, string(raw)
}
