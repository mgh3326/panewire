package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/quotastop"
)

type quotaPassRequest struct {
	at      time.Time
	advance bool
}

type quotaStopManager struct {
	store   *Store
	root    string
	act     bool
	logger  *slog.Logger
	read    func(context.Context, string) (string, error)
	session func(job, pane string) string
	// hk is the manager's hk access, over HTTP with the svc-panewire
	// credential (hk 3607); tests substitute it.
	hk      quotaStopHK
	send    func(context.Context, string, string, string) relayInjectResult
	enqueue func(hubScannedRelayEvent) bool
	// announce records job.lost reason quota_stop for a handed-over job, which
	// the hub then replaces (hub_quota_replace.go).
	announce func(ctx context.Context, job, pane, attempt string, stop quotastop.Stop) error
	// announceNode is the session an announced job with no binding of its pane
	// reads in: the node's own, set by the daemon (hk 5808); nil is "".
	announceNode func(job string) string
	// wait is the manager's side of a reviewer's short-reset wait handshake (hk
	// 5749); tests substitute it.
	wait quotaWaitLink
	// recordRung and publishRung keep the rung a stop spent out of new
	// placements until its reset (fleet.RecordLimitObserved and
	// PublishLimitObserved, hk 5562). Tests substitute them.
	recordRung  func(job string, stop quotastop.Stop, now func() time.Time) error
	publishRung func(ctx context.Context, job string, now func() time.Time) error
	// hold asks the hub to keep new placements off a pool band, or off one
	// account of a pool, until a time (a placement-only hold, fleetStateKindHold);
	// key is quotaHoldKey's. nil sends none.
	hold func(key string, until time.Time)
	// publishRetry is how long a failed publication waits before it is tried
	// again; zero is rungPublishRetry.
	publishRetry time.Duration
	// mu serializes quota passes and stall actions and protects the policy
	// cache and the next look time per idle wake. passMu protects only the
	// request mailbox.
	mu         sync.Mutex
	lastPolicy time.Time
	policy     quotaPolicy
	policyOK   bool
	quotaNoJob map[string]time.Time
	skipLogged map[string]bool

	passMu      sync.Mutex
	passWake    chan struct{}
	pendingPass *quotaPassRequest
	// clock times the observation phases; nil is time.Now.
	clock func() time.Time
	// show reports a pane's quota wait token, or clears it with an empty
	// value and zero ttl; nil leaves panes unmarked (herdr without
	// pane.report_metadata, or a test).
	show func(ctx context.Context, pane, value string, ttl time.Duration) error
	// showMu guards shown and clearing: the panes this manager reported, when
	// each needs its next report, and the clears herdr has not taken yet.
	// tick and observe both publish.
	showMu sync.Mutex
	shown  map[string]shownQuotaToken
	// clearing maps a pane whose wait ended to when its next clear is due: a
	// herdr that refused the clear is retried until the token lapses.
	clearing map[string]time.Time
	// showErrLogged stops a repeated failure from printing once per retry.
	showErrLogged bool
}

func newQuotaStopManager(s *Store, root string, act bool, logger *slog.Logger) (*quotaStopManager, error) {
	_, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS quota_stop_decisions (event_id TEXT PRIMARY KEY, job TEXT NOT NULL, pane TEXT NOT NULL, label TEXT NOT NULL, pool TEXT NOT NULL DEFAULT '', reset TEXT NOT NULL DEFAULT '', decision TEXT NOT NULL DEFAULT '', reason TEXT NOT NULL DEFAULT '', resume_text TEXT NOT NULL DEFAULT '', due INTEGER NOT NULL DEFAULT 0, attempted INTEGER NOT NULL DEFAULT 0, hk_recorded INTEGER NOT NULL DEFAULT 0, action_recorded INTEGER NOT NULL DEFAULT 0, hk_retry INTEGER NOT NULL DEFAULT 0, created INTEGER NOT NULL DEFAULT 0, result TEXT NOT NULL DEFAULT '', observed_seq INTEGER NOT NULL DEFAULT 0)`)
	if err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS quota_blocked_wakes (event_id TEXT PRIMARY KEY, pane_id TEXT NOT NULL, workspace_id TEXT NOT NULL, label TEXT NOT NULL, state_change_seq INTEGER NOT NULL, changed_at INTEGER NOT NULL, due_at INTEGER NOT NULL, processed INTEGER NOT NULL DEFAULT 0)`); err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS quota_stall_wakes (event_id TEXT PRIMARY KEY, pane_id TEXT NOT NULL, state_change_seq INTEGER NOT NULL)`); err != nil {
		return nil, err
	}
	if !storeHasColumn(s.db, "quota_stop_decisions", "action_retry") {
		if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN action_retry INTEGER NOT NULL DEFAULT 0`); err != nil {
			return nil, err
		}
	}
	// role and owner are the job's role and owner lane when the wake was
	// reserved: the role decides whether the manager acts in shadow mode (hk
	// 3334) and the owner receives the one info lane event.
	// herdr_seq is herdr's own state_change_seq of the pane when the stop was
	// reserved (the wake's local counter is panewire's, not herdr's): the
	// hand-over announces it so the hub's close is fenced to that state (hk 5690).
	if !storeHasColumn(s.db, "quota_stop_decisions", "herdr_seq") {
		if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN herdr_seq INTEGER NOT NULL DEFAULT 0`); err != nil {
			return nil, err
		}
	}
	// observed_seq fences a resume to the local state that was read. A zero
	// keeps the original wake fence for decisions reserved by older nodes.
	if !storeHasColumn(s.db, "quota_stop_decisions", "observed_seq") {
		if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN observed_seq INTEGER NOT NULL DEFAULT 0`); err != nil {
			return nil, err
		}
	}

	if !storeHasColumn(s.db, "quota_stop_decisions", "credit_exhausted_at") {
		if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN credit_exhausted_at TEXT NOT NULL DEFAULT ''`); err != nil {
			return nil, err
		}
	}
	// wait_until, wait_requested and wait_adopted are a reviewer wait's handshake
	// (hk 5749): when the watcher is asked to hold the job until, when the request
	// was written and when its acknowledgement was seen, in milliseconds.
	for _, column := range []string{"wait_until", "wait_requested", "wait_adopted"} {
		if !storeHasColumn(s.db, "quota_stop_decisions", column) {
			if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN ` + column + ` INTEGER NOT NULL DEFAULT 0`); err != nil {
				return nil, err
			}
		}
	}
	// auto_continue marks a wait decided on Claude's self-continuing usage
	// footer (hk 8445): at the reset the pane has usually resumed on its own, so
	// the due check must not read that as a changed screen (mergewake).
	if !storeHasColumn(s.db, "quota_stop_decisions", "auto_continue") {
		if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN auto_continue INTEGER NOT NULL DEFAULT 0`); err != nil {
			return nil, err
		}
	}
	for _, column := range []string{"role", "owner", "attempt", "quota_window"} {
		if !storeHasColumn(s.db, "quota_stop_decisions", column) {
			if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN ` + column + ` TEXT NOT NULL DEFAULT ''`); err != nil {
				return nil, err
			}
		}
	}
	q := &quotaStopManager{store: s, root: root, act: act, logger: logger, shown: map[string]shownQuotaToken{}, clearing: map[string]time.Time{}}
	q.session = func(job, pane string) string {
		return nodeJobHerdrSessionByPaneFromRoot(root, pane)
	}
	q.announce = func(ctx context.Context, job, pane, attempt string, stop quotastop.Stop) error {
		// The announced job's own binding names its session (hk 5808); the
		// pane-only q.session would read another job's pane after a reuse.
		session, err := quotaAnnounceSession(root, job, pane, q.announceNode)
		if err != nil {
			q.logger.Warn("quota-stop hand-over refused", "job", job, "pane", pane, "error", err)
			return err
		}
		return fleet.AnnounceQuotaStop(ctx, filepath.Join(root, "jobs"), job, pane, session, attempt, stop)
	}
	jobs := filepath.Join(root, "jobs")
	q.wait = quotaWaitLink{
		request: func(ctx context.Context, job, pane, attempt string, stop quotastop.Stop, until time.Time) (bool, error) {
			return fleet.RequestQuotaWait(ctx, jobs, job, pane, attempt, stop, until)
		},
		adopted: func(job, attempt string, until time.Time) (time.Time, error) {
			return fleet.QuotaWaitAckedAt(jobs, job, attempt, until)
		},
		live: func(job string) bool { return fleet.QuotaWatcherLive(jobs, job) },
		keep: func(_ context.Context, job, pane string) error {
			return fleet.KeepQuotaWatcher(jobs, job, q.session(job, pane))
		},
	}
	q.recordRung = fleet.RecordLimitObserved
	q.publishRung = fleet.PublishLimitObserved
	q.read = func(ctx context.Context, pane string) (string, error) {
		session := ""
		if q.session != nil {
			session = q.session("", pane)
		}
		readCtx := withRelaySession(ctx, session)
		b, e := herdrCommandOutput(readCtx, pane, "agent", "read", pane, "--source", "visible", "--lines", "60")
		return string(b), e
	}
	q.hk = quotaStopHK{
		policy: func(ctx context.Context) ([]byte, error) { return fleet.HKDocumentAnswer(ctx, quotaStopPolicyKey) },
		task:   func(ctx context.Context, id string) ([]byte, error) { return fleet.HKTaskAnswer(ctx, id) },
		tasks: func(ctx context.Context, afterID int64) ([]byte, error) {
			return fleet.HKTaskListPageAnswer(ctx, afterID, quotaStopTaskLimit)
		},
		job: fleet.ReadJobRecord,
		note: func(ctx context.Context, key, job, body string) error {
			return fleet.PutHKDocument(ctx, key, "note", job, body)
		},
	}
	q.send = func(ctx context.Context, pane, pool, text string) relayInjectResult {
		session := ""
		if q.session != nil {
			session = q.session("", pane)
		}
		sendCtx := withRelaySession(ctx, session)
		harness := strings.ToLower(relayInjectHarness(sendCtx, pane))
		if (pool == "devin-free" && harness != "devin") || (pool == "devin" && harness != "devin") || (pool == "claude" && harness != "claude") || (pool == "codex" && harness != "codex") || (pool == "agy" && harness != "agy") {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "harness_changed"}
		}
		return relayInjectForHarnessGuarded(sendCtx, pane, harness, text, nil, func(screen string) bool {
			return quotaResumeScreenOK(pool, harness, screen, time.Now(), time.Local)
		})
	}
	return q, nil
}

// quotaStopHK is the quota stop manager's hk access (hk 3607), which ran
// `handoffkeep doc get policy/quota-stop`, `tasks list --limit 1000` and `doc
// put --kind note --job` until then. policy and tasks give hk's 2xx answer,
// which the manager reads as it read that CLI output; any other outcome is
// an error. note writes one note document for the job. job is the job record
// read the stall safety net's past-window path confirms against (hk 4836).
type quotaStopHK struct {
	policy func(context.Context) ([]byte, error)
	task   func(context.Context, string) ([]byte, error)
	tasks  func(context.Context, int64) ([]byte, error)
	job    func(context.Context, string) (map[string]any, error)
	note   func(ctx context.Context, key, job, body string) error
}

// quotaWaitLink is how the manager asks a reviewer's watcher to adopt a wait and
// learns that it did (hk 5749). A reviewer is resumed at its reset only after
// adopted says the current attempt's watcher acknowledged the wait, and only
// while live says a watcher still holds the job's watch lock. request is
// false, with no error, when the attempt is over. keep starts a watcher when none
// is running.
type quotaWaitLink struct {
	request func(ctx context.Context, job, pane, attempt string, stop quotastop.Stop, until time.Time) (bool, error)
	// adopted is when the wait's acknowledgement was written, zero when none
	// stands for the attempt and until.
	adopted func(job, attempt string, until time.Time) (time.Time, error)
	live    func(job string) bool
	keep    func(ctx context.Context, job, pane string) error
}

// quotaWaitAdoptBound is how long a reviewer's wait may stay unacknowledged
// before the stop is handed over: counted from the decision, whether or not the
// request could be written.
const quotaWaitAdoptBound = 30 * time.Second

const (
	quotaStopPolicyKey = "policy/quota-stop"
	// quotaStopTaskLimit is the task lookup page size. Full pages are followed
	// by stable ID cursors until hk returns a short page.
	quotaStopTaskLimit = 1000
)

func quotaExcluded(label string) bool {
	s := strings.ToLower(strings.TrimSpace(label))
	return s == "" || s == "operator-desk" || s == "director" || s == "consult" || strings.HasSuffix(s, "-integrator") || strings.HasPrefix(s, "director-") || strings.HasPrefix(s, "fleet-tooling-") || strings.HasPrefix(s, "consult-")
}

func quotaTaskID(value any) string {
	if value == nil {
		return ""
	}
	return fmt.Sprint(value)
}

func quotaTaskPriority(value any) (int, bool) {
	switch n := value.(type) {
	case nil:
		return 0, true
	case float64:
		if n == float64(int(n)) {
			return int(n), true
		}
	case string:
		priority, err := strconv.Atoi(strings.TrimSpace(n))
		return priority, err == nil
	}
	return 0, false
}

// jobForPane finds the one active job bound to pane. It reads through the
// inbox index (docs/job-event-index.md), so a lookup costs a stat per job
// directory and re-reads only the directories that changed.
func (q *quotaStopManager) jobForPane(ctx context.Context, pane string) (HubActiveJob, bool, error) {
	job, ok, _, err := q.lookupQuotaPane(ctx, pane)
	return job, ok, err
}

// lookupQuotaPane also identifies the latest non-completion end for diagnostics
// when the scan finds no active job on the pane.
func (q *quotaStopManager) lookupQuotaPane(ctx context.Context, pane string) (HubActiveJob, bool, string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return HubActiveJob{}, false, "", err
		}
	}
	var found HubActiveJob
	var ended hubEndedRun
	count := 0
	now := time.Now()
	activeCutoff, staleCutoff := now.Add(-hubJobActiveMaxAge()), now.Add(-hubJobStaleAge())
	err := hubIndexFor(q.root).visitJobs(ctx, false, func(job *hubIndexedJob) bool {
		if scanned, ok := job.reduction.scanned(activeCutoff, staleCutoff); ok && scanned.job.Pane == pane {
			found = scanned.job
			count++
			return true
		}
		run := job.reduction.ended
		if run.paneID == pane && (ended.active.JobID == "" || run.completedAt.After(ended.completedAt)) {
			ended = run
		}
		return true
	})
	if err != nil {
		// An absent jobs directory is an empty node, not a broken one.
		if errors.Is(err, os.ErrNotExist) {
			return HubActiveJob{}, false, "", nil
		}
		return HubActiveJob{}, false, "", err
	}
	if count == 0 && ended.kind != "job.completed" {
		return HubActiveJob{}, false, ended.active.JobID, nil
	}
	return found, count == 1 && found.JobID != "" && !quotaExcluded(found.AgentLabel), "", nil
}

// oldJobsByPane maps each pane whose only job started before the active
// window to that job, in one index pass. It is the stall safety net's
// candidate set past the window (hk 4836); a job it returns still has to be
// confirmed against hk before anything is examined. An excluded label's job is
// left out, as jobForPane leaves it out.
func (q *quotaStopManager) oldJobsByPane(ctx context.Context, now time.Time) map[string]HubActiveJob {
	jobs := hubIndexFor(q.root).oldJobsByPane(ctx, now.Add(-hubJobActiveMaxAge()))
	for pane, job := range jobs {
		if quotaExcluded(job.AgentLabel) {
			delete(jobs, pane)
		}
	}
	return jobs
}

// jobFacts reads what the job's own events say that the scanned active job
// does not keep: the role, the task it inherited, and the profile it runs.
// The role is the spawn receipt's (reviewer, implementer, consult): the claim
// always says implementer, and the scanned job keeps only implementer.
// inherited is the job a replacement's task is still bound to (the claim's
// task_inherited_from). profile is the job.spawned receipt's, empty when the
// events do not name one.
func (q *quotaStopManager) jobFacts(jobID, scanned string) (role, inherited, taskID, profile string, err error) {
	dir := filepath.Join(q.root, "jobs", jobID, "events")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return scanned, "", "", "", err
	}
	role = scanned
	claimRole, spawnRole := "", ""
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	for _, entry := range entries {
		if entry.IsDir() || strings.HasPrefix(entry.Name(), ".") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		contents, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return role, inherited, taskID, profile, err
		}
		if len(contents) > 16<<10 {
			continue
		}
		var event hubInboxEvent
		if json.Unmarshal(contents, &event) != nil {
			continue
		}
		var extra struct {
			Inherited string `json:"task_inherited_from"`
			TaskID    any    `json:"task_id"`
			Profile   string `json:"profile"`
			Payload   struct {
				Inherited string `json:"task_inherited_from"`
				TaskID    any    `json:"task_id"`
				Profile   string `json:"profile"`
			} `json:"payload"`
		}
		_ = json.Unmarshal(contents, &extra)
		switch kind := event.eventKind(); kind {
		case "job.claimed", "job.claim":
			if id := firstHubValue(quotaTaskID(extra.TaskID), quotaTaskID(extra.Payload.TaskID)); id != "" {
				taskID = id
			}
			if event.role() != "" {
				claimRole = event.role()
			}
			if v := firstHubValue(extra.Inherited, extra.Payload.Inherited); v != "" {
				inherited = v
			}
		case "job.spawned":
			if taskID == "" {
				taskID = firstHubValue(quotaTaskID(extra.TaskID), quotaTaskID(extra.Payload.TaskID))
			}
			if event.role() != "" {
				spawnRole = event.role()
			}
			if v := firstHubValue(extra.Profile, extra.Payload.Profile); v != "" {
				profile = v
			}
		}
	}
	switch {
	case spawnRole != "":
		role = spawnRole
	case claimRole != "":
		role = claimRole
	}
	return role, inherited, taskID, profile, nil
}

// loadPolicy reads or refreshes the policy cache. Caller holds q.mu.
func (q *quotaStopManager) loadPolicy(ctx context.Context, now time.Time) (quotaPolicy, bool) {
	if !q.lastPolicy.IsZero() && now.Sub(q.lastPolicy) < 5*time.Minute {
		return q.policy, q.policyOK
	}
	q.lastPolicy = now
	cache := filepath.Join(q.root, "quota-stop-policy-cache.json")
	b, e := q.hk.policy(ctx)
	if e == nil {
		var doc struct {
			Body string `json:"body"`
		}
		if json.Unmarshal(b, &doc) == nil {
			if p, ok := parseQuotaPolicy(doc.Body); ok {
				q.policy = p
				q.policyOK = true
				_ = os.MkdirAll(q.root, 0700)
				_ = replaceFileAtomically(cache, ".quota-stop-policy-cache-*", []byte(doc.Body), 0600)
				return p, true
			}
		}
	}
	if b, e = os.ReadFile(cache); e == nil {
		if p, ok := parseQuotaPolicy(string(b)); ok {
			q.policy = p
			q.policyOK = true
			return p, true
		}
	}
	q.policy = quotaPolicy{}
	q.policyOK = false
	return q.policy, false
}

// task finds the hk task bound to the job, or to the job a replacement implementer
// inherited its task from. A review of a pull request with no worker job has a
// task that names no job and nothing to inherit: there the reviewer's own record
// naming the task id binds it (hk 11984).
func (q *quotaStopManager) task(ctx context.Context, job HubActiveJob, inherited, taskID string) (int, time.Duration, bool) {
	if taskID != "" {
		b, err := q.hk.task(ctx, taskID)
		if err != nil {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", taskID, "error", err)
			return 0, 0, false
		}
		var t struct {
			Priority any     `json:"priority"`
			Expected *string `json:"expected"`
			Refs     struct {
				Job string `json:"job_id"`
			} `json:"refs"`
		}
		if json.Unmarshal(b, &t) != nil || t.Refs.Job != job.JobID && (inherited == "" || t.Refs.Job != inherited) &&
			(job.Role != "reviewer" || inherited != "" || t.Refs.Job != "") {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", taskID, "error", "unreadable_or_unbound_task")
			return 0, 0, false
		}
		priority, valid := quotaTaskPriority(t.Priority)
		if !valid {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", taskID, "error", "invalid_priority")
			return 0, 0, false
		}
		var duration time.Duration
		if t.Expected != nil {
			duration, _ = quotaDuration(*t.Expected)
		}
		return priority, duration, true
	}
	n := 0
	priority := 0
	var duration time.Duration
	var afterID int64
	for {
		var v struct {
			Tasks []struct {
				ID       json.Number `json:"id"`
				Priority any         `json:"priority"`
				Expected *string     `json:"expected"`
				Refs     struct {
					Job string `json:"job_id"`
				} `json:"refs"`
			} `json:"tasks"`
		}
		b, err := q.hk.tasks(ctx, afterID)
		if err != nil {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "after_id", afterID, "error", err)
			return 0, 0, false
		}
		if json.Unmarshal(b, &v) != nil {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "after_id", afterID, "error", "unreadable_task_page")
			return 0, 0, false
		}
		for _, t := range v.Tasks {
			if t.Refs.Job == job.JobID || inherited != "" && t.Refs.Job == inherited {
				n++
				parsedPriority, valid := quotaTaskPriority(t.Priority)
				if !valid {
					q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", quotaTaskID(t.ID), "error", "invalid_priority")
					return 0, 0, false
				}
				priority = parsedPriority
				if t.Expected != nil {
					duration, _ = quotaDuration(*t.Expected)
				}
			}
		}
		if len(v.Tasks) < quotaStopTaskLimit {
			break
		}
		lastID, err := strconv.ParseInt(string(v.Tasks[len(v.Tasks)-1].ID), 10, 64)
		if err != nil || lastID <= afterID {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "after_id", afterID, "error", "invalid_task_page_cursor")
			return 0, 0, false
		}
		afterID = lastID
	}
	if n != 1 {
		reason := "no_matching_task"
		if n > 1 {
			reason = "ambiguous_matching_tasks"
		}
		q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "error", reason)
		return priority, duration, false
	}
	return priority, duration, true
}

// Observation budgets. Each phase has its own bound, so a slow job scan or a
// slow reservation can no longer leave the screen read no time at all (hk
// 2846: every shadow decision on one host was screen_read_timeout while a
// read takes ~10 ms).
const (
	quotaStopScanBudget = 2 * time.Second
	quotaStopReadBudget = 5 * time.Second
	// quotaStopLookupBudget bounds the policy and task lookups a quota screen
	// needs; the decision is recorded even when they run out.
	quotaStopLookupBudget = 5 * time.Second
)

// quotaNoJobRetry bounds how often a pane with no single local job incurs a
// jobs-directory scan while the same idle episode lasts.
const quotaNoJobRetry = 5 * time.Minute

// quotaRetryDelay is how long a failed job scan, facts read or reservation
// waits before the wake is looked at again.
const quotaRetryDelay = 30 * time.Second

// quotaResumeScanGrace bounds how long a due resume may keep retrying a
// failed job scan before it is handed over.
const quotaResumeScanGrace = 5 * time.Minute

// pendingQuotaFromPane starts the ordered scan at the panes. CROSS JOIN keeps
// idle_wake_panes as the outer table, so the scan visits only the few panes
// that are idle or done and finds each one's candidates by the primary key
// (pane_id, state_change_seq), not by every candidate ever kept.
const pendingQuotaFromPane = ` FROM idle_wake_panes p CROSS JOIN idle_wake_candidates c
ON p.pane_id=c.pane_id AND p.episode_seq=c.state_change_seq`

// pendingQuotaFromCandidate starts a lookup at the candidate. It finds the pane
// by its primary key, so a lookup by event_id stays on the unique index.
const pendingQuotaFromCandidate = ` FROM idle_wake_candidates c
JOIN idle_wake_panes p ON p.pane_id=c.pane_id AND p.episode_seq=c.state_change_seq`

// pendingQuotaWake holds the WHERE conditions shared by the ordered scan and
// the check before each observation. Each query names its own FROM, because
// the join order differs. Reservation rows count even if they have no decision yet.
const pendingQuotaWake = ` WHERE p.agent_status IN ('idle','done')
AND c.settled_at IS NOT NULL
AND (c.decision='suppressed' OR (c.decision='assigned' AND c.materialized_at IS NOT NULL))
AND NOT EXISTS (SELECT 1 FROM quota_stop_decisions d WHERE d.event_id=c.event_id)`

// Keep candidates awaiting confirmation in the scan so that a temporary
// gap in upstream evidence does not reset their no-job retry interval.
const confirmedQuotaPane = ` AND p.upstream_state_local_seq=p.state_change_seq`

// pendingQuotaWakeIDsSQL is the ordered scan's list query.
const pendingQuotaWakeIDsSQL = `SELECT c.event_id` + pendingQuotaFromPane + pendingQuotaWake + ` ORDER BY c.settled_at,c.pane_id,c.state_change_seq`

// pendingQuotaWakeOneSQL reads one wake by its event_id (one placeholder).
const pendingQuotaWakeOneSQL = `SELECT c.pane_id,p.state_change_seq,c.workspace_id,c.label,p.agent_status,c.changed_at,c.due_at,c.settled_at,c.event_id,c.owner_lane,c.text,c.job_id` + pendingQuotaFromCandidate + pendingQuotaWake + confirmedQuotaPane + ` AND c.event_id=?`

func (s *Store) pendingQuotaWakeIDs(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, pendingQuotaWakeIDsSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) pendingQuotaWake(ctx context.Context, id string) (idleWakeCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return scanIdleWakeCandidate(s.db.QueryRowContext(ctx, pendingQuotaWakeOneSQL, id))
}

// quotaObserveOutcome is what one observation did: it read the wake (done),
// found no single eligible job (no job), or failed before reserving and must
// be retried.
type quotaObserveOutcome int

const (
	quotaObserveDone quotaObserveOutcome = iota
	quotaObserveNoJob
	quotaObserveRetry
)

func (q *quotaStopManager) deferQuotaWake(id string, until time.Time) {
	if q.quotaNoJob == nil {
		q.quotaNoJob = make(map[string]time.Time)
	}
	q.quotaNoJob[id] = until
}

// observePending reads eligible wakes in settle order. Caller holds q.mu.
// scanFailed reports that this pass already failed a job scan (in a blocked
// wake): no remaining due wake is scanned, each gets the same retry time.
func (q *quotaStopManager) observePending(ctx context.Context, at time.Time, scanFailed bool) {
	ids, err := q.store.pendingQuotaWakeIDs(ctx)
	if err != nil {
		if ctx.Err() == nil {
			q.logger.Warn("idle-wake pending quota scan unavailable")
		}
		return
	}
	live := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		live[id] = struct{}{}
		if at.Before(q.quotaNoJob[id]) {
			continue
		}
		if scanFailed {
			q.deferQuotaWake(id, at.Add(quotaRetryDelay))
			continue
		}
		candidate, err := q.store.pendingQuotaWake(ctx, id)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				delete(q.quotaNoJob, id)
			} else if ctx.Err() == nil {
				q.logger.Warn("idle-wake pending quota candidate unavailable")
			}
			continue
		}
		outcome, jobScanFailed := q.observeBounded(ctx, candidate, at)
		if ctx.Err() != nil {
			delete(q.quotaNoJob, id)
			continue
		}
		switch outcome {
		case quotaObserveNoJob:
			q.deferQuotaWake(id, at.Add(quotaNoJobRetry))
		case quotaObserveRetry:
			q.deferQuotaWake(id, at.Add(quotaRetryDelay))
			if jobScanFailed {
				scanFailed = true
			}
		case quotaObserveDone:
			delete(q.quotaNoJob, id)
		}
	}
	for id := range q.skipLogged {
		if _, ok := live[id]; !ok {
			delete(q.skipLogged, id)
		}
	}
	for id := range q.quotaNoJob {
		if _, ok := live[id]; !ok {
			delete(q.quotaNoJob, id)
		}
	}
}

func (q *quotaStopManager) observeBounded(ctx context.Context, c idleWakeCandidate, now time.Time) (quotaObserveOutcome, bool) {
	return q.observe(ctx, c, now)
}

// observe reads candidate c's screen once and decides a quota stop on it.
// A no-job outcome reports that the pane has no single active local job to read
// for, so nothing was reserved or read. A retry outcome reports that a scan,
// facts read or reservation failed; the second result says the job scan itself
// failed.
func (q *quotaStopManager) observe(ctx context.Context, c idleWakeCandidate, now time.Time) (quotaObserveOutcome, bool) {
	clock := q.clock
	if clock == nil {
		clock = time.Now
	}
	started := clock()
	if quotaExcluded(c.Label) {
		return quotaObserveNoJob, false
	}
	scanCtx, scanCancel := context.WithTimeout(ctx, quotaStopScanBudget)
	defer scanCancel()
	job, ok, endedJob, err := q.lookupQuotaPane(scanCtx, c.PaneID)
	if err != nil {
		if ctx.Err() == nil {
			q.logger.Warn("quota-stop job scan failed", "pane", c.PaneID, "error", err)
		}
		return quotaObserveRetry, true
	}
	if !ok {
		settled := !c.SettledAt.IsZero() && (c.Status == "idle" || c.Status == "done")
		if settled && endedJob != "" && !q.skipLogged[c.EventID] {
			if q.skipLogged == nil {
				q.skipLogged = make(map[string]bool)
			}
			q.skipLogged[c.EventID] = true
			q.logger.Info("quota-stop observation skipped", "pane", c.PaneID, "job", endedJob, "reason", "no_active_job")
		}
		return quotaObserveNoJob, false
	}
	var inherited, taskID, profile string
	job.Role, inherited, taskID, profile, err = q.jobFacts(job.JobID, job.Role)
	if err != nil {
		if ctx.Err() == nil {
			q.logger.Warn("quota-stop job facts unavailable", "pane", c.PaneID, "job", job.JobID, "error", err)
		}
		return quotaObserveRetry, false
	}
	// Reserve the wake before touching the screen. A restart can never reread it.
	fresh, _, err := q.reserveDecision(scanCtx, c, job, now)
	if err != nil {
		return quotaObserveRetry, false
	}
	if !fresh {
		return quotaObserveDone, false
	}
	scanned := clock()
	// The screen read and herdr's agent explain share one budget, so the herdr
	// lookup cannot add a second timeout to each serial scan.
	readCtx, cancel := context.WithTimeout(ctx, quotaStopReadBudget)
	defer cancel()
	screen, err := q.read(readCtx, c.PaneID)
	readErr := readCtx.Err()
	read := clock()
	timing := []any{"scan_ms", scanned.Sub(started).Milliseconds(), "read_ms", read.Sub(scanned).Milliseconds()}
	if err != nil {
		// A wake is already reserved and cannot be replayed safely. Record a
		// conservative handover using a fresh DB context. The reason says
		// which bound ended the read: its own deadline, the caller's
		// cancellation, or the read command itself.
		reason := "screen_read_failed"
		switch {
		case ctx.Err() != nil:
			reason = "observation_canceled"
		case readErr == context.DeadlineExceeded:
			reason = "screen_read_timeout"
		}
		q.logger.Info("quota-stop observation", append([]any{"pane", c.PaneID, "outcome", reason}, timing...)...)
		dbCtx, done := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer done()
		q.recordDecisionFor(dbCtx, c, job.Role, now, "unknown", "unknown", "handover", reason, "", 0, "", "")
		return quotaObserveDone, false
	}
	rule, agent := herdrQuotaSignal(readCtx, c.PaneID)
	evidence := devinPaneEvidence(readCtx, c.PaneID, agent)
	stop, basis, ok := quotastop.Detect(screen, agent, rule, evidence, now, time.Local)
	// Devin's request-rate-limit text names the account limit but not the rung
	// that drew it: the running profile names the pool (hk 4644).
	stop = fleet.QuotaStopPool(stop, profile)
	outcome := "not_quota"
	if ok {
		outcome = "quota"
	}
	// Every read screen is counted, quota or not, so shadow mode shows that it
	// classified real screens. Screen text is never logged.
	q.logger.Info("quota-stop observation", append([]any{"pane", c.PaneID, "outcome", outcome, "basis", basis}, timing...)...)
	if !ok {
		return quotaObserveDone, false
	}
	// Pool-scoped API credit rejections are left to the job watcher and hub
	// trigger. Command Code credit is account-scoped, so its quota-stop
	// handoff lets the hub mark the account from its placement record.
	if !stop.CreditExhaustedAt.IsZero() && stop.Pool != "commandcode" {
		return quotaObserveDone, false
	}
	// recordDecisionFor logs a failed write itself; there is nothing more to do here.
	_ = q.actOnQuotaStop(ctx, c, job, inherited, taskID, stop, basis, now)
	return quotaObserveDone, false
}

// jobAccount is the account key job's own record names, "" when it names none
// or its ledger cannot be read.
func (q *quotaStopManager) jobAccount(job string) string {
	account, err := fleet.JobAccountKey(filepath.Join(q.root, "jobs"), job)
	if err != nil {
		q.logger.Warn("quota-stop job account unavailable", "job", job, "error", err)
	}
	return account
}

// rungPublishRetry is the wait between publications of a recorded limit, and
// rungPublishUnknownReset how long a limit with no readable reset is retried.
const (
	rungPublishRetry        = 30 * time.Second
	rungPublishUnknownReset = time.Hour
)

// keepRungOut records stop (a Devin free limit) and starts its publication. A
// refresh that fails (the shared lease held by another host, a store error) is
// logged and tried again every publishRetry until the reset has passed.
func (q *quotaStopManager) keepRungOut(ctx context.Context, job string, stop quotastop.Stop, now time.Time) {
	// The hub's placement is told first and for every pool: it is one small
	// message, it sets cooling and nothing else (no sweep, so a shadow decision
	// is never turned into a close), and it does not wait for this node's quota
	// loop or depend on which pools the node publishes.
	if q.hold != nil {
		q.hold(quotaHoldKey(stop.Pool, q.jobAccount(job)), stop.Reset)
	}
	if stop.Pool != "devin-free" || q.recordRung == nil || q.publishRung == nil {
		return
	}
	clock := func() time.Time { return now }
	if err := q.recordRung(job, stop, clock); err != nil {
		q.logger.Warn("free-limit observation failed", "job", job, "error", err)
		return
	}
	until := stop.Reset
	if until.IsZero() {
		until = now.Add(rungPublishUnknownReset)
	}
	wait := q.publishRetry
	if wait <= 0 {
		wait = rungPublishRetry
	}
	go func() {
		ctx := context.WithoutCancel(ctx)
		for {
			err := q.publishRung(ctx, job, time.Now)
			if err == nil {
				return
			}
			q.logger.Warn("free-limit publication failed; retrying", "job", job, "error", err)
			time.Sleep(wait)
			if !time.Now().Before(until) {
				return
			}
		}
	}()
}

// reserveDecision creates the decision row for candidate c if it does not
// exist yet. fresh reports that this call created it; decided reports that the
// row already carries a decision, so the stop was acted on before.
func (q *quotaStopManager) reserveDecision(ctx context.Context, c idleWakeCandidate, job HubActiveJob, now time.Time) (fresh, decided bool, err error) {
	// A reservation made earlier (observe reserves before it reads the screen,
	// actOnQuotaStop reserves again) keeps its attempt: the ledger is not read
	// again, so a transient read failure cannot strand an undecided row.
	var decision string
	q.store.mu.Lock()
	err = q.store.db.QueryRowContext(ctx, `SELECT decision FROM quota_stop_decisions WHERE event_id=?`, c.EventID).Scan(&decision)
	q.store.mu.Unlock()
	switch {
	case err == nil:
		return false, decision != "", nil
	case !errors.Is(err, sql.ErrNoRows):
		return false, false, err
	}
	// The attempt the stop was observed in (ledger view): the hand-over is
	// announced for that attempt only, so a retry after a re-prompt is refused
	// (hk 5224). A ledger that cannot be read reserves nothing: an unbound
	// decision would pass for any later attempt.
	attempt, err := fleet.CurrentAttempt(filepath.Join(q.root, "jobs"), job.JobID)
	if err != nil {
		return false, false, err
	}
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	// A settled idle-wake may have moved during the job or attempt lookup.
	// Read its current sequence under the same lock as the reservation.
	if !c.SettledAt.IsZero() {
		err := q.store.db.QueryRowContext(ctx, `SELECT p.state_change_seq`+pendingQuotaFromCandidate+pendingQuotaWake+confirmedQuotaPane+` AND c.event_id=?`, c.EventID).Scan(&c.StateChangeSeq)
		if errors.Is(err, sql.ErrNoRows) {
			return false, false, nil
		}
		if err != nil {
			return false, false, err
		}
	}
	// A stall examination's candidate keeps its local sequence in the stall wake
	// row, not in the candidate (job_inactivity.go).
	local := int64(c.StateChangeSeq)
	if local == 0 {
		_ = q.store.db.QueryRowContext(ctx, `SELECT state_change_seq FROM quota_stall_wakes WHERE event_id=?`, c.EventID).Scan(&local)
	}
	// The job's pane may have moved before reservation. Never use the
	// previous upstream sequence for a stream state awaiting confirmation.
	var herdrSeq, confirmedSeq int64
	err = q.store.db.QueryRowContext(ctx, `SELECT upstream_state_change_seq,upstream_state_local_seq FROM idle_wake_panes WHERE pane_id=? AND state_change_seq=?`, c.PaneID, local).Scan(&herdrSeq, &confirmedSeq)
	if err == nil && confirmedSeq != local {
		return false, false, errors.New("waiting for upstream pane state confirmation")
	}
	if errors.Is(err, sql.ErrNoRows) && local != 0 {
		return false, false, errors.New("pane state changed before quota reservation")
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, false, err
	}
	observedSeq := local
	if c.Status == "blocked" && c.StateChangeSeq != 0 {
		// Blocked wakes carry their own sequence. Stall wakes resolve
		// theirs from quota_stall_wakes, including blocked examinations.
		observedSeq = 0
	}
	result, err := q.store.db.ExecContext(ctx, `INSERT OR IGNORE INTO quota_stop_decisions(event_id,job,pane,label,created,role,owner,attempt,herdr_seq,observed_seq) VALUES(?,?,?,?,?,?,?,?,?,?)`, c.EventID, job.JobID, c.PaneID, job.AgentLabel, now.UnixMilli(), job.Role, job.OwnerLane, attempt, herdrSeq, observedSeq)
	if err != nil {
		return false, false, err
	}
	if n, _ := result.RowsAffected(); n == 1 {
		return true, false, nil
	}
	if err := q.store.db.QueryRowContext(ctx, `SELECT decision FROM quota_stop_decisions WHERE event_id=?`, c.EventID).Scan(&decision); err != nil {
		return false, false, err
	}
	return false, decision != "", nil
}

// herdrQuotaSignal reads herdr's agent detection for pane: the rule that
// matched and the agent kind. Any failure reads as no signal, so the
// classifier decides alone. herdr 0.9.5 returns agent and matched_rule at the
// top level; the result-wrapped shape is accepted too.
func herdrQuotaSignal(ctx context.Context, pane string) (rule, agent string) {
	out, err := herdrCommandOutput(ctx, pane, "agent", "explain", pane, "--json")
	if err != nil {
		return "", ""
	}
	return parseHerdrExplain(out)
}

// devinPaneEvidence reads the devin CLI's own record of the pane's session:
// herdr names the session id, and the CLI's process log says how its last turn
// ended (hk 4542). Only a devin pane has such a record; any failure is no
// evidence, so the screen classifier decides alone.
func devinPaneEvidence(ctx context.Context, pane, agent string) quotastop.DevinSessionEvidence {
	if !strings.EqualFold(agent, "devin") {
		return quotastop.DevinSessionEvidence{}
	}
	session := herdrPaneSession(ctx, pane)
	if session == "" {
		return quotastop.DevinSessionEvidence{}
	}
	return quotastop.ReadDevinSessionEvidence(quotastop.DevinCLIDir(""), session, time.Local)
}

// herdrPaneSession reads the session id herdr reports for pane. It is the id
// the devin CLI uses for its lock file and log, so it is the whole identity
// the evidence lookup needs.
func herdrPaneSession(ctx context.Context, pane string) string {
	out, err := herdrCommandOutput(ctx, pane, "agent", "list")
	if err != nil {
		return ""
	}
	var listed struct {
		Agents []map[string]any `json:"agents"`
		Result *struct {
			Agents []map[string]any `json:"agents"`
		} `json:"result"`
	}
	if json.Unmarshal(out, &listed) != nil {
		return ""
	}
	agents := listed.Agents
	if agents == nil && listed.Result != nil {
		agents = listed.Result.Agents
	}
	for _, row := range agents {
		if aString(row, "pane_id") == pane {
			return agentSessionValue(row["agent_session"])
		}
	}
	return ""
}

// parseHerdrExplain reads the matched rule and agent kind from herdr agent
// explain JSON. The top-level keys win; a result wrapper fills what they lack.
func parseHerdrExplain(out []byte) (rule, agent string) {
	var reply struct {
		Agent       string          `json:"agent"`
		MatchedRule json.RawMessage `json:"matched_rule"`
		Result      *struct {
			Agent       string          `json:"agent"`
			MatchedRule json.RawMessage `json:"matched_rule"`
		} `json:"result"`
	}
	if json.Unmarshal(out, &reply) != nil {
		return "", ""
	}
	agent, matched := reply.Agent, reply.MatchedRule
	if reply.Result != nil {
		if agent == "" {
			agent = reply.Result.Agent
		}
		if len(matched) == 0 {
			matched = reply.Result.MatchedRule
		}
	}
	return ruleName(matched), agent
}

// ruleName accepts a matched rule as a bare id or as an object with an id.
func ruleName(raw json.RawMessage) string {
	var name string
	if json.Unmarshal(raw, &name) == nil {
		return name
	}
	var obj struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		return obj.ID
	}
	return ""
}

// actOnQuotaStop decides the policy action for a stop recognised on job and
// records it in the outbox. tick then writes the hk quota-stop note and runs
// the hand-over or resume. basis names the signal that recognised the stop.
func (q *quotaStopManager) actOnQuotaStop(ctx context.Context, c idleWakeCandidate, job HubActiveJob, inherited, taskID string, stop quotaStop, basis string, now time.Time) error {
	// The action owns the reservation so direct callers (the stall net) work
	// without observe. A row already decided means this stop was acted on.
	resCtx, resCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	_, decided, err := q.reserveDecision(resCtx, c, job, now)
	resCancel()
	if err != nil {
		q.logger.Warn("quota-stop decision was not reserved", "error", err)
		return err
	}
	if decided {
		return nil
	}
	// A provider limit is a fact about the account, not the pane: keep the rung
	// out of new placements until its reset whatever this stop is decided to be
	// (a wait, a hold, a shadow observation), and whichever path found it: the
	// idle-wake observation and the stall examination both come here, after the
	// wake is reserved and deduplicated (hk 5562). The local record is written
	// before this returns, since the wake is never read again; only the
	// publication, which can take a measurement's time, runs beside it.
	if stop.CreditExhaustedAt.IsZero() {
		q.keepRungOut(ctx, job.JobID, stop, now)
	}
	lookupCtx, lookupCancel := context.WithTimeout(ctx, quotaStopLookupBudget)
	defer lookupCancel()
	policy, policyOK := q.loadPolicy(lookupCtx, now)
	priority, expected, taskOK := q.task(lookupCtx, job, inherited, taskID)
	// Preserve the decision even if the bounded external lookup timed out.
	dbCtx, dbCancel := context.WithTimeout(context.WithoutCancel(lookupCtx), time.Second)
	defer dbCancel()
	q.store.mu.Lock()
	var waits int
	waitErr := q.store.db.QueryRowContext(dbCtx, `SELECT count(*) FROM quota_stop_decisions WHERE job=? AND attempted=1`, job.JobID).Scan(&waits)
	q.store.mu.Unlock()
	decision, reason := quotaDecision(policy, policyOK, priority, expected, waits, stop, now)
	started, _ := time.Parse(time.RFC3339, job.StartedAt)
	if quotaActsFor(job.Role) {
		decision, reason = quotaDecisionJob(policy, policyOK, priority, expected, started, waits, stop, now)
	}
	if job.Role == "reviewer" {
		// A reviewer's limit stop is announced for the hub to carry on to another
		// pool (hk 5690), through the same path as an implementer's, unless the
		// reset is short: then it may wait and be resumed once, after the job's
		// watcher has adopted the wait (hk 5355, hk 5749).
		decision, reason = quotaDecisionReviewer(policy, policyOK, priority, started, expected, waits, stop, now)
	}
	if !taskOK || waitErr != nil {
		decision, reason = "handover", "task_unavailable"
	}
	// herdr refuses agent.prompt on a blocked pane (agent_blocked) and sends
	// nothing, so a blocked wake can only be observed and handed over; a
	// resume would always fail and spend the pane's one wait (hk 2850).
	if c.Status == "blocked" && decision == "wait" {
		decision, reason = "handover", "blocked_dialog"
	}
	reset := "unknown"
	due := int64(0)
	if !stop.Reset.IsZero() {
		reset = stop.Reset.UTC().Format(time.RFC3339)
		sum := sha256.Sum256([]byte(c.EventID))
		due = stop.Reset.Add(time.Duration(1+int(sum[0])%5) * time.Second).UnixMilli()
	}
	q.logger.Info("quota-stop action", "pane", c.PaneID, "basis", basis, "pool", stop.Pool, "decision", decision, "reason", reason)
	creditAt := ""
	if !stop.CreditExhaustedAt.IsZero() {
		creditAt = stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)
	}
	if stop.AutoContinue && decision == "wait" {
		// Written before the wait is recorded, so a tick never reads a wait
		// without its flag; the row is undecided until recordDecisionFor.
		q.store.mu.Lock()
		_, err := q.store.db.ExecContext(dbCtx, `UPDATE quota_stop_decisions SET auto_continue=1 WHERE event_id=?`, c.EventID)
		q.store.mu.Unlock()
		if err != nil {
			return err
		}
	}
	recorded, err := q.recordDecisionFor(dbCtx, c, job.Role, now, stop.Pool, reset, decision, reason, policy.ResumeText, due, creditAt, stop.Window)
	if err != nil || !recorded || decision != "wait" {
		return err
	}
	if job.Role == "reviewer" {
		// The watcher is asked to hold the job until the grace after the reset,
		// whenever it adopts: the time is fixed here, so a repeated request is the
		// same request.
		hold := stop.Reset
		if hold.Before(now) {
			hold = now
		}
		q.store.mu.Lock()
		_, err = q.store.db.ExecContext(dbCtx, `UPDATE quota_stop_decisions SET wait_until=? WHERE event_id=?`, hold.Add(fleet.QuotaReviewerWaitGrace).UnixMilli(), c.EventID)
		q.store.mu.Unlock()
		if err != nil {
			return err
		}
	}
	// The wait is visible on the pane from the moment it is decided; tick
	// refreshes a token that outlives one report and the resume or hand-over
	// clears it.
	if q.quotaWaits(job.Role, stop.Pool) {
		q.showQuotaWait(ctx, c.PaneID, stop.Pool, reset, now)
	}
	return nil
}

// recordDecision deduplicates known resets exactly; unknown resets are scoped
// to an hour so a later independent stop on a reused pane is still reported.
func (q *quotaStopManager) recordDecision(ctx context.Context, c idleWakeCandidate, now time.Time, pool, reset, decision, reason, resume string, due int64) error {
	_, err := q.recordDecisionFor(ctx, c, "", now, pool, reset, decision, reason, resume, due, "", "")
	return err
}

// recordDecisionFor is recordDecision for a job of role: an implementer's
// decision is left for the manager to act on even in shadow mode. recorded is
// false when a duplicate decision or an existing pane+reset left the row as it
// was, so a caller can tell that this call decided nothing.
func (q *quotaStopManager) recordDecisionFor(ctx context.Context, c idleWakeCandidate, role string, now time.Time, pool, reset, decision, reason, resume string, due int64, creditAt, window string) (recorded bool, err error) {
	shadow := !q.act && !quotaActsOn(role, pool)
	q.store.mu.Lock()
	result, err := q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET pool=?,reset=?,decision=?,reason=?,resume_text=?,due=?,action_recorded=?,credit_exhausted_at=?,quota_window=? WHERE event_id=? AND decision='' AND NOT EXISTS (SELECT 1 FROM quota_stop_decisions d WHERE d.pane=? AND d.reset=? AND d.quota_window=? AND d.attempt=(SELECT attempt FROM quota_stop_decisions WHERE event_id=?) AND d.decision<>'' AND d.event_id<>? AND (? <> 'unknown' OR d.created / 3600000 = ?))`, pool, reset, decision, reason, resume, due, boolInt(shadow), creditAt, window, c.EventID, c.PaneID, reset, window, c.EventID, c.EventID, reset, now.UnixMilli()/3600000)
	q.store.mu.Unlock()
	if err != nil {
		q.logger.Warn("quota-stop decision was not recorded", "error", err)
		return false, err
	}
	n, _ := result.RowsAffected()
	if n != 0 {
		q.logger.Info("quota-stop decision", "pane", c.PaneID, "pool", pool, "reset", reset, "decision", decision, "reason", reason, "shadow", shadow)
	}
	return n != 0, nil
}

// startPasses enables asynchronous requests before starting the daemon's
// single consumer. Its done channel follows the daemon context.
func (q *quotaStopManager) startPasses(ctx context.Context) chan struct{} {
	wake := make(chan struct{}, 1)
	q.passMu.Lock()
	q.passWake = wake
	q.passMu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case <-wake:
				q.passMu.Lock()
				request := q.pendingPass
				q.pendingPass = nil
				q.passMu.Unlock()
				q.tick(ctx, request.at, request.advance)
			}
		}
	}()
	return done
}

// requestPass schedules quota work without waiting for an in-flight pass.
// Without a daemon consumer the same pass runs synchronously.
func (q *quotaStopManager) requestPass(ctx context.Context, at time.Time, advance bool) {
	q.passMu.Lock()
	if q.passWake == nil {
		q.passMu.Unlock()
		q.tick(ctx, at, advance)
		return
	}
	if q.pendingPass == nil {
		q.pendingPass = &quotaPassRequest{at: at, advance: advance}
		// Only the first request in a batch signals the worker. The worker
		// consumes the signal before clearing the batch.
		select {
		case q.passWake <- struct{}{}:
		default:
		}
	} else {
		if at.After(q.pendingPass.at) {
			q.pendingPass.at = at
		}
		q.pendingPass.advance = q.pendingPass.advance || advance
	}
	q.passMu.Unlock()
}

func (q *quotaStopManager) tick(ctx context.Context, now time.Time, advance bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	scanFailed := false
	if advance {
		scanFailed = q.drainBlocked(ctx, now)
	}
	q.observePending(ctx, now, scanFailed)
	if ctx.Err() == nil {
		q.finishPass(ctx, now)
	}
}

// finishPass refreshes waits and clears, then drains the outbox. Caller holds q.mu.
func (q *quotaStopManager) finishPass(ctx context.Context, now time.Time) {
	// A pending wait keeps its pane token before the outbox can clear it.
	q.refreshQuotaWaits(ctx, now)
	// A clear herdr refused earlier is tried again until the token lapses.
	q.retryQuotaClears(ctx, now)
	// The outbox is drained separately from the one-per-wake screen read.
	q.store.mu.Lock()
	rows, err := q.store.db.QueryContext(ctx, `SELECT event_id,job,pane,label,pool,reset,decision,reason,resume_text,due,attempted,hk_recorded,action_recorded,created,action_retry,role,owner,attempt,wait_until,wait_requested,wait_adopted,credit_exhausted_at,auto_continue,quota_window FROM quota_stop_decisions WHERE decision<>'' AND ((hk_recorded=0 AND hk_retry<=?) OR (action_recorded=0 AND action_retry<=? AND (decision='handover' OR due<=? OR (decision='wait' AND role='reviewer' AND wait_adopted=0)))) ORDER BY action_recorded, event_id LIMIT 1`, now.UnixMilli(), now.UnixMilli(), now.UnixMilli())
	if err != nil {
		q.store.mu.Unlock()
		return
	}
	type row struct {
		id, job, pane, label, pool, reset, decision, reason, text, role, owner, attempt string
		due, created, actionRetry                                                       int64
		waitUntil, waitRequested, waitAdopted                                           int64
		attempted, hk, action                                                           int
		creditAt, window                                                                string
		autoContinue                                                                    int
	}
	var pending []row
	for rows.Next() {
		var r row
		if rows.Scan(&r.id, &r.job, &r.pane, &r.label, &r.pool, &r.reset, &r.decision, &r.reason, &r.text, &r.due, &r.attempted, &r.hk, &r.action, &r.created, &r.actionRetry, &r.role, &r.owner, &r.attempt, &r.waitUntil, &r.waitRequested, &r.waitAdopted, &r.creditAt, &r.autoContinue, &r.window) == nil {
			pending = append(pending, r)
		}
	}
	_ = rows.Close()
	q.store.mu.Unlock()
	for _, r := range pending {
		sum := sha256.Sum256([]byte(r.id))
		key := hex.EncodeToString(sum[:])
		msg := fmt.Sprintf("[quota-stop] %s %s %s reset=%s decision=%s reason=%s", r.job, r.pane, r.pool, r.reset, r.decision, r.reason)
		// An action may be due while hk is still in backoff; do not retry hk early.
		var hkDue int64
		q.store.mu.Lock()
		_ = q.store.db.QueryRowContext(ctx, `SELECT hk_retry FROM quota_stop_decisions WHERE event_id=?`, r.id).Scan(&hkDue)
		q.store.mu.Unlock()
		if r.hk == 0 && hkDue <= now.UnixMilli() {
			if e := q.hk.note(ctx, "quota-stop/"+key, r.job, msg+"\n"); e == nil {
				q.update(ctx, r.id, "hk_recorded", 1)
			} else {
				q.store.mu.Lock()
				_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET hk_retry=? WHERE event_id=?`, now.Add(time.Minute).UnixMilli(), r.id)
				q.store.mu.Unlock()
			}
		}
		if r.action != 0 || r.actionRetry > now.UnixMilli() {
			continue
		}
		// An implementer is acted on whatever --quota-stop-act says (hk
		// 3334); every other role is only recorded unless the flag is set.
		if !q.act && !quotaActsOn(r.role, r.pool) {
			q.update(ctx, r.id, "action_recorded", 1)
			continue
		}
		if r.decision == "handover" && quotaActsOn(r.role, r.pool) {
			q.handOver(ctx, r.id, r.job, r.pane, r.owner, r.pool, r.reset, r.attempt, r.creditAt, r.window, r.created, now)
			continue
		}
		if r.decision == "handover" {
			event := emitRecord{Type: "lane.event", Epoch: 1, CreatedAt: time.UnixMilli(r.created).UTC().Format(time.RFC3339Nano), OwnerLane: "operator-desk", EventID: "quota-stop:" + key, Text: msg}
			if _, e := ensureLaneEmitRecord(q.root, event); e == nil {
				if q.enqueue != nil {
					q.enqueue(hubScannedRelayEvent{Kind: "lane.event", HubActiveJob: HubActiveJob{JobID: laneEventTransportID("operator-desk", event.EventID), Epoch: 1, OwnerLane: "operator-desk"}, EventID: event.EventID, Text: msg})
				}
				q.update(ctx, r.id, "action_recorded", 1)
				q.clearQuotaWait(ctx, r.pane, now)
			} else {
				q.backoffAction(ctx, r.id, now)
			}
			continue
		}
		// A reviewer's wait is resumed only once its watcher has adopted it (hk
		// 5749): until then the tick asks, and hands the stop over if nobody answers.
		if r.decision == "wait" && r.role == "reviewer" && r.waitAdopted == 0 {
			q.negotiateReviewerWait(ctx, r.id, r.job, r.pane, r.pool, r.reset, r.attempt, r.created, r.waitUntil, r.waitRequested, now)
			continue
		}
		if r.due > now.UnixMilli() {
			continue
		}
		// Resume support requires a fresh pane identity and screen check at execution.
		// An unproven target is left untouched and handed over instead.
		job, ok, err := q.jobForPane(ctx, r.pane)
		if err != nil {
			if ctx.Err() == nil {
				q.logger.Warn("quota-stop job scan failed", "pane", r.pane, "job", r.job, "error", err)
			}
			if now.After(time.UnixMilli(r.due).Add(quotaResumeScanGrace)) {
				q.failResume(ctx, r.id, r.pane, "job_scan_failed", now)
			} else {
				q.backoffAction(ctx, r.id, now)
			}
			continue
		}
		if !ok || job.JobID != r.job || job.AgentLabel != r.label {
			q.failResume(ctx, r.id, r.pane, "target_changed", now)
			continue
		}
		if r.role == "reviewer" {
			// The handshake must still stand at the reset: the attempt is the one that
			// adopted, and a watcher holds the job now. A watcher that exited after
			// adopting leaves the stop to be handed over (hk 5749).
			if reason := q.reviewerWaitStands(r.job, r.attempt, r.waitUntil); reason != "" {
				q.failResume(ctx, r.id, r.pane, reason, now)
				continue
			}
		}
		if r.attempted != 0 {
			q.failResume(ctx, r.id, r.pane, "submission_unproven", now)
			continue
		}
		// A pane that is blocked now is never resumed, and its screen is not read: herdr would refuse the
		// prompt, and the refusal would spend the one wait. Hand it over
		// without marking an attempt.
		var status string
		q.store.mu.Lock()
		_ = q.store.db.QueryRowContext(ctx, `SELECT agent_status FROM idle_wake_panes WHERE pane_id=?`, r.pane).Scan(&status)
		q.store.mu.Unlock()
		if status == "blocked" {
			q.failResume(ctx, r.id, r.pane, "blocked_dialog", now)
			continue
		}
		readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		screen, e := q.read(readCtx, r.pane)
		cancel()
		if e != nil {
			q.failResume(ctx, r.id, r.pane, "screen_unavailable", now)
			continue
		}
		// The re-read names the pane's herdr agent kind as the stop was read, so an
		// indented devin banner is read here too (hk 4680). An explain failure
		// leaves the kind empty: the re-read then refuses, which is fail-closed.
		explainCtx, cancelExplain := context.WithTimeout(ctx, 10*time.Second)
		_, agent := herdrQuotaSignal(explainCtx, r.pane)
		cancelExplain()
		stop, classified := quotastop.ClassifyAgent(screen, agent, now, time.Local)
		if r.autoContinue == 1 && !(classified && stop.Choice) {
			// The wait was decided on Claude's self-continuing footer (hk 8445).
			// At the reset Claude has usually resumed already, so the screen shows
			// its output or no stop: that is the resume, not a changed screen. A
			// typed resume could cancel a continue still under way, so nothing is
			// typed and nothing is handed over; the action is closed. A dialog
			// still hands over below.
			q.update(ctx, r.id, "action_recorded", 1)
			q.clearQuotaWait(ctx, r.pane, now)
			continue
		}
		if !classified || !stop.SamePool(r.pool) || stop.Choice {
			q.failResume(ctx, r.id, r.pane, "screen_changed_or_dialog", now)
			continue
		}
		if r.role == "reviewer" {
			// The screen reads took time: the handshake is checked again at the
			// send boundary, before the wait is spent (hk 5749).
			if reason := q.reviewerWaitStands(r.job, r.attempt, r.waitUntil); reason != "" {
				q.failResume(ctx, r.id, r.pane, reason, now)
				continue
			}
		}
		q.store.mu.Lock()
		result, e := q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET attempted=1 WHERE event_id=? AND attempted=0 AND NOT EXISTS (SELECT 1 FROM quota_stop_decisions d WHERE d.job=? AND d.attempted=1) AND (
			(observed_seq>0 AND EXISTS (SELECT 1 FROM idle_wake_panes p WHERE p.pane_id=quota_stop_decisions.pane AND p.state_change_seq=quota_stop_decisions.observed_seq AND p.agent_status IN ('idle','done')))
			OR (observed_seq=0 AND (EXISTS (SELECT 1 FROM idle_wake_candidates c JOIN idle_wake_panes p ON p.pane_id=c.pane_id AND p.state_change_seq=c.state_change_seq WHERE c.event_id=? AND p.agent_status IN ('idle','done')) OR EXISTS (SELECT 1 FROM quota_stall_wakes c JOIN idle_wake_panes p ON p.pane_id=c.pane_id AND p.state_change_seq=c.state_change_seq WHERE c.event_id=? AND p.agent_status IN ('idle','done'))))
		)`, r.id, r.job, r.id, r.id)
		q.store.mu.Unlock()
		if e != nil {
			q.backoffAction(ctx, r.id, now)
			continue
		}
		n, _ := result.RowsAffected()
		if n != 1 {
			q.failResume(ctx, r.id, r.pane, "resume_limit_or_state_changed", now)
			continue
		}
		marker := relayNonce(relayHeld{Lane: "operator-desk", JobID: r.id, Text: r.text})
		sendCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		sent := q.send(sendCtx, r.pane, r.pool, r.text+" "+marker)
		cancel()
		if sent.Outcome == relayInjectDelivered && sent.Evidence != "" && slices.Contains(sent.Proven, marker) {
			q.update(ctx, r.id, "action_recorded", 1)
			q.clearQuotaWait(ctx, r.pane, now)
			if quotaActsOn(r.role, r.pool) {
				q.infoToOwner(r.owner, "quota-stop-resumed:"+r.id, fmt.Sprintf("resumed %s (%s quota reset) in pane %s", r.job, r.pool, r.pane), ownerNoticeFor(r.job, fleet.QuotaStopResumeReason, false), now)
			}
		} else {
			reason := "submission_unproven"
			switch sent.Evidence {
			case relayAccountPromptEvidence:
				reason = "account_prompt" // hk 11019: nothing was typed.
			case relayAgyQuotaDialogEvidence:
				reason = "agy_quota_dialog" // hk 11940: nothing was typed.
			}
			q.failResume(ctx, r.id, r.pane, reason, now)
		}
	}
}

// negotiateReviewerWait is the manager's side of a reviewer wait's handshake
// (hk 5749). It asks the job's watcher to adopt the wait (the request is a ledger
// event; a watcher is started when none holds the watch lock), then looks for
// the watcher's acknowledgement; the row is resumed at its reset only once one is
// seen. Without an acknowledgement within quotaWaitAdoptBound of the decision,
// or when the request cannot be written within it, the row becomes a hand-over,
// as every reviewer stop without a wait is. An attempt that is over has nothing
// left to wait for or hand over. A wait whose request is in the ledger but whose
// wait_requested write was lost (the daemon exited between the two) is still
// adopted by an on-time acknowledgement, even after the bound.
func (q *quotaStopManager) negotiateReviewerWait(ctx context.Context, id, job, pane, pool, reset, attempt string, created, until, requested int64, now time.Time) {
	bound := time.UnixMilli(created).Add(quotaWaitAdoptBound)
	giveUp := !now.Before(bound)
	again := func() {
		if giveUp {
			q.failResume(ctx, id, pane, "wait_not_adopted", now)
			return
		}
		q.store.mu.Lock()
		_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET action_retry=? WHERE event_id=?`, now.Add(time.Second).UnixMilli(), id)
		q.store.mu.Unlock()
	}
	if until == 0 || q.wait.request == nil || q.wait.adopted == nil {
		again()
		return
	}
	untilAt := time.UnixMilli(until)
	if requested == 0 && giveUp {
		// The bound ran out before this manager noted the request. The request may
		// still stand in the ledger, so an on-time acknowledgement of this attempt
		// and until adopts the wait; no new handshake starts after the bound.
		if ackedAt, err := q.wait.adopted(job, attempt, untilAt); err == nil && !ackedAt.IsZero() && !ackedAt.After(bound) {
			q.store.mu.Lock()
			_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET wait_adopted=? WHERE event_id=?`, now.UnixMilli(), id)
			q.store.mu.Unlock()
			return
		}
		q.failResume(ctx, id, pane, "wait_not_adopted", now)
		return
	}
	if requested == 0 {
		stop := quotastop.Stop{Pool: pool}
		if at, err := time.Parse(time.RFC3339, reset); err == nil {
			stop.Reset = at
		}
		sent, err := q.wait.request(ctx, job, pane, attempt, stop, untilAt)
		if err != nil {
			q.logger.Warn("quota-stop wait request failed", "job", job, "error", err)
			again()
			return
		}
		if !sent {
			q.update(ctx, id, "action_recorded", 1)
			q.clearQuotaWait(ctx, pane, now)
			return
		}
		q.store.mu.Lock()
		_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET wait_requested=? WHERE event_id=?`, now.UnixMilli(), id)
		q.store.mu.Unlock()
		if q.wait.keep != nil {
			if err := q.wait.keep(ctx, job, pane); err != nil {
				q.logger.Warn("quota-stop watcher could not be started for the wait", "job", job, "error", err)
			}
		}
	}
	if ackedAt, err := q.wait.adopted(job, attempt, untilAt); err == nil && !ackedAt.IsZero() {
		if ackedAt.After(bound) {
			// An acknowledgement written after the bound does not adopt the wait:
			// the manager gave up at the deadline, whenever its tick ran.
			q.failResume(ctx, id, pane, "wait_not_adopted", now)
			return
		}
		q.store.mu.Lock()
		_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET wait_adopted=? WHERE event_id=?`, now.UnixMilli(), id)
		q.store.mu.Unlock()
		return
	}
	again()
}

// reviewerWaitStands says why a reviewer's adopted wait no longer holds at its
// reset, or "" when it does: the acknowledgement still names the attempt the
// manager observed and the until it asked for, and a watcher holds the job's
// watch lock now.
func (q *quotaStopManager) reviewerWaitStands(job, attempt string, until int64) string {
	if q.wait.adopted == nil || q.wait.live == nil {
		return "wait_not_adopted"
	}
	if ackedAt, err := q.wait.adopted(job, attempt, time.UnixMilli(until)); err != nil || ackedAt.IsZero() {
		return "wait_lost"
	}
	if !q.wait.live(job) {
		return "watcher_gone"
	}
	return ""
}

// handOver announces a quota stop to the hub. The hub stores a guarded
// hand-over row with the successor before asking the node to close the pane
// and write handed_over_to. See docs/quota-stop.md. A completed author's stop
// is not announced: its owner gets one blocked lane event, then the row is
// retired as author_completed.
func (q *quotaStopManager) handOver(ctx context.Context, id, job, pane, owner, pool, reset, attempt, creditAt, window string, created int64, now time.Time) {
	stop := quotastop.Stop{Pool: pool, Window: window, PaneSeq: q.observedSeq(ctx, id)}
	if at, err := time.Parse(time.RFC3339, reset); err == nil {
		stop.Reset = at
	}
	if at, err := time.Parse(time.RFC3339Nano, creditAt); err == nil {
		stop.CreditExhaustedAt = at.UTC()
	}
	if q.announce == nil {
		q.backoffAction(ctx, id, now)
		return
	}
	if err := q.announce(ctx, job, pane, attempt, stop); err != nil {
		if errors.Is(err, fleet.ErrQuotaStopJobCompleted) {
			q.notifyCompletedAuthor(ctx, id, job, pane, owner, pool, reset, created, now)
			return
		}
		if errors.Is(err, errQuotaStopPaneReused) {
			// The pane is another job's now: a terminal refusal, never retried
			// (hk 5808). The pane's wait token is left to its own expiry.
			q.retireAction(ctx, id, "pane_reused")
			return
		}
		q.backoffAction(ctx, id, now)
		return
	}
	q.update(ctx, id, "action_recorded", 1)
	q.clearQuotaWait(ctx, pane, now)
}

// notifyCompletedAuthor tells the owner of a completed author that it stopped
// on a quota limit: nothing resumes or replaces it. The durable lane record is
// written before the row is retired; a failed write backs the row off so the
// next pass retries. With no owner, one warning names the job and the row is
// retired anyway.
func (q *quotaStopManager) notifyCompletedAuthor(ctx context.Context, id, job, pane, owner, pool, reset string, created int64, now time.Time) {
	if owner == "" {
		q.logger.Warn("quota-stop completed author has no owner", "job", job)
		q.retireAction(ctx, id, "author_completed")
		return
	}
	if reset == "" {
		reset = "unknown"
	}
	text := fmt.Sprintf("[%s] BLOCKED | stopped on a %s usage limit after READY; nothing resumes or replaces a completed job | pane=%s reset=%s | if its PR still needs work: prompt it after the reset, or spawn a successor on the PR branch", job, pool, pane, reset)
	eventID := "quota-stop-completed:" + id
	if err := stallLaneEvent(q.root, q.enqueue, owner, eventID, "blocked", text, pane, time.UnixMilli(created).UTC(), nil); err != nil {
		q.logger.Warn("quota-stop completed-author notice was not written", "job", job, "error", err)
		q.backoffAction(ctx, id, now)
		return
	}
	q.retireAction(ctx, id, "author_completed")
	q.clearQuotaWait(ctx, pane, now)
}

// retireAction records a hand-over that will never be announced for this
// decision: the row is done with result, so no tick selects it again (hk 5808).
func (q *quotaStopManager) retireAction(ctx context.Context, id, result string) {
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET action_recorded=1,result=? WHERE event_id=?`, result, id)
}

// observedSeq is the herdr state_change_seq of the pane when the stop decided
// under event id was reserved, zero when none was known. The announcement carries
// it so the hub's close is fenced to that pane state (hk 5690). It is herdr's own
// sequence, recorded with the decision for every wake source (idle, stall, blocked),
// never the wake table's local counter.
func (q *quotaStopManager) observedSeq(ctx context.Context, id string) int64 {
	var seq int64
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	if q.store.db.QueryRowContext(ctx, `SELECT herdr_seq FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&seq) != nil {
		return 0
	}
	return seq
}

// infoToOwner sends the owner one info lane event about the job notice names
// (hk 5454: the job's --owner-notify mode decides it at the hub); a lane event
// that cannot be written is dropped, since the action it reports is already done.
func (q *quotaStopManager) infoToOwner(owner, eventID, text string, notice *ownerInfoNotice, now time.Time) {
	if owner == "" || q.enqueue == nil {
		return
	}
	record := emitRecord{Type: "lane.event", Epoch: 1, CreatedAt: now.UTC().Format(time.RFC3339Nano), OwnerLane: owner, EventID: eventID, Text: text, NotifyType: "info", Notice: notice}
	if _, err := ensureLaneEmitRecord(q.root, record); err != nil {
		q.logger.Warn("quota-stop owner notice was not written", "error", err)
		return
	}
	q.enqueue(hubScannedRelayEvent{Kind: "lane.event", NotifyType: "info", Notice: notice, HubActiveJob: HubActiveJob{JobID: laneEventTransportID(owner, eventID), Epoch: 1, OwnerLane: owner}, EventID: eventID, Text: text})
}

func (q *quotaStopManager) update(ctx context.Context, id, col string, value int) {
	if col != "hk_recorded" && col != "action_recorded" {
		return
	}
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET `+col+`=? WHERE event_id=?`, value, id)
}

// quotaResumeScreenOK reports whether a typed resume may go into a pane whose
// screen still shows the stop of pool. A dialog, another pool, a missing
// composer, and Claude's self-continuing footer (AutoContinue, hk 8445) all
// refuse it: typing under that footer may cancel Claude's own continue.
func quotaResumeScreenOK(pool, harness, screen string, now time.Time, local *time.Location) bool {
	stop, ok := quotastop.ClassifyAgent(screen, harness, now, local)
	_, composerOK := relayComposer(harness, screen)
	return ok && stop.SamePool(pool) && !stop.Choice && !stop.AutoContinue && composerOK
}

func (q *quotaStopManager) failResume(ctx context.Context, id, pane, reason string, now time.Time) {
	q.store.mu.Lock()
	_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET decision='handover',reason=?,hk_recorded=0 WHERE event_id=?`, reason, id)
	q.store.mu.Unlock()
	// The wait ended in a hand-over, so the pane stops advertising it.
	q.clearQuotaWait(ctx, pane, now)
}

func (q *quotaStopManager) backoffAction(ctx context.Context, id string, now time.Time) {
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET action_retry=? WHERE event_id=?`, now.Add(time.Minute).UnixMilli(), id)
}

// drainBlocked observes one due blocked wake and reports whether its job scan
// failed, so the pass puts due idle wakes off too. processed is written after
// the observation: a retry keeps the row unprocessed and moves due_at, while a
// reservation row already created keeps the wake from being read again.
func (q *quotaStopManager) drainBlocked(ctx context.Context, now time.Time) bool {
	q.store.mu.Lock()
	rows, err := q.store.db.QueryContext(ctx, `SELECT b.event_id,b.pane_id,b.workspace_id,b.label,b.state_change_seq,b.changed_at FROM quota_blocked_wakes b JOIN idle_wake_panes p ON p.pane_id=b.pane_id AND p.state_change_seq=b.state_change_seq AND p.upstream_state_local_seq=p.state_change_seq AND p.agent_status='blocked' WHERE b.processed=0 AND b.due_at<=? ORDER BY b.due_at LIMIT 1`, now.UnixMilli())
	var c idleWakeCandidate
	var seq, changed int64
	found := false
	if err == nil {
		if rows.Next() && rows.Scan(&c.EventID, &c.PaneID, &c.WorkspaceID, &c.Label, &seq, &changed) == nil {
			found = true
		}
		_ = rows.Close()
	}
	q.store.mu.Unlock()
	if !found || err != nil {
		return false
	}
	c.Status = "blocked"
	c.StateChangeSeq = uint64(seq)
	c.ChangedAt = time.UnixMilli(changed)
	outcome, scanFailed := q.observeBounded(ctx, c, now)
	if ctx.Err() != nil {
		return scanFailed
	}
	q.store.mu.Lock()
	if outcome == quotaObserveRetry {
		_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_blocked_wakes SET due_at=? WHERE event_id=? AND processed=0`, now.Add(quotaRetryDelay).UnixMilli(), c.EventID)
	} else {
		_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_blocked_wakes SET processed=1 WHERE event_id=? AND processed=0`, c.EventID)
	}
	q.store.mu.Unlock()
	return scanFailed
}
