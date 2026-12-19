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
	// hold asks the hub to keep new placements off a pool band until a time (a
	// placement-only hold, fleetStateKindHold); nil sends none.
	hold func(pool string, until time.Time)
	// publishRetry is how long a failed publication waits before it is tried
	// again; zero is rungPublishRetry.
	publishRetry time.Duration
	mu           sync.Mutex
	lastPolicy   time.Time
	policy       quotaPolicy
	policyOK     bool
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
	_, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS quota_stop_decisions (event_id TEXT PRIMARY KEY, job TEXT NOT NULL, pane TEXT NOT NULL, label TEXT NOT NULL, pool TEXT NOT NULL DEFAULT '', reset TEXT NOT NULL DEFAULT '', decision TEXT NOT NULL DEFAULT '', reason TEXT NOT NULL DEFAULT '', resume_text TEXT NOT NULL DEFAULT '', due INTEGER NOT NULL DEFAULT 0, attempted INTEGER NOT NULL DEFAULT 0, hk_recorded INTEGER NOT NULL DEFAULT 0, action_recorded INTEGER NOT NULL DEFAULT 0, hk_retry INTEGER NOT NULL DEFAULT 0, created INTEGER NOT NULL DEFAULT 0, result TEXT NOT NULL DEFAULT '')`)
	if err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS quota_blocked_wakes (event_id TEXT PRIMARY KEY, pane_id TEXT NOT NULL, workspace_id TEXT NOT NULL, label TEXT NOT NULL, state_change_seq INTEGER NOT NULL, changed_at INTEGER NOT NULL, due_at INTEGER NOT NULL, processed INTEGER NOT NULL DEFAULT 0)`); err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS quota_stall_wakes (event_id TEXT PRIMARY KEY, pane_id TEXT NOT NULL, state_change_seq INTEGER NOT NULL)`); err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS quota_observations (event_id TEXT PRIMARY KEY, pane_id TEXT NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', label TEXT NOT NULL DEFAULT '', agent_status TEXT NOT NULL, state_change_seq INTEGER NOT NULL, episode_seq INTEGER NOT NULL, changed_at INTEGER NOT NULL, due_at INTEGER NOT NULL, claimed_until INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, completed INTEGER NOT NULL DEFAULT 0, outcome TEXT NOT NULL DEFAULT '', created INTEGER NOT NULL DEFAULT 0)`); err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS quota_observations_due ON quota_observations(completed,due_at)`); err != nil {
		return nil, err
	}
	// Claims from a previous process are recoverable at startup.
	if _, err := s.db.Exec(`UPDATE quota_observations SET claimed_until=0 WHERE completed=0`); err != nil {
		return nil, err
	}
	// On upgrade carry pending eligible idle candidates and blocked wakes
	// forward into the observation journal; finalized decisions remain in
	// quota_stop_decisions for deduplication.
	if _, err := s.db.Exec(`INSERT OR IGNORE INTO quota_observations(event_id,pane_id,workspace_id,label,agent_status,state_change_seq,episode_seq,changed_at,due_at,created) SELECT c.event_id,c.pane_id,c.workspace_id,c.label,c.agent_status,c.state_change_seq,CASE WHEN c.episode_seq=0 THEN c.state_change_seq ELSE c.episode_seq END,c.changed_at,c.due_at,c.changed_at FROM idle_wake_candidates c WHERE c.decision IN ('assigned','suppressed') AND c.settled_at IS NOT NULL`); err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`INSERT OR IGNORE INTO quota_observations(event_id,pane_id,workspace_id,label,agent_status,state_change_seq,episode_seq,changed_at,due_at,created) SELECT b.event_id,b.pane_id,b.workspace_id,b.label,'blocked',b.state_change_seq,b.state_change_seq,b.changed_at,b.due_at,b.changed_at FROM quota_blocked_wakes b WHERE b.processed=0`); err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(`UPDATE quota_blocked_wakes SET processed=1 WHERE processed=0`); err != nil {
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
	// post_ready marks a stop of a completed author job whose task is still
	// reviewing (hk 9397): its policy row is reported to the owner lane as one
	// blocked lane event and never acted on; task_id and pr name what the notice
	// reports.
	if !storeHasColumn(s.db, "quota_stop_decisions", "post_ready") {
		if _, err := s.db.Exec(`ALTER TABLE quota_stop_decisions ADD COLUMN post_ready INTEGER NOT NULL DEFAULT 0`); err != nil {
			return nil, err
		}
	}
	for _, column := range []string{"role", "owner", "attempt", "quota_window", "task_id", "pr"} {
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
		policy:  func(ctx context.Context) ([]byte, error) { return fleet.HKDocumentAnswer(ctx, quotaStopPolicyKey) },
		task:    func(ctx context.Context, id string) ([]byte, error) { return fleet.HKTaskAnswer(ctx, id) },
		changes: fleet.HKTaskPRs,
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
		if (pool == "devin-free" && harness != "devin") || (pool == "devin" && harness != "devin") || (pool == "claude" && harness != "claude") || (pool == "codex" && harness != "codex") {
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
	policy  func(context.Context) ([]byte, error)
	task    func(context.Context, string) ([]byte, error)
	tasks   func(context.Context, int64) ([]byte, error)
	changes func(context.Context, string) ([]fleet.PRChange, error)
	job     func(context.Context, string) (map[string]any, error)
	note    func(ctx context.Context, key, job, body string) error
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

// activeJobForPane scans active jobs bound to pane. It reads through the inbox
// index (docs/job-event-index.md), so a lookup costs a stat per job directory
// and re-reads only the directories that changed. count is every active match,
// so a caller can tell no job from more than one; revived marks a completed
// job restored by a completed-pane revive.
func (q *quotaStopManager) activeJobForPane(ctx context.Context, pane string) (HubActiveJob, int, bool, error) {
	var found HubActiveJob
	count := 0
	revived := false
	now := time.Now()
	activeCutoff, staleCutoff := now.Add(-hubJobActiveMaxAge()), now.Add(-hubJobStaleAge())
	err := hubIndexFor(q.root).visitJobs(ctx, false, func(job *hubIndexedJob) bool {
		if scanned, ok := job.reduction.scanned(activeCutoff, staleCutoff); ok && scanned.job.Pane == pane {
			found = scanned.job
			count++
			revived = job.reduction.revived
		}
		return true
	})
	return found, count, revived, err
}

// jobForPane finds the one active job bound to pane.
func (q *quotaStopManager) jobForPane(ctx context.Context, pane string) (HubActiveJob, bool) {
	found, count, _, err := q.activeJobForPane(ctx, pane)
	if err != nil {
		return HubActiveJob{}, false
	}
	return found, count == 1 && found.JobID != "" && !quotaExcluded(found.AgentLabel)
}

func (q *quotaStopManager) completedJobForPane(ctx context.Context, pane string) (HubActiveJob, bool) {
	job, ok, _ := q.completedJobForPaneChecked(ctx, pane)
	return job, ok
}

// completedJobForPaneChecked is completedJobForPane with index errors
// propagated so a transient scan failure cannot consume a wake as NoJob.
func (q *quotaStopManager) completedJobForPaneChecked(ctx context.Context, pane string) (HubActiveJob, bool, error) {
	jobs, err := hubIndexFor(q.root).completedJobsByPane(ctx)
	if err != nil {
		return HubActiveJob{}, false, err
	}
	found, ok := jobs[pane]
	if !ok || found.JobID == "" || quotaExcluded(found.AgentLabel) {
		return HubActiveJob{}, false, nil
	}
	if !q.jobOwnsPane(found.JobID, pane) {
		return HubActiveJob{}, false, nil
	}
	return found, true, nil
}

// jobOwnsPane reports whether job is the newest binding of pane in the job's
// herdr session. A job with no binding of pane is allowed as a legacy fixture.
func (q *quotaStopManager) jobOwnsPane(jobID, pane string) bool {
	cands := quotaPaneBindings(q.root, pane)
	var own *paneBindingCandidate
	for i := range cands {
		if cands[i].jobID == jobID {
			own = &cands[i]
		}
	}
	if own == nil {
		return true
	}
	newest := *own
	for _, cand := range cands {
		if cand.session == own.session && newerPaneBinding(cand, newest) {
			newest = cand
		}
	}
	return newest.jobID == jobID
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
func (q *quotaStopManager) jobFacts(jobID, scanned string) (role, inherited, taskID, profile string) {
	dir := filepath.Join(q.root, "jobs", jobID, "events")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return scanned, "", "", ""
	}
	role = scanned
	claimRole, spawnRole := "", ""
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		contents, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil || len(contents) > 16<<10 {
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
	return role, inherited, taskID, profile
}

// jobPRFacts reads the job's newest job.joined PR and newest job.spawned cwd
// from its events, for the same association the pane sweep uses.
func (q *quotaStopManager) jobPRFacts(jobID string) (joinedPR, cwd string) {
	dir := filepath.Join(q.root, "jobs", jobID, "events")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", ""
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		contents, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil || len(contents) > 16<<10 {
			continue
		}
		var ev struct {
			Kind    string `json:"kind"`
			Type    string `json:"type"`
			PR      string `json:"pr"`
			CWD     string `json:"cwd"`
			Payload struct {
				PR  string `json:"pr"`
				CWD string `json:"cwd"`
			} `json:"payload"`
		}
		if json.Unmarshal(contents, &ev) != nil {
			continue
		}
		kind := ev.Kind
		if kind == "" {
			kind = ev.Type
		}
		switch kind {
		case "job.joined":
			if pr := firstHubValue(ev.PR, ev.Payload.PR); pr != "" {
				joinedPR = pr
			}
		case "job.spawned":
			if dir := firstHubValue(ev.CWD, ev.Payload.CWD); dir != "" {
				cwd = dir
			}
		}
	}
	return joinedPR, cwd
}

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
				_ = os.WriteFile(cache, []byte(doc.Body), 0600)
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

// quotaTaskDetails is the hk task metadata a quota stop needs: the values the
// policy row reads and, for a completed author job, the reviewing state,
// terminal category, task id and PR.
type quotaTaskDetails struct {
	taskID   string
	priority int
	expected time.Duration
	state    string
	category string
	pr       string
}

func quotaTaskPR(value any) string {
	switch v := value.(type) {
	case string:
		return strings.TrimSpace(v)
	case float64:
		if v > 0 && v == float64(int64(v)) {
			return strconv.FormatInt(int64(v), 10)
		}
	case json.Number:
		if n, err := strconv.ParseInt(v.String(), 10, 64); err == nil && n > 0 {
			return strconv.FormatInt(n, 10)
		}
	}
	return ""
}

// quotaTaskStillReviewing reports whether the task is in reviewing and not
// ended by hk's terminal category (state reviewing with category canceled is
// already ended, as fleet.TaskStatus.Ended defines).
func quotaTaskStillReviewing(details quotaTaskDetails) bool {
	if details.state != "reviewing" {
		return false
	}
	return !fleet.TaskStatus{State: details.state, Category: details.category}.Ended()
}

// quotaTaskResolvedPR names the task's PR: the task ref when it is present
// (a string or numeric ref), otherwise the open PR hk links through its change
// records that belongs to the job. A change lookup failure returns retry=true
// so the observation keeps the wake until hk answers.
func (q *quotaStopManager) quotaTaskResolvedPR(ctx context.Context, jobID, taskID string, details quotaTaskDetails) (pr string, retry bool) {
	if details.pr != "" {
		return details.pr, false
	}
	if details.taskID != "" {
		taskID = details.taskID
	}
	if taskID == "" || q.hk.changes == nil {
		return "", false
	}
	changes, err := q.hk.changes(ctx, taskID)
	if err != nil {
		return "", true
	}
	joinedPR, cwd := q.jobPRFacts(jobID)
	change, ok, retry := fleet.SelectJobPRChangeRetry(ctx, joinedPR, cwd, changes)
	if retry {
		return "", true
	}
	if !ok {
		return "", false
	}
	number := strconv.Itoa(change.Number)
	if repo := strings.TrimSpace(change.Repo); repo != "" {
		return "https://github.com/" + repo + "/pull/" + number, false
	}
	return number, false
}

// task finds the hk task bound to the job, or to the job a replacement implementer
// inherited its task from.
func (q *quotaStopManager) task(ctx context.Context, job HubActiveJob, inherited, taskID string) (int, time.Duration, bool) {
	details, ok := q.taskDetails(ctx, job, inherited, taskID)
	return details.priority, details.expected, ok
}

type quotaTaskLookup int

const (
	// quotaTaskFound means hk answered with the bound task record.
	quotaTaskFound quotaTaskLookup = iota
	// quotaTaskIneligible means hk definitively says the task is absent, unbound
	// or malformed, so retrying this wake cannot change the answer.
	quotaTaskIneligible
	// quotaTaskTransient means the lookup itself failed or timed out; the wake
	// stays unconsumed and is retried.
	quotaTaskTransient
)

func (q *quotaStopManager) taskDetails(ctx context.Context, job HubActiveJob, inherited, taskID string) (quotaTaskDetails, bool) {
	details, status := q.taskDetailsStatus(ctx, job, inherited, taskID)
	return details, status == quotaTaskFound
}

func (q *quotaStopManager) taskDetailsStatus(ctx context.Context, job HubActiveJob, inherited, taskID string) (quotaTaskDetails, quotaTaskLookup) {
	if taskID != "" {
		b, err := q.hk.task(ctx, taskID)
		if err != nil {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", taskID, "error", err)
			if fleet.TaskReadPermanent(err) {
				return quotaTaskDetails{}, quotaTaskIneligible
			}
			return quotaTaskDetails{}, quotaTaskTransient
		}
		var t struct {
			Priority any     `json:"priority"`
			Expected *string `json:"expected"`
			State    string  `json:"state"`
			Category string  `json:"category"`
			Refs     struct {
				Job string `json:"job_id"`
				PR  any    `json:"pr"`
			} `json:"refs"`
		}
		if json.Unmarshal(b, &t) != nil {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", taskID, "error", "unreadable_or_unbound_task")
			return quotaTaskDetails{}, quotaTaskTransient
		}
		if t.Refs.Job != job.JobID && (inherited == "" || t.Refs.Job != inherited) {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", taskID, "error", "unreadable_or_unbound_task")
			return quotaTaskDetails{}, quotaTaskIneligible
		}
		priority, valid := quotaTaskPriority(t.Priority)
		if !valid {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", taskID, "error", "invalid_priority")
			return quotaTaskDetails{}, quotaTaskIneligible
		}
		var duration time.Duration
		if t.Expected != nil {
			duration, _ = quotaDuration(*t.Expected)
		}
		return quotaTaskDetails{taskID: taskID, priority: priority, expected: duration, state: t.State, category: t.Category, pr: quotaTaskPR(t.Refs.PR)}, quotaTaskFound
	}
	n := 0
	var details quotaTaskDetails
	var afterID int64
	for {
		var v struct {
			Tasks []struct {
				ID       json.Number `json:"id"`
				Priority any         `json:"priority"`
				Expected *string     `json:"expected"`
				State    string      `json:"state"`
				Category string      `json:"category"`
				Refs     struct {
					Job string `json:"job_id"`
					PR  any    `json:"pr"`
				} `json:"refs"`
			} `json:"tasks"`
		}
		b, err := q.hk.tasks(ctx, afterID)
		if err != nil {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "after_id", afterID, "error", err)
			return quotaTaskDetails{}, quotaTaskTransient
		}
		if json.Unmarshal(b, &v) != nil {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "after_id", afterID, "error", "unreadable_task_page")
			return quotaTaskDetails{}, quotaTaskTransient
		}
		for _, t := range v.Tasks {
			if t.Refs.Job == job.JobID || inherited != "" && t.Refs.Job == inherited {
				n++
				parsedPriority, valid := quotaTaskPriority(t.Priority)
				if !valid {
					q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "task", quotaTaskID(t.ID), "error", "invalid_priority")
					return quotaTaskDetails{}, quotaTaskIneligible
				}
				details.priority = parsedPriority
				details.expected = 0
				if t.Expected != nil {
					details.expected, _ = quotaDuration(*t.Expected)
				}
				details.taskID = quotaTaskID(t.ID)
				details.state = t.State
				details.category = t.Category
				details.pr = quotaTaskPR(t.Refs.PR)
			}
		}
		if len(v.Tasks) < quotaStopTaskLimit {
			break
		}
		lastID, err := strconv.ParseInt(string(v.Tasks[len(v.Tasks)-1].ID), 10, 64)
		if err != nil || lastID <= afterID {
			q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "after_id", afterID, "error", "invalid_task_page_cursor")
			return quotaTaskDetails{}, quotaTaskIneligible
		}
		afterID = lastID
	}
	if n != 1 {
		reason := "no_matching_task"
		if n > 1 {
			reason = "ambiguous_matching_tasks"
		}
		q.logger.Warn("quota-stop task lookup failed", "job", job.JobID, "error", reason)
		return details, quotaTaskIneligible
	}
	return details, quotaTaskFound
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
	// quotaBlockedRetry is how long a blocked wake whose observation failed is
	// left out of drainBlocked's due_at head, so one failing pane cannot starve
	// every later blocked pane on the node.
	quotaBlockedRetry = time.Minute
)

type quotaObservation int

const (
	// quotaObservationDone means the wake was read and consumed, whether or not
	// it showed a quota stop.
	quotaObservationDone quotaObservation = iota
	// quotaObservationNoJob means the pane had no single local job to read for
	// (or a completed job is still exempt), so nothing was reserved or read.
	quotaObservationNoJob
	// quotaObservationRetry means a transient failure left the observation
	// unconsumed: no decision row holds it and the wake must be offered again.
	quotaObservationRetry
	// quotaObservationStale means the pane, its job binding or the job attempt
	// no longer matches the observation; the wake must not be read or acted on.
	quotaObservationStale
)

const (
	quotaObservationClaim     = 2 * time.Minute
	quotaObservationRetryBase = time.Minute
	quotaObservationRetryMax  = 5 * time.Minute
	quotaNoJobRetry           = 5 * time.Minute
)

// claimObservation takes the next due quota observation and marks it in
// flight. A failed or interrupted claim becomes due again at its backoff.
func (q *quotaStopManager) claimObservation(ctx context.Context, now time.Time) (idleWakeCandidate, int, bool, error) {
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	var c idleWakeCandidate
	var sequence, episode, changedAt, dueAt int64
	var attempts int
	err := q.store.db.QueryRowContext(ctx, `SELECT event_id,pane_id,workspace_id,label,agent_status,state_change_seq,episode_seq,changed_at,due_at,attempts FROM quota_observations WHERE completed=0 AND due_at<=? AND claimed_until<=? ORDER BY due_at,event_id LIMIT 1`, now.UnixMilli(), now.UnixMilli()).Scan(&c.EventID, &c.PaneID, &c.WorkspaceID, &c.Label, &c.Status, &sequence, &episode, &changedAt, &dueAt, &attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return idleWakeCandidate{}, 0, false, nil
	}
	if err != nil {
		return idleWakeCandidate{}, 0, false, err
	}
	c.StateChangeSeq = uint64(sequence)
	if episode == 0 {
		episode = sequence
	}
	c.EpisodeSeq = uint64(episode)
	c.ChangedAt = time.UnixMilli(changedAt).UTC()
	c.DueAt = time.UnixMilli(dueAt).UTC()
	result, err := q.store.db.ExecContext(ctx, `UPDATE quota_observations SET claimed_until=?,attempts=attempts+1 WHERE event_id=? AND completed=0 AND claimed_until<=?`, now.Add(quotaObservationClaim).UnixMilli(), c.EventID, now.UnixMilli())
	if err != nil {
		return idleWakeCandidate{}, 0, false, err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return idleWakeCandidate{}, 0, false, nil
	}
	return c, attempts + 1, true, nil
}

func (q *quotaStopManager) rescheduleObservation(ctx context.Context, eventID string, now time.Time, delay time.Duration) {
	if delay < quotaObservationRetryBase {
		delay = quotaObservationRetryBase
	}
	if delay > quotaObservationRetryMax {
		delay = quotaObservationRetryMax
	}
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_observations SET claimed_until=0,due_at=?,outcome='' WHERE event_id=? AND completed=0`, now.Add(delay).UnixMilli(), eventID)
}

func (q *quotaStopManager) finishObservation(ctx context.Context, eventID, outcome string) {
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_observations SET completed=1,outcome=?,claimed_until=0 WHERE event_id=? AND completed=0`, outcome, eventID)
}

func (q *quotaStopManager) observationWasSuppressed(ctx context.Context, eventID string) bool {
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	var decision string
	err := q.store.db.QueryRowContext(ctx, `SELECT decision FROM idle_wake_candidates WHERE event_id=?`, eventID).Scan(&decision)
	return err == nil && decision == idleWakeDecisionSuppressed
}

// drainObservations claims at most one due observation per tick. A backlog of
// retries therefore cannot add one lookup timeout per candidate to the same
// tick, and each failed observation backoff is per candidate.
func (q *quotaStopManager) drainObservations(ctx context.Context, now time.Time) {
	c, attempts, ok, err := q.claimObservation(ctx, now)
	if err != nil || !ok {
		return
	}
	switch q.observe(ctx, c, now) {
	case quotaObservationRetry:
		q.rescheduleObservation(ctx, c.EventID, now, time.Duration(attempts)*quotaObservationRetryBase)
	case quotaObservationNoJob:
		if q.observationWasSuppressed(ctx, c.EventID) {
			q.rescheduleObservation(ctx, c.EventID, now, quotaNoJobRetry)
		} else {
			q.finishObservation(ctx, c.EventID, "no_job")
		}
	case quotaObservationStale:
		q.finishObservation(ctx, c.EventID, "stale")
	default:
		q.finishObservation(ctx, c.EventID, "done")
	}
}

func (q *quotaStopManager) observeBounded(ctx context.Context, c idleWakeCandidate, now time.Time) (noJob bool) {
	return q.observe(ctx, c, now) == quotaObservationNoJob
}

// discardReservation removes an undecided decision row left by a transient
// observation failure, so the wake can reserve and read again.
func (q *quotaStopManager) discardReservation(ctx context.Context, eventID string) {
	dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	q.store.mu.Lock()
	_, _ = q.store.db.ExecContext(dbCtx, `DELETE FROM quota_stop_decisions WHERE event_id=? AND decision=''`, eventID)
	q.store.mu.Unlock()
}

// observationPaneCurrent reports whether an observation with a real episode
// still describes the pane's live eligible episode. Candidates created directly
// by older callers (EpisodeSeq zero) skip the fence.
func (q *quotaStopManager) observationPaneCurrent(ctx context.Context, c idleWakeCandidate) bool {
	if c.EpisodeSeq == 0 {
		return true
	}
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	var status string
	var sequence, episode int64
	if err := q.store.db.QueryRowContext(ctx, `SELECT agent_status,state_change_seq,COALESCE(NULLIF(episode_seq,0),state_change_seq) FROM idle_wake_panes WHERE pane_id=?`, c.PaneID).Scan(&status, &sequence, &episode); err != nil {
		return false
	}
	if c.Status == "blocked" {
		return status == "blocked" && uint64(sequence) == c.StateChangeSeq
	}
	return (status == "idle" || status == "done") && uint64(episode) == c.EpisodeSeq
}

func (q *quotaStopManager) observationJobCurrent(ctx context.Context, c idleWakeCandidate, job HubActiveJob) bool {
	if c.EpisodeSeq == 0 {
		return true
	}
	return q.observationPaneCurrent(ctx, c) && q.jobOwnsPane(job.JobID, c.PaneID)
}

func (q *quotaStopManager) observationAttemptCurrent(ctx context.Context, eventID, jobID string) bool {
	if eventID == "" || jobID == "" {
		return true
	}
	q.store.mu.Lock()
	var reserved string
	err := q.store.db.QueryRowContext(ctx, `SELECT attempt FROM quota_stop_decisions WHERE event_id=?`, eventID).Scan(&reserved)
	q.store.mu.Unlock()
	if err != nil {
		return false
	}
	current, err := fleet.CurrentAttempt(filepath.Join(q.root, "jobs"), jobID)
	return err == nil && current == reserved
}

// observe reads candidate c's screen once and decides a quota stop on it.
func (q *quotaStopManager) observe(ctx context.Context, c idleWakeCandidate, now time.Time) quotaObservation {
	clock := q.clock
	if clock == nil {
		clock = time.Now
	}
	started := clock()
	if !q.observationPaneCurrent(ctx, c) {
		return quotaObservationStale
	}
	scanCtx, scanCancel := context.WithTimeout(ctx, quotaStopScanBudget)
	defer scanCancel()
	active, activeCount, activeRevived, activeErr := q.activeJobForPane(scanCtx, c.PaneID)
	if activeErr != nil {
		return quotaObservationRetry
	}
	job, ok := active, activeCount == 1 && active.JobID != "" && !quotaExcluded(active.AgentLabel)
	if ok && !q.jobOwnsPane(active.JobID, c.PaneID) {
		ok = false
	}
	completedJob := false
	if !ok && activeCount <= 1 {
		finished, found, err := q.completedJobForPaneChecked(scanCtx, c.PaneID)
		if err != nil {
			return quotaObservationRetry
		}
		if found {
			job, ok, completedJob = finished, true, true
		}
	}
	if !ok || quotaExcluded(c.Label) {
		return quotaObservationNoJob
	}
	var inherited, taskID, profile string
	job.Role, inherited, taskID, profile = q.jobFacts(job.JobID, job.Role)
	var postReadyTask quotaTaskDetails
	if completedJob || (ok && activeRevived) {
		// A completed job (including one revived for a findings turn) is exempt
		// unless hk says its task is still reviewing and not ended, which means
		// an open PR with findings that can still reach this pane (hk 9397). Any
		// other terminal task state keeps the old exemption or live-job path.
		lookupCtx, lookupCancel := context.WithTimeout(ctx, quotaStopLookupBudget)
		details, taskStatus := q.taskDetailsStatus(lookupCtx, job, inherited, taskID)
		if taskStatus == quotaTaskTransient {
			lookupCancel()
			return quotaObservationRetry
		}
		if taskStatus == quotaTaskFound {
			if taskID == "" && details.taskID != "" {
				taskID = details.taskID
			}
			if quotaTaskStillReviewing(details) {
				completedJob = true
				if details.taskID == "" {
					details.taskID = taskID
				}
				if details.pr == "" {
					prCtx, prCancel := context.WithTimeout(ctx, quotaStopLookupBudget)
					pr, retry := q.quotaTaskResolvedPR(prCtx, job.JobID, taskID, details)
					prCancel()
					if retry {
						lookupCancel()
						return quotaObservationRetry
					}
					details.pr = pr
				}
				postReadyTask = details
			} else if completedJob {
				lookupCancel()
				return quotaObservationNoJob
			}
		} else if completedJob {
			lookupCancel()
			return quotaObservationNoJob
		}
		lookupCancel()
	}
	if c.EpisodeSeq != 0 && !q.observationJobCurrent(ctx, c, job) {
		return quotaObservationStale
	}
	// Reserve the wake before touching the screen. The reservation has its own
	// DB budget after the task/PR lookups: the scan context may already have
	// expired while a slow hk answer arrived (hk 9397 review).
	reserveCtx, reserveCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	fresh, _, err := q.reserveDecision(reserveCtx, c, job, now)
	reserveCancel()
	if err != nil {
		q.discardReservation(ctx, c.EventID)
		return quotaObservationRetry
	}
	if !fresh {
		return quotaObservationDone
	}
	if c.EpisodeSeq != 0 && (!q.observationJobCurrent(ctx, c, job) || !q.observationAttemptCurrent(ctx, c.EventID, job.JobID)) {
		q.discardReservation(ctx, c.EventID)
		return quotaObservationStale
	}
	scanned := clock()
	// The screen read and herdr's agent explain share one budget, so the herdr
	// lookup cannot add a second timeout to each serial scan.
	readCtx, cancel := context.WithTimeout(ctx, quotaStopReadBudget)
	defer cancel()
	screen, err := q.read(readCtx, c.PaneID)
	readErr := readCtx.Err()
	read := clock()
	if c.EpisodeSeq != 0 && (!q.observationJobCurrent(ctx, c, job) || !q.observationAttemptCurrent(ctx, c.EventID, job.JobID)) {
		q.discardReservation(ctx, c.EventID)
		return quotaObservationStale
	}
	timing := []any{"scan_ms", scanned.Sub(started).Milliseconds(), "read_ms", read.Sub(scanned).Milliseconds()}
	if err != nil {
		// The reason says which bound ended the read: its own deadline, the
		// caller's cancellation, or the read command itself.
		reason := "screen_read_failed"
		switch {
		case ctx.Err() != nil:
			reason = "observation_canceled"
		case readErr == context.DeadlineExceeded:
			reason = "screen_read_timeout"
		}
		q.logger.Info("quota-stop observation", append([]any{"pane", c.PaneID, "outcome", reason}, timing...)...)
		if completedJob {
			// A post-READY author has no quota evidence from a failed read: keep
			// the wake current for a retry instead of recording a hand-over.
			q.discardReservation(ctx, c.EventID)
			return quotaObservationRetry
		}
		// A running job keeps the conservative hand-over fallback using a fresh
		// DB context.
		dbCtx, done := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer done()
		q.recordDecisionFor(dbCtx, c, job.Role, now, "unknown", "unknown", "handover", reason, "", 0, "", "")
		return quotaObservationDone
	}
	rule, agent := herdrQuotaSignal(readCtx, c.PaneID)
	evidence := devinPaneEvidence(readCtx, c.PaneID, agent)
	stop, basis, ok := quotastop.Detect(screen, agent, rule, evidence, now, time.Local)
	// Devin's request-rate-limit text names the account limit but not the rung
	// that drew it: the running profile names the pool (hk 4644).
	stop = fleet.QuotaStopPool(stop, profile)
	if c.EpisodeSeq != 0 && (!q.observationJobCurrent(ctx, c, job) || !q.observationAttemptCurrent(ctx, c.EventID, job.JobID)) {
		q.discardReservation(ctx, c.EventID)
		return quotaObservationStale
	}
	outcome := "not_quota"
	if ok {
		outcome = "quota"
	}
	// Every read screen is counted, quota or not, so shadow mode shows that it
	// classified real screens. Screen text is never logged.
	q.logger.Info("quota-stop observation", append([]any{"pane", c.PaneID, "outcome", outcome, "basis", basis}, timing...)...)
	if !ok {
		return quotaObservationDone
	}
	// Pool-scoped API credit rejections are left to the job watcher and hub
	// trigger. Command Code credit is account-scoped, so its quota-stop
	// handoff lets the hub mark the account from its placement record.
	if !stop.CreditExhaustedAt.IsZero() && stop.Pool != "commandcode" {
		return quotaObservationDone
	}
	if completedJob {
		// The owner lane decides for a post-READY author: report the policy row
		// that applies as one blocked lane event, never a wait or a hand-over.
		if err := q.noticePostReadyQuotaStop(ctx, c, job, taskID, stop, postReadyTask, basis, now); err != nil {
			q.discardReservation(ctx, c.EventID)
			return quotaObservationRetry
		}
		return quotaObservationDone
	}
	// recordDecisionFor logs a failed write itself; there is nothing more to do here.
	_ = q.actOnQuotaStop(ctx, c, job, inherited, taskID, stop, basis, now)
	return quotaObservationDone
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
		q.hold(stop.Pool, stop.Reset)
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
	q.store.mu.Lock()
	defer q.store.mu.Unlock()
	// A reservation made earlier (observe reserves before it reads the screen,
	// actOnQuotaStop reserves again) keeps its attempt: the ledger is not read
	// again, so a transient read failure cannot strand an undecided row.
	var decision string
	switch err := q.store.db.QueryRowContext(ctx, `SELECT decision FROM quota_stop_decisions WHERE event_id=?`, c.EventID).Scan(&decision); {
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
	// A stall examination's candidate keeps its local sequence in the stall wake
	// row, not in the candidate (job_inactivity.go).
	local := int64(c.StateChangeSeq)
	if local == 0 {
		_ = q.store.db.QueryRowContext(ctx, `SELECT state_change_seq FROM quota_stall_wakes WHERE event_id=?`, c.EventID).Scan(&local)
	}
	// herdr's own sequence for the state this wake observed goes in with the
	// reservation, in the one statement: a row reserved without it would announce
	// with no pane state to fence the hub's close with (hk 5690). Zero when the
	// pane has moved on locally or herdr reported none.
	result, err := q.store.db.ExecContext(ctx, `INSERT OR IGNORE INTO quota_stop_decisions(event_id,job,pane,label,created,role,owner,attempt,herdr_seq) VALUES(?,?,?,?,?,?,?,?,COALESCE((SELECT upstream_state_change_seq FROM idle_wake_panes WHERE pane_id=? AND state_change_seq=?),0))`, c.EventID, job.JobID, c.PaneID, job.AgentLabel, now.UnixMilli(), job.Role, job.OwnerLane, attempt, c.PaneID, local)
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

// quotaStopPolicyDecision picks the policy/quota-stop row for a stop on a job
// of role. It is shared by the running-pane action and the post-READY notice
// (hk 9397), so both read the same row from the same inputs.
func quotaStopPolicyDecision(policy quotaPolicy, policyOK bool, priority int, expected time.Duration, started time.Time, waits int, role, paneStatus string, taskOK bool, waitErr error, stop quotaStop, now time.Time) (string, string) {
	decision, reason := quotaDecision(policy, policyOK, priority, expected, waits, stop, now)
	if quotaActsFor(role) {
		decision, reason = quotaDecisionJob(policy, policyOK, priority, expected, started, waits, stop, now)
	}
	if role == "reviewer" {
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
	if paneStatus == "blocked" && decision == "wait" {
		decision, reason = "handover", "blocked_dialog"
	}
	return decision, reason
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
	started, _ := time.Parse(time.RFC3339, job.StartedAt)
	decision, reason := quotaStopPolicyDecision(policy, policyOK, priority, expected, started, waits, job.Role, c.Status, taskOK, waitErr, stop, now)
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

// noticePostReadyQuotaStop decides the policy row for a stop on a completed
// author job whose task is still reviewing and records it for tick to report
// as one blocked lane event (hk 9397). It never waits, resumes or hands over.
func (q *quotaStopManager) noticePostReadyQuotaStop(ctx context.Context, c idleWakeCandidate, job HubActiveJob, taskID string, stop quotaStop, task quotaTaskDetails, basis string, now time.Time) error {
	lookupCtx, lookupCancel := context.WithTimeout(ctx, quotaStopLookupBudget)
	defer lookupCancel()
	policy, policyOK := q.loadPolicy(lookupCtx, now)
	dbCtx, dbCancel := context.WithTimeout(context.WithoutCancel(lookupCtx), time.Second)
	defer dbCancel()
	q.store.mu.Lock()
	var waits int
	waitErr := q.store.db.QueryRowContext(dbCtx, `SELECT count(*) FROM quota_stop_decisions WHERE job=? AND attempted=1`, job.JobID).Scan(&waits)
	q.store.mu.Unlock()
	started, _ := time.Parse(time.RFC3339, job.StartedAt)
	decision, reason := quotaStopPolicyDecision(policy, policyOK, task.priority, task.expected, started, waits, job.Role, c.Status, true, waitErr, stop, now)
	reset := "unknown"
	due := int64(0)
	if !stop.Reset.IsZero() {
		reset = stop.Reset.UTC().Format(time.RFC3339)
		sum := sha256.Sum256([]byte(c.EventID))
		due = stop.Reset.Add(time.Duration(1+int(sum[0])%5) * time.Second).UnixMilli()
	}
	q.logger.Info("quota-stop post-ready notice", "pane", c.PaneID, "basis", basis, "pool", stop.Pool, "decision", decision, "reason", reason)
	creditAt := ""
	if !stop.CreditExhaustedAt.IsZero() {
		creditAt = stop.CreditExhaustedAt.UTC().Format(time.RFC3339Nano)
	}
	_, err := q.recordPostReadyDecisionFor(dbCtx, c, job.Role, now, stop.Pool, reset, decision, reason, policy.ResumeText, due, creditAt, stop.Window, taskID, task.pr)
	return err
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
	return q.recordDecisionRow(ctx, c, role, now, pool, reset, decision, reason, resume, due, creditAt, window, false, "", "")
}

func (q *quotaStopManager) recordPostReadyDecisionFor(ctx context.Context, c idleWakeCandidate, role string, now time.Time, pool, reset, decision, reason, resume string, due int64, creditAt, window, taskID, pr string) (recorded bool, err error) {
	return q.recordDecisionRow(ctx, c, role, now, pool, reset, decision, reason, resume, due, creditAt, window, true, taskID, pr)
}

func (q *quotaStopManager) recordDecisionRow(ctx context.Context, c idleWakeCandidate, role string, now time.Time, pool, reset, decision, reason, resume string, due int64, creditAt, window string, postReady bool, taskID, pr string) (recorded bool, err error) {
	shadow := !q.act && !quotaActsOn(role, pool)
	actionRecorded := boolInt(shadow)
	if postReady {
		// The post-READY notice is always delivered by tick, even in shadow
		// mode: the owner lane, not the manager, decides the success or hand-over.
		actionRecorded = 0
	}
	query := `UPDATE quota_stop_decisions SET pool=?,reset=?,decision=?,reason=?,resume_text=?,due=?,action_recorded=?,credit_exhausted_at=?,quota_window=?,post_ready=?,task_id=?,pr=? WHERE event_id=? AND decision='' AND NOT EXISTS (SELECT 1 FROM quota_stop_decisions d WHERE d.pane=? AND d.reset=? AND d.quota_window=? AND d.attempt=(SELECT attempt FROM quota_stop_decisions WHERE event_id=?) AND d.decision<>'' AND d.event_id<>? AND (? <> 'unknown' OR d.created / 3600000 = ?))`
	args := []any{pool, reset, decision, reason, resume, due, actionRecorded, creditAt, window, boolInt(postReady), taskID, pr, c.EventID, c.PaneID, reset, window, c.EventID, c.EventID, reset, now.UnixMilli() / 3600000}
	if postReady {
		// A post-READY notice deduplicates against other post-READY notices for
		// the same job attempt and quota stop, even when a different wake id
		// observed the same stop (done then blocked).
		query = `UPDATE quota_stop_decisions SET pool=?,reset=?,decision=?,reason=?,resume_text=?,due=?,action_recorded=?,credit_exhausted_at=?,quota_window=?,post_ready=?,task_id=?,pr=? WHERE event_id=? AND decision='' AND NOT EXISTS (SELECT 1 FROM quota_stop_decisions d WHERE d.post_ready=1 AND d.job=(SELECT job FROM quota_stop_decisions WHERE event_id=?) AND d.pane=? AND d.reset=? AND d.quota_window=? AND d.attempt=(SELECT attempt FROM quota_stop_decisions WHERE event_id=?) AND d.decision<>'' AND d.event_id<>? AND (? <> 'unknown' OR d.created / 3600000 = ?))`
		args = []any{pool, reset, decision, reason, resume, due, actionRecorded, creditAt, window, boolInt(postReady), taskID, pr, c.EventID, c.EventID, c.PaneID, reset, window, c.EventID, c.EventID, reset, now.UnixMilli() / 3600000}
	}
	q.store.mu.Lock()
	result, err := q.store.db.ExecContext(ctx, query, args...)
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

type quotaStopDecisionRow struct {
	id, job, pane, label, pool, reset, decision, reason, text, role, owner, attempt string
	due, created, actionRetry                                                       int64
	waitUntil, waitRequested, waitAdopted                                           int64
	attempted, hk, action                                                           int
	creditAt, window, taskID, pr                                                    string
	autoContinue, postReady                                                         int
}

func quotaPostReadyPolicyRow(decision string) string {
	if decision == "wait" {
		return "wait"
	}
	return "hand over"
}

func quotaPostReadyEventText(r quotaStopDecisionRow) string {
	task, pr := r.taskID, r.pr
	if task == "" {
		task = "unknown"
	}
	if pr == "" {
		pr = "unknown"
	}
	return fmt.Sprintf("[quota-stop] blocked: job=%s pane=%s task=%s pr=%s reset=%s policy=%s", r.job, r.pane, task, pr, r.reset, quotaPostReadyPolicyRow(r.decision))
}

// emitPostReadyNotice records one blocked lane event for the completed job's
// owner lane, with a stable event id derived from the wake (pane id and
// state-change sequence). A repeated observation finds the same id and row.
func (q *quotaStopManager) emitPostReadyNotice(ctx context.Context, r quotaStopDecisionRow, now time.Time) {
	if r.owner == "" {
		q.logger.Warn("quota-stop post-ready notice has no owner lane", "job", r.job, "pane", r.pane)
		q.update(ctx, r.id, "action_recorded", 1)
		return
	}
	eventID := "quota-stop-blocked:" + r.id
	text := quotaPostReadyEventText(r)
	record := emitRecord{Type: "lane.event", Epoch: 1, CreatedAt: time.UnixMilli(r.created).UTC().Format(time.RFC3339Nano), OwnerLane: r.owner, EventID: eventID, Text: text, NotifyType: "blocked", PaneID: r.pane, Label: r.label}
	if _, err := ensureLaneEmitRecord(q.root, record); err != nil {
		q.logger.Warn("quota-stop post-ready notice was not written", "job", r.job, "pane", r.pane, "error", err)
		q.backoffAction(ctx, r.id, now)
		return
	}
	if q.enqueue != nil {
		q.enqueue(hubScannedRelayEvent{Kind: "lane.event", NotifyType: "blocked", HubActiveJob: HubActiveJob{JobID: laneEventTransportID(r.owner, eventID), Epoch: 1, OwnerLane: r.owner, Label: r.label}, PaneID: r.pane, EventID: eventID, Text: text})
	}
	q.update(ctx, r.id, "action_recorded", 1)
}

func (q *quotaStopManager) tick(ctx context.Context, now time.Time, advanceSettle bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if advanceSettle {
		q.drainBlocked(ctx, now)
	}
	q.drainObservations(ctx, now)
	// A pending wait keeps its pane token before the outbox can clear it.
	q.refreshQuotaWaits(ctx, now)
	// A clear herdr refused earlier is tried again until the token lapses.
	q.retryQuotaClears(ctx, now)
	// The outbox is drained separately from the one-per-wake screen read.
	q.store.mu.Lock()
	rows, err := q.store.db.QueryContext(ctx, `SELECT event_id,job,pane,label,pool,reset,decision,reason,resume_text,due,attempted,hk_recorded,action_recorded,created,action_retry,role,owner,attempt,wait_until,wait_requested,wait_adopted,credit_exhausted_at,auto_continue,quota_window,post_ready,task_id,pr FROM quota_stop_decisions WHERE decision<>'' AND ((hk_recorded=0 AND hk_retry<=?) OR (action_recorded=0 AND action_retry<=? AND (post_ready=1 OR decision='handover' OR due<=? OR (decision='wait' AND role='reviewer' AND wait_adopted=0)))) ORDER BY action_recorded, event_id LIMIT 1`, now.UnixMilli(), now.UnixMilli(), now.UnixMilli())
	if err != nil {
		q.store.mu.Unlock()
		return
	}
	var pending []quotaStopDecisionRow
	for rows.Next() {
		var r quotaStopDecisionRow
		if rows.Scan(&r.id, &r.job, &r.pane, &r.label, &r.pool, &r.reset, &r.decision, &r.reason, &r.text, &r.due, &r.attempted, &r.hk, &r.action, &r.created, &r.actionRetry, &r.role, &r.owner, &r.attempt, &r.waitUntil, &r.waitRequested, &r.waitAdopted, &r.creditAt, &r.autoContinue, &r.window, &r.postReady, &r.taskID, &r.pr) == nil {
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
		if r.postReady != 0 {
			q.emitPostReadyNotice(ctx, r, now)
			continue
		}
		// An implementer is acted on whatever --quota-stop-act says (hk
		// 3334); every other role is only recorded unless the flag is set.
		if !q.act && !quotaActsOn(r.role, r.pool) {
			q.update(ctx, r.id, "action_recorded", 1)
			continue
		}
		if r.decision == "handover" && quotaActsOn(r.role, r.pool) {
			q.handOver(ctx, r.id, r.job, r.pane, r.pool, r.reset, r.attempt, r.creditAt, r.window, now)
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
		job, ok := q.jobForPane(ctx, r.pane)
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
		result, e := q.store.db.ExecContext(ctx, `UPDATE quota_stop_decisions SET attempted=1 WHERE event_id=? AND attempted=0 AND NOT EXISTS (SELECT 1 FROM quota_stop_decisions d WHERE d.job=? AND d.attempted=1) AND (EXISTS (SELECT 1 FROM idle_wake_candidates c JOIN idle_wake_panes p ON p.pane_id=c.pane_id AND p.state_change_seq=c.state_change_seq WHERE c.event_id=? AND p.agent_status IN ('idle','done')) OR EXISTS (SELECT 1 FROM quota_stall_wakes c JOIN idle_wake_panes p ON p.pane_id=c.pane_id AND p.state_change_seq=c.state_change_seq WHERE c.event_id=? AND p.agent_status IN ('idle','done')))`, r.id, r.job, r.id, r.id)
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
				q.infoToOwner(r.owner, "quota-stop-resumed:"+r.id, fmt.Sprintf("resumed %s (%s quota reset) in pane %s", r.job, r.pool, r.pane), ownerNoticeFor(r.job, "quota_stop_resumed", false), now)
			}
		} else {
			q.failResume(ctx, r.id, r.pane, "submission_unproven", now)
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

// handOver announces job.lost reason quota_stop for an implementer the
// policy hands over. The hub places the replacement on another pool, closes the
// pane with a screen capture and writes the hk record lost with
// handed_over_to=<new job>; it sends the owner the info lane event. When it
// cannot, the job's watcher ends the job after its grace, without a
// replacement. A write that fails is retried after a backoff.
func (q *quotaStopManager) handOver(ctx context.Context, id, job, pane, pool, reset, attempt, creditAt, window string, now time.Time) {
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

func (q *quotaStopManager) drainBlocked(ctx context.Context, now time.Time) {
	q.store.mu.Lock()
	rows, err := q.store.db.QueryContext(ctx, `SELECT b.event_id,b.pane_id,b.workspace_id,b.label,b.state_change_seq,b.changed_at FROM quota_blocked_wakes b JOIN idle_wake_panes p ON p.pane_id=b.pane_id AND p.state_change_seq=b.state_change_seq AND p.agent_status='blocked' WHERE b.processed=0 AND b.due_at<=? ORDER BY b.due_at LIMIT 1`, now.UnixMilli())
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
		return
	}
	c.Status = "blocked"
	c.StateChangeSeq = uint64(seq)
	c.ChangedAt = time.UnixMilli(changed)
	if q.observe(ctx, c, now) == quotaObservationRetry {
		q.store.mu.Lock()
		_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_blocked_wakes SET due_at=? WHERE event_id=? AND processed=0`, now.Add(quotaBlockedRetry).UnixMilli(), c.EventID)
		q.store.mu.Unlock()
		return
	}
	q.store.mu.Lock()
	_, _ = q.store.db.ExecContext(ctx, `UPDATE quota_blocked_wakes SET processed=1 WHERE event_id=? AND processed=0`, c.EventID)
	q.store.mu.Unlock()
}
