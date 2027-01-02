package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/panewire/internal/configkeys"
	"github.com/mgh3326/panewire/internal/fleet"
)

type hubSpawnConfig struct {
	CWDMap       map[string]string `json:"cwd_map"`
	Workspace    string            `json:"workspace"`
	HERDRSession string            `json:"herdr_session"`
	// WorkRoot is the node's git work root for worktree.prepare: clones live
	// at <work_root>/<repo>. Node-local only; callers never supply it.
	WorkRoot       string `json:"work_root,omitempty"`
	BriefDocPrefix string `json:"brief_doc_prefix,omitempty"`
	HandoffkeepEnv string `json:"handoffkeep_env,omitempty"`
	// Checkouts is the checkout.pull allow-list: checkout name to absolute
	// checkout path (node_checkout_pull.go). Absent means the default rstack
	// checkout; an entry that is not a valid name and absolute path refuses the
	// whole file, as cwd_map does.
	Checkouts map[string]string `json:"checkouts,omitempty"`
	Enabled   bool              `json:"enabled"`
	// SpawnConcurrency is this host's N concurrent spawns (hk 4578); 0 takes
	// the per-host default (node_spawn_concurrency.go).
	SpawnConcurrency int `json:"spawn_concurrency,omitempty"`
	// LongRunNotice is the long-run notice setting (docs/pane-sweep.md). It
	// is raw so a wrong value never refuses the file; node_pane_sweep.go
	// reads it on each pass.
	LongRunNotice json.RawMessage `json:"long_run_notice,omitempty"`
	// HandoffkeepEnvDefault is set only by resolveHubSpawnConfig on a node
	// running on defaults, never from JSON: the credential then resolves as
	// hkcred.Load does (handoffkeepEnv), without the HANDOFFKEEP_TOKEN
	// fallback a file named in spawn.json keeps. The path alone never decides.
	HandoffkeepEnvDefault bool `json:"-"`
}

func defaultHubSpawnConfigPath(path string) string {
	if path != "" {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".config", "panewire", "spawn.json")
}

// hubSpawnConfigError is why spawn.json disables hub spawns: the rule the
// file failed and, where there is one, the offending key or value. The hub
// result still says spawn_disabled; the rule travels in the result's tail and
// in the node_spawn fleet event.
type hubSpawnConfigError struct {
	Rule   string
	Detail string
}

func (e *hubSpawnConfigError) Error() string {
	if e.Detail == "" {
		return "spawn.json rule " + e.Rule
	}
	return "spawn.json rule " + e.Rule + ": " + e.Detail
}

func spawnConfigRefusal(rule, detail string) (hubSpawnConfig, error) {
	return hubSpawnConfig{}, &hubSpawnConfigError{Rule: rule, Detail: utf8PrefixWithin(detail, 200)}
}

func loadHubSpawnConfig(path string) (hubSpawnConfig, error) {
	if path == "" {
		return spawnConfigRefusal("config_path_unset", "")
	}
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return spawnConfigRefusal("config_missing", "")
	case err != nil:
		return spawnConfigRefusal("config_unreadable", "")
	case !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0:
		return spawnConfigRefusal("config_not_regular_file", "")
	case info.Size() > 64<<10:
		return spawnConfigRefusal("config_too_large", "limit 65536 bytes")
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		return spawnConfigRefusal("config_unreadable", "")
	}
	decoder := json.NewDecoder(bytes.NewReader(contents))
	var config hubSpawnConfig
	if err := decoder.Decode(&config); err != nil {
		return spawnConfigRefusal("config_json_invalid", err.Error())
	}
	ignored, err := configkeys.JSON(contents, &config)
	if err != nil {
		return spawnConfigRefusal("config_json_invalid", err.Error())
	}
	if slices.Contains(ignored, "runtug_path") {
		// A retired launcher path: ignoring it would spawn with a different
		// binary than the operator configured, so this one key still refuses.
		return spawnConfigRefusal("config_json_invalid", `unknown field "runtug_path"`)
	}
	configkeys.Warn(nil, path, ignored)
	var trailing any
	switch {
	case decoder.Decode(&trailing) != io.EOF:
		return spawnConfigRefusal("config_trailing_data", "")
	case !config.Enabled:
		return spawnConfigRefusal("enabled_false", "")
	case config.Workspace == "":
		return spawnConfigRefusal("workspace_required", "")
	case config.HERDRSession == "":
		return spawnConfigRefusal("herdr_session_required", "")
	case config.SpawnConcurrency < 0 || config.SpawnConcurrency > nodeSpawnSlotsMax:
		return spawnConfigRefusal("spawn_concurrency_range", fmt.Sprintf("spawn_concurrency must be 0..%d", nodeSpawnSlotsMax))
	}
	keys := make([]string, 0, len(config.CWDMap))
	for key := range config.CWDMap {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if !hubSpawnCWDKeyPattern.MatchString(key) {
			return spawnConfigRefusal("cwd_map_key_pattern", fmt.Sprintf("key %q must match %s", key, hubSpawnCWDKeyPattern))
		}
		if !filepath.IsAbs(config.CWDMap[key]) {
			return spawnConfigRefusal("cwd_map_dir_absolute", fmt.Sprintf("cwd_map[%q] must be an absolute path", key))
		}
	}
	checkoutNames := make([]string, 0, len(config.Checkouts))
	for name := range config.Checkouts {
		checkoutNames = append(checkoutNames, name)
	}
	slices.Sort(checkoutNames)
	for _, name := range checkoutNames {
		dir := config.Checkouts[name]
		if !nodeCheckoutNamePattern.MatchString(name) {
			return spawnConfigRefusal("checkouts_invalid", fmt.Sprintf("checkout name %q must match %s", name, nodeCheckoutNamePattern))
		}
		if !filepath.IsAbs(dir) || len(dir) > nodeCommandMaxPathBytes {
			return spawnConfigRefusal("checkouts_invalid", fmt.Sprintf("checkouts[%q] must be an absolute path", name))
		}
	}
	return config, nil
}

func (client *HubClient) spawnStartupError() error {
	_, _, err := client.resolveHubSpawnConfig()
	var configErr *hubSpawnConfigError
	if errors.As(err, &configErr) && configErr.Rule == "config_json_invalid" && strings.Contains(configErr.Detail, `unknown field "runtug_path"`) {
		return errors.New("node startup refused: remove retired runtug_path from spawn.json before starting this in-process node; preserve cwd_map, workspace, herdr_session and work_root")
	}
	if err == nil {
		return client.spawnJournalStartError()
	}
	return nil
}

// spawnJournalStartError proves the spawn journal opens. spawnStartupError
// skips it when spawn.json does not resolve, so a retry must not rely on that
// nil (hk 10682).
func (client *HubClient) spawnJournalStartError() error {
	if _, err := client.acquireSpawnJournal(); err != nil {
		return fmt.Errorf("node startup refused: spawn journal unavailable: %w; configure a private writable node state directory and preserve existing journal records", err)
	}
	client.releaseSpawnJournal()
	return nil
}

// spawnJournalOpenError marks a failure of openNodeSpawnJournal itself. It is
// the only start refusal a later try can cure, so awaitSpawnJournalAtStart
// retries it; the checks before the open still end startup (hk 10682).
type spawnJournalOpenError struct{ err error }

func (e spawnJournalOpenError) Error() string { return e.err.Error() }

func (e spawnJournalOpenError) Unwrap() error { return e.err }

const (
	// spawnJournalStartRetryFirst and spawnJournalStartRetryMax pace the start
	// retries: 5 s, doubling to 60 s (hk 10682).
	spawnJournalStartRetryFirst = 5 * time.Second
	spawnJournalStartRetryMax   = time.Minute
	// spawnJournalStartWarnEvery spaces the WARN for a journal that stays
	// unavailable, so a long outage does not flood the log.
	spawnJournalStartWarnEvery = 10 * time.Minute
)

// awaitSpawnJournalAtStart runs the start checks and retries only a journal
// that failed to open. It reports whether Run may go on. Any other refusal is
// logged once and ends Run, as before; a canceled context ends it without a
// dial (docs/runbooks/node-restart.md, "What a start does").
func (client *HubClient) awaitSpawnJournalAtStart(ctx context.Context) bool {
	started := client.nowUTC()
	delay := spawnJournalStartRetryFirst
	var lastWarn time.Time
	openFailed := false
	for tries := 1; ; tries++ {
		err := client.spawnStartupError()
		if err == nil && openFailed {
			// Once an open has failed, only a successful open passes the gate.
			err = client.spawnJournalStartError()
		}
		if err == nil {
			if tries > 1 {
				slog.Info("spawn journal opened after retry", "tries", tries, "elapsed", client.nowUTC().Sub(started).Round(time.Millisecond))
			}
			return true
		}
		var openErr spawnJournalOpenError
		if !errors.As(err, &openErr) {
			client.warnMessage(err.Error())
			return false
		}
		openFailed = true
		if now := client.nowUTC(); tries == 1 || now.Sub(lastWarn) >= spawnJournalStartWarnEvery {
			client.warnMessage(err.Error() + "; retrying")
			lastWarn = now
		}
		if client.wait(ctx, delay) != nil {
			return false
		}
		delay = nextHubBackoff(delay, spawnJournalStartRetryMax)
	}
}

// Admission and replay semantics are documented in docs/hub-spawn-operations.md.
func (client *HubClient) handleHubSpawn(ctx context.Context, peer *hubClientConnection, message hubOutboundMessage) {
	deadline := time.Now().Add(time.Duration(message.WaitSeconds)*time.Second + client.spawnTimeoutExtra)
	if message.DeadlineMS != 0 && time.UnixMilli(message.DeadlineMS).Before(deadline) {
		deadline = time.UnixMilli(message.DeadlineMS)
	}
	// A stop in progress refuses a spawn before it claims the journal row: the
	// hub replays the request to the restarted node, which then runs it whole.
	endWork, accepted := client.beginWork(true)
	if !accepted {
		client.warnMessage("node is stopping; spawn left for replay after restart")
		return
	}
	defer endWork()
	journal, err := client.acquireSpawnJournal()
	if err != nil {
		client.sendSpawnResult(ctx, peer, hubSpawnResult{RequestID: message.RequestID, RC: 75, Error: "journal_unavailable"}, message.OperatorAuthorized)
		return
	}
	defer client.releaseSpawnJournal()
	known, cached, active, waiter, err := client.beginSpawnAdmission(ctx, journal, message)
	if err != nil {
		client.sendSpawnResult(ctx, peer, hubSpawnResult{RequestID: message.RequestID, RC: 75, Error: "journal_conflict"}, message.OperatorAuthorized)
		return
	}
	if known {
		client.answerKnownSpawn(ctx, peer, journal, message, cached, active)
		return
	}
	defer client.endSpawnAdmission(message.RequestID, waiter)
	admissionCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	// A grant-required frame read after its start_by is journaled as never
	// started before it waits on the gate, so every later copy gets the
	// same answer.
	if message.StartByMS != 0 && !time.Now().Before(time.UnixMilli(message.StartByMS)) {
		client.refuseUngrantedSpawn(ctx, peer, journal, message)
		return
	}
	stop := client.work.stopSignal()
	// One admission covers the slot and the directory: a checkout spawn
	// holds its own job dir, a spawn without one holds the whole node, from
	// before the executing claim through launch, brief delivery and landing
	// proof (hk 4578, node_spawn_concurrency.go). The target, built here, is
	// what prepare checks and pins before its first git write (hk 6402).
	target := client.spawnTargetFor(message)
	key := ""
	if target != nil {
		key = target.Key
	}
	release, admitted := client.awaitSpawnAdmission(ctx, admissionCtx, stop, waiter, key, target, peer, journal, message, deadline)
	if !admitted {
		return
	}
	defer release()
	if !client.work.admitSpawn() {
		return
	}
	// A grant-required attempt claims nothing until the hub has durably
	// granted it; without that grant it is journaled as never started.
	if message.StartByMS != 0 && !client.awaitSpawnGrant(admissionCtx, peer, message) {
		client.refuseUngrantedSpawn(ctx, peer, journal, message)
		return
	}
	claimed, known, cached, active, err := client.claimHubSpawn(ctx, journal, message, deadline, waiter, target)
	if err != nil {
		if ctx.Err() == nil {
			client.sendSpawnResult(ctx, peer, hubSpawnResult{RequestID: message.RequestID, RC: 75, Error: "journal_conflict"}, message.OperatorAuthorized)
		}
		return
	}
	if known {
		release()
		client.answerKnownSpawn(ctx, peer, journal, message, cached, active)
		return
	}
	if !claimed {
		release()
		if ctx.Err() == nil {
			client.sendAdmissionTimeout(ctx, peer, message, deadline)
		}
		return
	}
	defer client.endHubSpawn(message.RequestID)
	// A hub that listed checkout_branch_v1 reads the bounded detail a
	// successor refusal names in its error; an older hub's strict parser
	// would drop the whole answer for it (hk 5118).
	message.checkoutBranchReply = peer.acceptsCheckoutBranch.Load()
	// WithSpawnNodeRequestID binds the job.spawned record to this request, so
	// a restart settle accepts only this attempt's landing (hk 5829).
	spawnCtx := fleet.WithSpawnNodeRequestID(fleet.WithSpawnLanded(admissionCtx, func() { client.sendSpawnStarted(ctx, peer, message.RequestID) }), message.RequestID)
	if client.jobsInboxRoot != "" {
		// The lane reconcile loop runs in this daemon and sends a failed lane's
		// notice (hub_lane_reconcile.go); without a jobs root it never runs.
		spawnCtx = fleet.WithNodeLaneReconcile(spawnCtx)
	}
	result := client.runClaimedHubSpawn(spawnCtx, message, target, journal)
	// Disconnect is not cancellation of this daemon-owned execution. Its result
	// remains available to the next authenticated replay even if this socket died.
	if ctx.Err() != nil && result.RC != 0 {
		// The node is stopping and the drain bound passed: this failure is the
		// abort, not the spawn's outcome (a pane may exist). The row stays
		// executing for the restart settle (hub_spawn_settle.go).
		return
	}
	persistCtx, persistCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer persistCancel()
	if journal.complete(persistCtx, result) != nil {
		return
	}
	release()
	client.sendSpawnResult(ctx, peer, result, message.OperatorAuthorized)
}

// awaitSpawnAdmission admits this copy under key, or answers the copy whose
// wait ended first; false means this copy must return without claiming.
func (client *HubClient) awaitSpawnAdmission(ctx, admissionCtx context.Context, stop <-chan struct{}, waiter *nodeSpawnWaiter, key string, target *spawnTarget, peer *hubClientConnection, journal *nodeSpawnJournal, message hubOutboundMessage, deadline time.Time) (func(), bool) {
	admission := client.nodeAdmission()
	if key == "" {
		admission.waitExclusive(1)
		defer admission.waitExclusive(-1)
	}
	// A fixture-provided prepare owns its own checkout paths.
	if client.spawnPrepare != nil {
		target = nil
	}
	for {
		release, changed, rootChanged, recheck := admission.tryAdmitTarget(key, client.nodeSpawnSlots(), target, client.nodeWorkRoot)
		if rootChanged {
			client.answerUnclaimedSpawn(ctx, peer, journal, message, func() {
				result := hubSpawnResult{
					RequestID: message.RequestID, JobID: target.Identity.Job,
					RC: 81, Stage: "checkout", Error: "checkout_refused:work_root_changed",
					StdoutTail: "Fix: wait for the running checkout to finish and retry, or restore work_root.",
					Retryable:  true,
				}
				client.recordHubSpawnOutcome(message, result, "work_root_changed", "rc=81", client.fleetClock()())
				client.sendSpawnResult(ctx, peer, result, message.OperatorAuthorized)
			})
			return nil, false
		}
		if release != nil {
			return release, true
		}
		var expiry <-chan time.Time
		if recheck > 0 {
			expiry = time.After(recheck)
		}
		select {
		case <-changed:
		case <-expiry:
		case <-waiter.claimed:
			// Another copy claimed this request while this copy was waiting.
			client.answerAdmissionWait(ctx, peer, journal, message, deadline)
			return nil, false
		case <-admissionCtx.Done():
			select {
			case <-stop:
				return nil, false
			default:
			}
			if ctx.Err() == nil {
				if message.StartByMS != 0 {
					// Never granted, never started: keep the tombstone durable.
					client.refuseUngrantedSpawn(ctx, peer, journal, message)
				} else {
					client.answerAdmissionWait(ctx, peer, journal, message, deadline)
				}
			}
			return nil, false
		case <-stop:
			// Unclaimed work is replayed after the node restarts.
			return nil, false
		}
	}
}

// nodeSpawnWaiter is process-local: it binds concurrent copies of an unclaimed
// UUID and wakes them when one copy claims it. It is never restart evidence.
type nodeSpawnWaiter struct {
	fingerprint string
	sparseHash  string
	claimed     chan struct{}
	users       int
}

func (client *HubClient) beginSpawnAdmission(ctx context.Context, journal *nodeSpawnJournal, message hubOutboundMessage) (known bool, cached *hubSpawnResult, active bool, waiter *nodeSpawnWaiter, err error) {
	client.spawnActiveMu.Lock()
	defer client.spawnActiveMu.Unlock()
	known, cached, err = journal.lookup(ctx, message)
	if err != nil || known {
		return known, cached, client.spawnActive[message.RequestID], nil, err
	}
	if client.spawnWaiting == nil {
		client.spawnWaiting = make(map[string]*nodeSpawnWaiter)
	}
	fingerprint := spawnFingerprint(message)
	sparseHash := sparseListsHash(message.Checkout)
	waiter = client.spawnWaiting[message.RequestID]
	if waiter == nil {
		waiter = &nodeSpawnWaiter{fingerprint: fingerprint, sparseHash: sparseHash, claimed: make(chan struct{})}
		client.spawnWaiting[message.RequestID] = waiter
	} else if waiter.fingerprint != fingerprint || (waiter.sparseHash != "" && sparseHash != "" && waiter.sparseHash != sparseHash) {
		return false, nil, false, nil, errors.New("spawn request payload conflicts with pending admission")
	} else if waiter.sparseHash == "" && sparseHash != "" {
		waiter.sparseHash = sparseHash
	}
	waiter.users++
	return false, nil, false, waiter, nil
}

func (client *HubClient) endSpawnAdmission(requestID string, waiter *nodeSpawnWaiter) {
	client.spawnActiveMu.Lock()
	defer client.spawnActiveMu.Unlock()
	waiter.users--
	if waiter.users == 0 {
		delete(client.spawnWaiting, requestID)
	}
}

// claimHubSpawn rechecks ownership and the deadline under the active lock.
// The journal claim and running mark are atomic with respect to replays and
// restart settlement; no lock is held while waiting for the gate.
func (client *HubClient) claimHubSpawn(ctx context.Context, journal *nodeSpawnJournal, message hubOutboundMessage, deadline time.Time, waiter *nodeSpawnWaiter, target *spawnTarget) (claimed, known bool, cached *hubSpawnResult, active bool, err error) {
	hold := spawnJournalHold{DeadlineMS: deadline.UnixMilli()}
	if target != nil {
		hold.Key, hold.RootReal = target.Key, target.Root.Real
		if hold.RootReal == "" {
			if configured, err := client.nodeWorkRoot(); err == nil {
				pin, _ := pinWorkRoot(configured)
				hold.RootReal = pin.Real
			}
		}
	}
	client.spawnActiveMu.Lock()
	defer client.spawnActiveMu.Unlock()
	known, cached, err = journal.lookup(ctx, message)
	if err != nil || known {
		return false, known, cached, client.spawnActive[message.RequestID], err
	}
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return false, false, nil, false, ctx.Err()
	}
	hold.CreatedMS = client.nowUTC().UnixMilli()
	claimed, cached, err = journal.claim(ctx, message, hold)
	if claimed {
		if client.spawnActive == nil {
			client.spawnActive = map[string]bool{}
		}
		client.spawnActive[message.RequestID] = true
		close(waiter.claimed)
	}
	return claimed, !claimed && err == nil, cached, client.spawnActive[message.RequestID], err
}

// refuseUngrantedSpawn journals a grant-required attempt the hub did not
// grant as completed and not started, so no later copy of the frame can
// start it, and answers the hub with that result. A copy that claimed the row
// first keeps its own answer.
func (client *HubClient) refuseUngrantedSpawn(ctx context.Context, peer *hubClientConnection, journal *nodeSpawnJournal, message hubOutboundMessage) {
	result := hubSpawnResult{RequestID: message.RequestID, JobID: hubSpawnIdentity(message.Args).Job, RC: 124, Stage: "claim", Error: "deadline_not_started", Retryable: true}
	// The tombstone is written even when the admission wait was what ended.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	client.spawnActiveMu.Lock()
	refused, err := journal.refuseUnstarted(persistCtx, message, result)
	var known bool
	var cached *hubSpawnResult
	if err == nil && !refused {
		known, cached, err = journal.lookup(persistCtx, message)
	}
	active := client.spawnActive[message.RequestID]
	client.spawnActiveMu.Unlock()
	// The reply is bounded: this runs while the node's spawn gate is held,
	// and the journal row, not the reply, is what a replay reads.
	replyCtx, cancelReply := context.WithTimeout(ctx, 5*time.Second)
	defer cancelReply()
	switch {
	case err != nil:
		client.sendSpawnResult(replyCtx, peer, hubSpawnResult{RequestID: message.RequestID, RC: 75, Error: "journal_conflict"}, message.OperatorAuthorized)
	case refused:
		client.sendSpawnResult(replyCtx, peer, result, message.OperatorAuthorized)
	case known:
		client.answerKnownSpawn(replyCtx, peer, journal, message, cached, active)
	}
}

// answerAdmissionWait rechecks the journal before attesting a timeout: a
// duplicate can have claimed or completed while this copy waited.
func (client *HubClient) answerAdmissionWait(ctx context.Context, peer *hubClientConnection, journal *nodeSpawnJournal, message hubOutboundMessage, deadline time.Time) {
	client.answerUnclaimedSpawn(ctx, peer, journal, message, func() {
		client.sendAdmissionTimeout(ctx, peer, message, deadline)
	})
}

func (client *HubClient) answerUnclaimedSpawn(ctx context.Context, peer *hubClientConnection, journal *nodeSpawnJournal, message hubOutboundMessage, answer func()) {
	client.spawnActiveMu.Lock()
	known, cached, err := journal.lookup(ctx, message)
	active := client.spawnActive[message.RequestID]
	client.spawnActiveMu.Unlock()
	if err != nil {
		client.sendSpawnResult(ctx, peer, hubSpawnResult{RequestID: message.RequestID, RC: 75, Error: "journal_conflict"}, message.OperatorAuthorized)
	} else if known {
		client.answerKnownSpawn(ctx, peer, journal, message, cached, active)
	} else {
		answer()
	}
}

func (client *HubClient) answerKnownSpawn(ctx context.Context, peer *hubClientConnection, journal *nodeSpawnJournal, message hubOutboundMessage, cached *hubSpawnResult, active bool) {
	if cached != nil {
		client.sendSpawnResult(ctx, peer, *cached, message.OperatorAuthorized)
		return
	}
	// An executing row this process does not own was left by a node restart.
	// Settle it from the pane, or answer unknown if that evidence is missing.
	reply := "unknown"
	if active {
		reply = "reconciling"
		client.spawnActiveMu.Lock()
		landed := client.spawnLanded[message.RequestID]
		client.spawnActiveMu.Unlock()
		if landed {
			client.sendSpawnStarted(ctx, peer, message.RequestID)
		}
	} else if settled, ok := client.settleRequest(ctx, journal, message.RequestID); ok {
		// The same replay rule as journal lookup (replayCheckoutMode, hk 5223).
		settled.CheckoutMode = replayCheckoutMode(settled.CheckoutMode, sparseListsHash(message.Checkout))
		client.sendSpawnResult(ctx, peer, *settled, message.OperatorAuthorized)
		return
	}
	client.sendSpawnResult(ctx, peer, hubSpawnResult{RequestID: message.RequestID, RC: 75, Error: reply}, message.OperatorAuthorized)
}

func (client *HubClient) sendAdmissionTimeout(ctx context.Context, peer *hubClientConnection, message hubOutboundMessage, deadline time.Time) {
	result := hubSpawnResult{RequestID: message.RequestID, JobID: hubSpawnIdentity(message.Args).Job, RC: 124, Stage: "claim", Error: "timeout"}
	// A shorter local budget cannot prove that another copy did not start,
	// even if this reply is delayed until after the absolute deadline.
	absoluteDeadline := time.UnixMilli(message.DeadlineMS)
	if message.DeadlineMS != 0 && !deadline.Before(absoluteDeadline) && !time.Now().Before(absoluteDeadline) {
		result.Error, result.Retryable = "deadline_not_started", true
	}
	client.sendSpawnResult(ctx, peer, result, message.OperatorAuthorized)
}

// endHubSpawn drops the running mark once the execution has returned.
func (client *HubClient) endHubSpawn(requestID string) {
	client.spawnActiveMu.Lock()
	defer client.spawnActiveMu.Unlock()
	delete(client.spawnActive, requestID)
	delete(client.spawnLanded, requestID)
}

// sendSpawnStarted reports the start receipt of the execution of requestID, the
// unique node request id the hub bound: its job landed durably (hk 5776). It is
// sent once from the landing point and again when the hub replays the request
// while the execution is still running. The final result stays the durable
// answer; a receipt that does not reach the hub only delays the successor's
// pointer until that result.
func (client *HubClient) sendSpawnStarted(ctx context.Context, peer *hubClientConnection, requestID string) {
	client.spawnActiveMu.Lock()
	if client.spawnLanded == nil {
		client.spawnLanded = make(map[string]bool)
	}
	client.spawnLanded[requestID] = true
	client.spawnActiveMu.Unlock()
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = peer.write(writeCtx, struct {
		Type      string `json:"type"`
		RequestID string `json:"request_id"`
	}{"job.spawn.started", requestID})
}

func (client *HubClient) sendSpawnResult(ctx context.Context, peer *hubClientConnection, result hubSpawnResult, extended bool) {
	result = spawnResultForHub(result, peer.acceptsLaunchProof.Load(), peer.acceptsCheckoutSparse.Load(), peer.acceptsCheckoutBranch.Load())
	if !peer.acceptsLaunchFaultSuccessor.Load() {
		result.SuccessorLost = false
	}
	result = spawnStageMSForHub(result, peer.acceptsSpawnStageSubmit.Load())
	result = spawnCheckoutStagesForHub(result, peer.acceptsSpawnStageCheckout.Load())
	_ = peer.write(ctx, spawnResultWire(result, extended))
}

// spawnCheckoutStagesForHub gives the checkout sub-stage keys only to a hub that
// lists hubFeatureSpawnStageCheckout (hk 6075). Any other hub gets the checkout
// total alone, the figure it has always had. A copy, so the journaled result
// keeps its own map.
func spawnCheckoutStagesForHub(result hubSpawnResult, acceptsSpawnStageCheckout bool) hubSpawnResult {
	if acceptsSpawnStageCheckout {
		return result
	}
	folded := maps.Clone(result.StageMS)
	for _, key := range checkoutStageKeys {
		delete(folded, key)
	}
	if len(folded) == len(result.StageMS) {
		return result
	}
	result.StageMS = folded
	return result
}

// spawnStageMSForHub gives the submit timing only to a hub that lists its key
// (hk 5585). Any other hub gets the old landing figure, submit plus landing
// proof, so its strict stage_ms check still accepts the result. A copy, so the
// journaled result keeps its own map.
func spawnStageMSForHub(result hubSpawnResult, acceptsSpawnStageSubmit bool) hubSpawnResult {
	submit, ok := result.StageMS[fleet.StageBriefSubmit]
	if !ok || acceptsSpawnStageSubmit {
		return result
	}
	folded := make(map[string]int64, len(result.StageMS))
	for stage, ms := range result.StageMS {
		folded[stage] = ms
	}
	delete(folded, fleet.StageBriefSubmit)
	folded["landing"] += submit
	result.StageMS = folded
	return result
}

// spawnResultForHub drops the fields the connected hub does not understand: a
// strict result parser rejects the whole answer for one unknown key or value,
// so checkout_mode goes only to a hub that listed the feature its value
// belongs to — hubFeatureCheckoutSparse for "sparse"/"full" and
// hubFeatureCheckoutBranch for "branch" (hk 5098, hk 5118).
func spawnResultForHub(result hubSpawnResult, acceptsLaunchProof, acceptsCheckoutSparse, acceptsCheckoutBranch bool) hubSpawnResult {
	if result.Error == "launch_proof_failed" && !acceptsLaunchProof {
		result.Error = "spawn_failed"
	}
	if (result.CheckoutMode == nodeCheckoutBranch && !acceptsCheckoutBranch) || (result.CheckoutMode != nodeCheckoutBranch && !acceptsCheckoutSparse) {
		result.CheckoutMode = ""
	}
	// The refusal detail is baked in at execution time and journaled with the
	// result, so a replay or a reconnect after the hub lost the feature would
	// otherwise send a detail that hub refuses; the answer is the outcome
	// alone for it (hk 5118).
	if !acceptsCheckoutBranch {
		if code, _, detail := strings.Cut(result.Error, ": "); detail && strings.HasPrefix(code, "checkout_refused:") {
			result.Error = code
		}
	}
	return result
}
func spawnResultWire(result hubSpawnResult, extended bool) any {
	// checkout_mode is not part of the extended receipt shape: whether the hub
	// reads it is decided by hub.features (spawnResultForHub), not by
	// operator_authorized, which a direct /v1/spawn never sets (hk 5098
	// review).
	if !extended {
		result.Receipt, result.Stage, result.StageMS, result.Retryable = nil, "", nil, false
		switch result.Error {
		case "reconciling", "unknown", "journal_unavailable", "journal_conflict":
			result.Error = "timeout" // Legacy hubs understand uncertainty as timeout.
		}
	}
	return struct {
		Receipt       *fleet.ExecutionReceipt `json:"receipt,omitempty"`
		Type          string                  `json:"type"`
		RequestID     string                  `json:"request_id"`
		RC            int                     `json:"rc"`
		JobID         string                  `json:"job_id"`
		Pane          string                  `json:"pane"`
		StdoutTail    string                  `json:"stdout_tail"`
		Error         string                  `json:"error,omitempty"`
		StageMS       map[string]int64        `json:"stage_ms,omitempty"`
		Stage         string                  `json:"stage,omitempty"`
		Retryable     bool                    `json:"retryable,omitempty"`
		SuccessorLost bool                    `json:"successor_lost,omitempty"`
		// CheckoutMode is "sparse", "full" or "branch" for a spec checkout
		// (hk 5098, hk 5118).
		CheckoutMode string `json:"checkout_mode,omitempty"`
	}{result.Receipt, "job.spawn.result", result.RequestID, result.RC, result.JobID, result.Pane, result.StdoutTail, result.Error, result.StageMS, result.Stage, result.Retryable, result.SuccessorLost, result.CheckoutMode}
}

// runHubSpawn is the spawn path for a caller that did not come through
// admission (a fixture, or a direct run); it builds the same target admission
// would.
func (client *HubClient) runHubSpawn(parent context.Context, message hubOutboundMessage) hubSpawnResult {
	return client.runSpawnTarget(parent, message, client.spawnTargetFor(message), nil)
}

// runSpawnTarget runs one spawn under the admission target it was admitted
// with. Everything prepare is allowed to write is decided from target: its Dir
// names the job dir and its Root pins the work root at the first prepare.
func (client *HubClient) runSpawnTarget(parent context.Context, message hubOutboundMessage, target *spawnTarget, journal *nodeSpawnJournal) (result hubSpawnResult) {
	// reason and detail refine result.Error in the node_spawn fleet event.
	var reason, detail string
	started := client.fleetClock()()
	defer func() {
		client.noteLaunchResult(message, result)
		result = client.loginScreenSpawnRefusal(message, result)
		if result.RC != 0 && spawnResultFix(result.StdoutTail) == "" {
			fix := "Fix: " + nodeSpawnRefusalFix(result.Error, reason)
			if strings.HasPrefix(result.StdoutTail, "stderr: ") {
				result.StdoutTail = hubSpawnTailWithStderr("", strings.TrimPrefix(result.StdoutTail, "stderr: ")+"\n"+fix)
			} else if stdout, stderr, ok := strings.Cut(result.StdoutTail, "\nstderr: "); ok {
				result.StdoutTail = hubSpawnTailWithStderr(stdout, stderr+"\n"+fix)
			} else {
				result.StdoutTail = hubSpawnTailWithStderr(result.StdoutTail, fix)
			}
		}
		client.recordHubSpawnOutcome(message, result, reason, detail, started)
	}()
	result = hubSpawnResult{RequestID: message.RequestID, Retryable: true}
	if parent.Err() != nil {
		result.RC = 124
		result.Error = "timeout"
		result.Retryable = true
		return result
	}
	// herdr refuses an agent name it does not accept only after the pane is
	// open, which leaves a pane with no agent (hk 5961). Refuse a present but
	// invalid name before any checkout, brief or pane, and say why in the answer.
	// An absent -l is left to the spawn itself, which requires one.
	if label := hubSpawnFlagArg(message.Args, "-l"); label != "" && !fleet.ValidAgentName(label) {
		result.RC, result.Error, result.Retryable = 2, "label_invalid", false
		result.StdoutTail = "label_invalid: -l must be a herdr agent name: a lowercase letter, then lowercase letters, digits, - or _, at most 32 characters"
		return result
	}
	config, defaults, err := client.resolveHubSpawnConfig()
	if err != nil {
		result.RC, result.Error = 2, "spawn_disabled"
		var configErr *hubSpawnConfigError
		if errors.As(err, &configErr) {
			reason = configErr.Rule
		}
		detail = err.Error()
		result.StdoutTail = detail
		return result
	}
	cwd, found := config.CWDMap[message.CWDKey]
	if !found && defaults {
		// A node on defaults has no cwd_map: a repo is the directory of that
		// name under its work root.
		cwd, found = defaultRepoDir(config.WorkRoot, message.CWDKey)
	}
	// A checkout clones into the work root and sets cwd itself, so a repo
	// absent from cwd_map is not a refusal when the node has a work root.
	// This is the node-side half of the placement repo_unmapped rule.
	if !found && (message.Checkout == nil || config.WorkRoot == "") {
		result.RC, result.Error = 2, "cwd_unmapped"
		return result
	}
	// The document key is validated before any checkout or engine execution: a
	// key outside the node's prefix is refused whatever else is configured.
	if message.BriefDoc != "" {
		prefix := config.BriefDocPrefix
		if prefix == "" {
			prefix = "briefs/"
		}
		// "briefs" and "briefs/" name the same prefix.
		if !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}
		if !strings.HasSuffix(prefix, "/") || !validHubSpawnDocKey(strings.TrimSuffix(prefix, "/")) || !strings.HasPrefix(message.BriefDoc, prefix) {
			result.RC, result.Error = 2, "brief_doc_unavailable"
			reason, detail = "brief_doc_prefix", "brief document key is outside this node's brief_doc_prefix"
			result.StdoutTail = detail
			return result
		}
	}
	extra := client.spawnTimeoutExtra
	runContext, cancel := context.WithTimeout(parent, time.Duration(message.WaitSeconds)*time.Second+extra)
	defer cancel()
	// The brief is fetched before any checkout: a failed fetch must not leave
	// a prepared worktree behind.
	briefText := message.BriefInline
	if message.BriefDoc != "" {
		fetched, err := client.fetchNodeSpawnBrief(runContext, config, message.BriefDoc)
		if err != nil || fetched == "" || !utf8.ValidString(fetched) || len([]byte(fetched)) > hubSpawnMaxBriefBytes {
			result.RC, result.Error = 2, "brief_doc_unavailable"
			reason, detail = "brief_doc_fetch", "this node could not fetch the brief document"
			if config.HandoffkeepEnv == "" {
				reason, detail = "handoffkeep_env_unset", "this node's spawn.json has no handoffkeep_env, so it cannot fetch the brief document"
			}
			result.StdoutTail = detail
			return result
		}
		briefText = fetched
	}
	var checkoutMS *int64
	var checkoutStages *checkoutStageTimer
	// A mapped directory as it is; a checkout's is bound after prepare.
	launchDir := fleet.LaunchDir{Path: cwd}
	if message.Checkout != nil {
		started := time.Now()
		result.Stage = "checkout"
		defer func() {
			if checkoutMS != nil {
				if result.StageMS == nil {
					result.StageMS = map[string]int64{}
				}
				result.StageMS["checkout"] = *checkoutMS
				// The sub-stage keys come only with the total they sit inside (hk 6075).
				for key, ms := range checkoutStages.ms {
					result.StageMS[key] = ms
				}
			}
		}()
		if target == nil || target.Dir != message.Checkout.Dir {
			target = client.spawnTargetFor(message)
		}
		if target == nil {
			target = &spawnTarget{Dir: message.Checkout.Dir}
		}
		stageCtx, stages := withCheckoutStageTimer(runContext)
		lockStarted := time.Now()
		unlock, locked := client.lockSpawnPrepare(stageCtx, message.Checkout)
		addCheckoutStage(stageCtx, checkoutStageLockWait, time.Since(lockStarted))
		if !locked {
			result.Retryable = true
			result.RC, result.Error = 81, "checkout_refused:"+nodeOutcomeBusy
			return result
		}
		prepareArgs := nodeWorktreePrepareArgs{Origin: message.Checkout.Origin, Mode: message.Checkout.Mode, Branch: message.Checkout.Branch, Sha: message.Checkout.Sha, Fetch: message.Checkout.Fetch, Dir: message.Checkout.Dir, VerifyReuse: message.Checkout.VerifyReuse, Exclude: message.Checkout.Exclude, Include: message.Checkout.Include}
		var prepared any
		var code string
		if prepare := client.spawnPrepare; prepare != nil {
			prepared, code = prepare(stageCtx, prepareArgs)
		} else {
			if journal != nil {
				target.recordRoot = func(ctx context.Context, root string) error {
					return journal.recordSpawnRoot(ctx, message.RequestID, root)
				}
			}
			prepared, code = client.prepareTarget(stageCtx, prepareArgs, target)
		}
		unlock()
		ms := time.Since(started).Milliseconds()
		checkoutMS = &ms
		checkoutStages = stages
		if code != "" {
			result.Retryable = true
			result.RC, result.Error = 81, "checkout_refused:"+code
			return result
		}
		outcome, ok := prepared.(nodeWorktreePrepareResult)
		if !ok || (outcome.Outcome != nodePreparePrepared && outcome.Outcome != nodePrepareReused) || outcome.Worktree == nil {
			name := "git-failed"
			if ok && outcome.Outcome != "" {
				name = outcome.Outcome
				// A successor refusal names what it refused — the wanted and
				// origin commits, or the worktree that holds the branch — in
				// the answer the submitter reads (hk 5118).
				if message.checkoutBranchReply && (outcome.Outcome == nodePrepareSuccessorStale || outcome.Outcome == nodePrepareBranchInUse) {
					name += hubCheckoutRefusalDetail(outcome.Outcome, outcome.Reason)
				}
				// The error stays the bare outcome; the failed git command and
				// its text go in the tail, where the hub reads a refusal's text.
				if outcome.Outcome == nodeOutcomeGitFailed && outcome.detail != "" {
					detail = outcome.detail
					result.StdoutTail = detail
				}
			}
			result.RC, result.Error = 81, "checkout_refused:"+name
			return result
		}
		// What the node actually put on disk travels with the answer and into
		// the job record (hk 5098).
		result.CheckoutMode = outcome.CheckoutMode
		// The one resolution of where this spawn runs: the launcher opens the
		// pane there and nowhere else (hk 6431). The held job dir must be where
		// the agent runs (hk 4578).
		launchDir, err = fleet.BindLaunchDir(outcome.Worktree.Path, hubSpawnIdentity(message.Args).ExecutionLane)
		if err != nil {
			result.RC, result.Error = 81, "checkout_refused:lane_outside_worktree"
			return result
		}
		if journal != nil {
			if err := journal.recordSpawnCWD(runContext, message.RequestID, launchDir.Path); err != nil {
				slog.Warn("record spawn final cwd failed", "request_id", message.RequestID, "error", err)
			}
		}
	}

	temporary, err := os.CreateTemp("", "panewire-spawn-*")
	if err != nil {
		result.RC, result.Error = 1, "spawn_failed"
		return result
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := temporary.Chmod(0600); err != nil {
		temporary.Close()
		result.RC, result.Error = 1, "spawn_failed"
		return result
	}
	_, writeErr := io.WriteString(temporary, briefText)
	closeErr := temporary.Close()
	if writeErr != nil || closeErr != nil {
		result.RC, result.Error = 1, "spawn_failed"
		return result
	}

	engine := client.spawnEngine
	if engine == nil {
		engine = runHubSpawnEngine
	}
	var expiresAt time.Time
	if message.ExpiresMS > 0 {
		expiresAt = time.UnixMilli(message.ExpiresMS)
	}
	spawnCtx := fleet.WithHubLaunchFaultSuccessorEligibility(runContext, message.SuccessorEligible)
	output, execution := engine(spawnCtx, launchDir, temporaryName, config.Workspace, config.HERDRSession, result.CheckoutMode, expiresAt, message.Args)
	result.Receipt = &execution.Receipt
	result.StdoutTail = output.tailString()
	result.Pane, result.JobID = output.pane, output.jobID
	if execution.Receipt.Pane != "" {
		result.Pane = execution.Receipt.Pane
	}
	if execution.Receipt.Job != "" {
		result.JobID = execution.Receipt.Job
	}
	result.RC, result.Stage, result.StageMS, result.Retryable = execution.RC, execution.Stage, execution.StageMS, execution.Retryable
	result.SuccessorLost = execution.SuccessorLost
	result.RC, result.Error = spawnExecutionFailure(execution.RC, runContext.Err(), execution.SuccessorLost, execution.FailureClass)
	if result.RC == 0 {
		return result
	}
	// panewire explains a refusal on stderr; without it the caller only sees
	// an empty "remote spawn:" message.
	if stderr := strings.TrimSpace(fleetEventRedact(output.stderr.String())); stderr != "" {
		result.StdoutTail = hubSpawnTailWithStderr(result.StdoutTail, stderr)
		detail = fmt.Sprintf("rc=%d stderr: %s", result.RC, utf8SuffixWithin(stderr, fleetEventMaxDetail-32))
	}
	return result
}

func spawnExecutionFailure(rc int, contextErr error, successorLost bool, failureClass string) (int, string) {
	if rc == 0 {
		return 0, ""
	}
	if contextErr != nil && !successorLost {
		return 124, "timeout"
	}
	if failureClass == "harness_version" && rc == 70 {
		return rc, "launch_proof_failed"
	}
	return rc, "spawn_failed"
}

// loginScreenAuthMessage is the AUTH_UNAVAILABLE line of a verified login-screen
// refusal. Other rc 88 refusals (an account the host cannot confirm) read
// differently, so only this line raises a login need (hub_one_time_action.go).
const loginScreenAuthMessage = "AUTH_UNAVAILABLE: selected quota account login missing"

const authUnavailableSpawnHint = "Sign in to the selected quota account on the executing host and refresh that pool with panewire quota refresh POOL, then retry."

// loginScreenSpawnRefusal translates a verified rc=76 login-screen capture to
// the refusal code understood by older hubs. It changes only the hub result;
// the saved capture and job record remain the original spawn outcome.
func (client *HubClient) loginScreenSpawnRefusal(message hubOutboundMessage, result hubSpawnResult) hubSpawnResult {
	if result.RC != fleet.ExitSubmitUnconfirmed || !result.Retryable {
		return result
	}
	kind := fleet.ProfileKind(hubSpawnArg(message.Args, "-m"))
	job := result.JobID
	if job == "" {
		job = hubSpawnIdentity(message.Args).Job
	}
	if kind == "" || !client.launchShowedLoginScreen(kind, job) {
		return result
	}
	result.RC = fleet.ExitAuthUnavailable
	result.StdoutTail = hubSpawnTailWithStderr("", loginScreenAuthMessage+"\nFix: "+authUnavailableSpawnHint)
	return result
}

// hubSpawnStderrTail bounds the panewire stderr kept in a spawn result.
const hubSpawnStderrTail = 1536

// hubSpawnTailWithStderr appends panewire's stderr tail to the stdout tail,
// keeping the whole within hubSpawnResultTail (the hub's wire bound) by
// dropping the oldest stdout first.
func hubSpawnTailWithStderr(stdout, stderr string) string {
	section := "stderr: " + utf8SuffixWithin(stderr, hubSpawnStderrTail)
	if stdout = strings.TrimRight(stdout, "\n"); stdout != "" {
		section = "\n" + section
	}
	return utf8SuffixWithin(stdout, hubSpawnResultTail-len(section)) + section
}

// fleetClock is the clock fleet events are stamped with.
func (client *HubClient) fleetClock() func() time.Time {
	if client.now != nil {
		return client.now
	}
	return time.Now
}

// recordHubSpawnOutcome writes the node_spawn fleet event of a hub spawn: a
// refused or failed one with its reason, a successful one with the profile it
// launched and how long the node took. Neither carries screen text, the brief
// or argv. reason defaults to the refusal's closed-set code, else the wire
// error; detail to the rc.
func (client *HubClient) recordHubSpawnOutcome(message hubOutboundMessage, result hubSpawnResult, reason, detail string, started time.Time) {
	now := client.fleetClock()
	write := emitFleetEvent
	if client.fleetEvents != nil {
		write = client.fleetEvents
	}
	if result.Error == "" {
		if result.RC != 0 {
			return
		}
		event := fleetEvent{Kind: "node_spawn", Job: hubSpawnIdentity(message.Args).Job, RequestID: message.RequestID, Outcome: "ok", Reason: "spawned"}
		if result.Receipt != nil {
			event.Profile = result.Receipt.Profile
		}
		elapsed := max(now().Sub(started).Milliseconds(), 0)
		event.DurationMS = &elapsed
		write(now(), event)
		return
	}
	outcome := "refused"
	if result.Error == "spawn_failed" || result.Error == "timeout" {
		outcome = "failed"
	}
	if reason == "" {
		reason = result.Error
		if code := spawnFailureCode(result); result.Error == "spawn_failed" && code != "" {
			reason = code
		}
	}
	if detail == "" {
		detail = fmt.Sprintf("rc=%d", result.RC)
	}
	write(now(), fleetEvent{Kind: "node_spawn", Job: hubSpawnIdentity(message.Args).Job, RequestID: message.RequestID, Outcome: outcome, Reason: reason, Detail: result.Error + " " + detail})
}

// hubSpawnArg returns the value of flag in a hub spawn's argv, or "".
func hubSpawnArg(args []string, flag string) string {
	for i, arg := range args {
		if value, ok := strings.CutPrefix(arg, flag+"="); ok {
			return value
		}
		if arg == flag && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

// hubSpawnDefaultReport gives a hub-built --parent-job spawn its report when
// args name neither --report nor --report-relative: the report goes under the
// successor's own job directory. internal/fleet's Spawn refuses a --parent-job
// spawn without a report (`--parent-job requires --report`).
func hubSpawnDefaultReport(args []string, job string) []string {
	if hubSpawnArg(args, "--report") == "" && hubSpawnArg(args, "--report-relative") == "" {
		args = append(args, "--report-relative", job+"/report.md")
	}
	return args
}

// hubSpawnSuccessorReport gives a successor whose --parent-job is the job it
// replaces a report under its own job directory (hk 8449). Unlike
// hubSpawnDefaultReport it also replaces a --report-relative under any other
// directory: an author spawned with `--parent-job P --report-relative P/x.md`
// hands its successor P/x.md, and the node refuses that report, because P is
// neither the successor nor its parent (internal/fleet safeReport). An absolute
// --report is left as it is.
func hubSpawnSuccessorReport(args []string, job string) []string {
	if hubSpawnArg(args, "--report") != "" || strings.HasPrefix(hubSpawnArg(args, "--report-relative"), job+"/") {
		return args
	}
	args = withoutEscalateAuthorFlags(args, "report-relative")
	return append(args, "--report-relative", job+"/report.md")
}

// hubSpawnFlagArg returns the value of flag in a hub spawn's argv, read as
// strict flag/value pairs: the element after a flag is its value and never
// matches as a flag itself, so --purpose "--parent-job=x" cannot forge a
// parent. Operator boolean flags take no value and are skipped singly; a
// --flag=value element counts only at a flag position. This mirrors the
// node-side pair walk in spawnargs.Refusal, whose booleans are listed in
// internal/spawnargs (operatorBooleans); the takeover proof path must read
// --job and --parent-job this way.
func hubSpawnFlagArg(args []string, flag string) string {
	for i := 0; i < len(args); {
		elem := args[i]
		if elem == flag {
			if i+1 < len(args) {
				return args[i+1]
			}
			return ""
		}
		if value, ok := strings.CutPrefix(elem, flag+"="); ok {
			return value
		}
		if elem == "--keep" || elem == "--job-dup-ok" || elem == "--task-hk-bypass" || elem == "--allow-escalation" {
			i++
			continue
		}
		i += 2
	}
	return ""
}

// hubSpawnBriefTransport is the brief fetch's transport; nil is the default.
// Tests point it at a TLS test server.
var hubSpawnBriefTransport http.RoundTripper

// fetchNodeSpawnBrief fetches a brief document with the node's own hk
// credential under its spawn config (hubSpawnConfig.handoffkeepEnv): a node
// on defaults resolves as hkcred.Load does, a spawn.json handoffkeep_env is an
// explicit file.
func (client *HubClient) fetchNodeSpawnBrief(ctx context.Context, config hubSpawnConfig, key string) (string, error) {
	env, err := config.handoffkeepEnv()
	if err != nil {
		return "", errors.New("brief unavailable")
	}
	return client.fetchHubSpawnBriefWith(ctx, env, key)
}

// fetchHubSpawnBrief fetches a brief document with the explicit hk env file
// envPath (loadHubHandoffkeepEnv).
func (client *HubClient) fetchHubSpawnBrief(ctx context.Context, envPath, key string) (string, error) {
	env, err := loadHubHandoffkeepEnv(envPath)
	if err != nil {
		return "", errors.New("brief unavailable")
	}
	return client.fetchHubSpawnBriefWith(ctx, env, key)
}

func (client *HubClient) fetchHubSpawnBriefWith(ctx context.Context, env hubHandoffkeepEnv, key string) (string, error) {
	if !validHubSpawnDocKey(key) {
		return "", errors.New("brief unavailable")
	}
	base, err := url.Parse(strings.TrimSuffix(env.URL, "/"))
	if err != nil {
		return "", errors.New("brief unavailable")
	}
	base.Path = "/v1/documents/" + key
	base.RawPath = ""
	base.RawQuery = ""
	base.ForceQuery = false
	base.Fragment = ""
	base.RawFragment = ""
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, base.String(), nil)
	if err != nil {
		return "", errors.New("brief unavailable")
	}
	env.setAuth(request)
	request.Header.Set("Accept", "application/json")
	response, err := (&http.Client{Transport: hubSpawnBriefTransport, Timeout: handoffkeepTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}).Do(request)
	if err != nil {
		return "", errors.New("brief unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", errors.New("brief unavailable")
	}
	payload, err := io.ReadAll(io.LimitReader(response.Body, hubSpawnMaxBodyBytes+1))
	if err != nil || len(payload) > hubSpawnMaxBodyBytes {
		return "", errors.New("brief unavailable")
	}
	var document struct {
		Body string `json:"body"`
	}
	if json.Unmarshal(payload, &document) != nil {
		return "", errors.New("brief unavailable")
	}
	return document.Body, nil
}

type hubSpawnOutput struct {
	// stderr keeps panewire's last stderr bytes for a failed spawn's result.
	stderr hubSpawnStderr
	tail   []byte
	line   []byte
	pane   string
	jobID  string
}

// hubSpawnStderr is an io.Writer that keeps the last hubSpawnStderrTail*2
// bytes written to it; the result bound is applied after redaction.
type hubSpawnStderr struct{ tail []byte }

func (s *hubSpawnStderr) Write(value []byte) (int, error) {
	s.tail = append(s.tail, value...)
	if limit := 2 * hubSpawnStderrTail; len(s.tail) > limit {
		s.tail = append(s.tail[:0], s.tail[len(s.tail)-limit:]...)
	}
	return len(value), nil
}

func (s *hubSpawnStderr) String() string { return strings.ToValidUTF8(string(s.tail), "?") }

func (output *hubSpawnOutput) Write(value []byte) (int, error) {
	const maxLine = 8 << 10
	written := len(value)
	if len(value) >= hubSpawnResultTail {
		output.tail = append(output.tail[:0], value[len(value)-hubSpawnResultTail:]...)
	} else {
		output.tail = append(output.tail, value...)
		if len(output.tail) > hubSpawnResultTail {
			output.tail = append(output.tail[:0], output.tail[len(output.tail)-hubSpawnResultTail:]...)
		}
	}
	for len(value) > 0 {
		index := bytes.IndexByte(value, '\n')
		if index < 0 {
			output.line = append(output.line, value...)
			if len(output.line) > maxLine {
				output.line = append(output.line[:0], output.line[len(output.line)-maxLine:]...)
			}
			break
		}
		output.line = append(output.line, value[:index]...)
		output.parseLine()
		output.line = output.line[:0]
		value = value[index+1:]
	}
	return written, nil
}

func (output *hubSpawnOutput) parseLine() {
	pane, jobID := parseHubSpawnOKLine(strings.TrimSuffix(string(output.line), "\r"))
	if pane == "" && jobID == "" {
		return
	}
	output.pane, output.jobID = pane, jobID
}

// parseHubSpawnOK follows panewire's stable OK line rather than guessing from a
// human-facing transcript. Missing keys remain empty by contract.
func parseHubSpawnOK(raw []byte) (pane, jobID string) {
	for _, line := range strings.Split(string(raw), "\n") {
		if parsedPane, parsedJob := parseHubSpawnOKLine(strings.TrimSuffix(line, "\r")); parsedPane != "" || parsedJob != "" {
			pane, jobID = parsedPane, parsedJob
		}
	}
	return pane, jobID
}

func parseHubSpawnOKLine(line string) (pane, jobID string) {
	if !strings.HasPrefix(line, "OK pane=") {
		return "", ""
	}
	for _, field := range strings.Fields(line) {
		key, value, found := strings.Cut(field, "=")
		if !found {
			continue
		}
		switch key {
		case "pane":
			pane = value
		case "job":
			jobID = value
		}
	}
	return pane, jobID
}

func (output *hubSpawnOutput) tailString() string {
	output.parseLine()
	return string(output.tail)
}

func hubSpawnEnvironment(environment []string, session string) []string {
	filtered := make([]string, 0, len(environment)+1)
	for _, entry := range environment {
		name, _, found := strings.Cut(entry, "=")
		if found && name != "HERDR_SESSION" {
			filtered = append(filtered, entry)
		}
	}
	return append(filtered, "HERDR_SESSION="+session)
}

type hubSpawnEngine func(context.Context, fleet.LaunchDir, string, string, string, string, time.Time, []string) (*hubSpawnOutput, fleet.Execution)

// runHubSpawnEngine launches the spawned job with the checkout mode the node
// prepared, so its job.spawned record says whether paths are absent on purpose
// (hk 5098).
func runHubSpawnEngine(ctx context.Context, dir fleet.LaunchDir, brief, workspace, session, checkoutMode string, expiresAt time.Time, args []string) (*hubSpawnOutput, fleet.Execution) {
	output := &hubSpawnOutput{}
	result := fleet.ExecuteNode(ctx, dir, brief, workspace, session, checkoutMode, expiresAt, args, output, &output.stderr)
	return output, result
}

func (client *HubClient) acquireSpawnJournal() (*nodeSpawnJournal, error) {
	client.spawnJournalMu.Lock()
	defer client.spawnJournalMu.Unlock()
	if client.spawnJournal == nil {
		root := client.spawnJournalDir
		if root == "" {
			state := panewireStateDir()
			if state == "" {
				return nil, errors.New("configure an absolute writable XDG_STATE_HOME for the spawn journal")
			}
			root = filepath.Join(state, "spawn")
		}
		if client.spawnConfigPath != "" {
			legacy := filepath.Join(filepath.Dir(client.spawnConfigPath), "spawn-inbox.sqlite3")
			if legacy != filepath.Join(root, "spawn-inbox.sqlite3") {
				if _, err := os.Lstat(legacy); err == nil {
					return nil, errors.New("legacy journal exists beside spawn.json; stop the node and migrate it with SQLite backup to the node state spawn directory before restarting")
				} else if !errors.Is(err, os.ErrNotExist) {
					return nil, err
				}
			}
		}
		journal, err := openNodeSpawnJournal(root)
		if err != nil {
			return nil, spawnJournalOpenError{err: err}
		}
		client.spawnJournal = journal
	}
	client.spawnJournalUsers++
	return client.spawnJournal, nil
}
func (client *HubClient) releaseSpawnJournal() {
	client.spawnJournalMu.Lock()
	defer client.spawnJournalMu.Unlock()
	client.spawnJournalUsers--
	if client.spawnJournalUsers == 0 {
		client.spawnJournal.db.Close()
		client.spawnJournal = nil
	}
}

// runClaimedHubSpawn runs one spawn this node claimed. target is the admission
// record the caller built (hk 6402); nil is allowed for a call that never went
// through admission, and runSpawnTarget builds the same record itself.
func (client *HubClient) runClaimedHubSpawn(ctx context.Context, message hubOutboundMessage, target *spawnTarget, journal *nodeSpawnJournal) hubSpawnResult {
	if message.DeadlineMS != 0 && time.Now().UnixMilli() >= message.DeadlineMS {
		return hubSpawnResult{RequestID: message.RequestID, JobID: hubSpawnIdentity(message.Args).Job, RC: 124, Stage: "claim", Error: "deadline_not_started", Retryable: true}
	}
	return client.runSpawnTarget(ctx, message, target, journal)
}
