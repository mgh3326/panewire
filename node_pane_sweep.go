package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The task pane sweep closes the pane of an implementer once its bound hk
// task is merged, done or dropped and the pane has stayed not working for a
// grace (docs/pane-sweep.md). The rules and the close live in
// fleet.TaskPaneSweeper; this file is the daemon loop around it.
const defaultTaskPaneSweepInterval = 5 * time.Minute

// minTaskPaneSweepInterval keeps a misconfigured loop from hammering herdr and
// hk. The grace has no minimum: a test or an operator may want none.
const minTaskPaneSweepInterval = 10 * time.Second

// jobDirTTLEvery spaces the job dir TTL passes: each one reads hk for every
// dir past the TTL, which a 5-minute cadence does not need.
const jobDirTTLEvery = time.Hour

// hubFeatureEndedPanes is listed in hub.features by a hub that reads the
// heartbeat's ended_panes count. The heartbeat is a closed payload, so an
// older hub rejects a field it does not know; the node sends the count only to
// a hub that advertised it (hk 4904).
const hubFeatureEndedPanes = "ended_panes"

func (client *HubClient) runTaskPaneSweep(ctx context.Context) {
	if client.jobsInboxRoot == "" || client.taskPaneSweepInterval <= 0 {
		return
	}
	sweeper := client.nodeTaskPaneSweeper()
	pass := client.taskPaneSweepPass
	if pass == nil {
		pass = func(ctx context.Context) { client.sweepTaskPanes(ctx, sweeper) }
	}
	ticks := client.taskPaneSweepTicks
	if ticks == nil {
		ticker := time.NewTicker(client.taskPaneSweepInterval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			pass(ctx)
		}
	}
}

// runJobDirTTL is the job dir TTL loop (docs/job-dir-ttl.md). It runs on its
// own hourly cadence whether or not the pane sweep does, so a node with
// [reap] job_dir_ttl set but the sweep off still expires dirs (hk 4670).
func (client *HubClient) runJobDirTTL(ctx context.Context) {
	if client.jobsInboxRoot == "" {
		return
	}
	expiry := client.jobDirExpiry()
	pass := client.jobDirTTLPass
	if pass == nil {
		pass = func(ctx context.Context) { client.sweepJobDirs(ctx, expiry) }
	}
	ticks := client.jobDirTTLTicks
	if ticks == nil {
		ticker := time.NewTicker(jobDirTTLEvery)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			pass(ctx)
		}
	}
}

// jobDirExpiry is the node's hourly job dir TTL pass. It keeps a dir while the
// relay owes a row of its job (hk 3704), so a relay window longer than the TTL
// floor cannot outrun it, and it alone uploads the reports and result files hk
// does not confirm.
func (client *HubClient) jobDirExpiry() *fleet.JobDirTTL {
	return &fleet.JobDirTTL{Every: jobDirTTLEvery, RelayOwed: client.jobRelayOwed, ArchiveUnconfirmed: true}
}

// jobRelayOwed reports whether the node still owes the hub a relay row of job:
// a relay event of the job's own events directory, inside the relay window,
// whose outbox row is neither persisted nor suppressed. It reads the job's
// events directly rather than through the inbox index, which skips dormant
// jobs and any job it cannot load without saying so. Every read it cannot
// complete answers owed with an error, so the at-end and TTL gates (fleet
// job_dir_end.go, job_dir_ttl.go; hk 3704) keep the dir. The key is the one
// relayEventForSend sends with.
func (client *HubClient) jobRelayOwed(ctx context.Context, job string) (bool, error) {
	if client.outbox == nil {
		return true, errors.New("relay outbox unavailable")
	}
	if client.jobsInboxRoot == "" {
		return true, errors.New("jobs inbox root unset")
	}
	jobsDir := filepath.Join(client.jobsInboxRoot, "jobs")
	eventsDir := filepath.Join(jobsDir, job, "events")
	info, err := os.Stat(eventsDir)
	if errors.Is(err, fs.ErrNotExist) {
		// No events directory: no event file is left to offer or resend.
		return false, nil
	}
	if err != nil {
		return true, err
	}
	load, ok := loadHubJobEvents(eventsDir)
	if !ok || load.incomplete {
		return true, errors.New("job events unreadable")
	}
	for _, event := range load.events {
		if !event.infoOK {
			return true, errors.New("job event unstattable")
		}
	}
	now := client.nowUTC()
	record := newHubIndexedJob(job, info, true, load)
	// No active-job cut: the relay's own dormancy filter would hide a job
	// whose row is still sent but unpersisted. The mtime window is the relay
	// hold ceiling, so a row older than it is no longer owed.
	for _, event := range appendHubJobRelayEvents(nil, jobsDir, record, now, now.Add(-relayOutboxMaxAge()), time.Time{}) {
		state, err := client.outbox.RelayOutboxState(ctx, relayEventOutboxKeyFor(relayEventWireForm(event)))
		if err != nil {
			return true, err
		}
		if !state.Persisted && !state.Suppressed {
			return true, nil
		}
	}
	return false, nil
}

// paneDeliveredLast is the newest time a prompt or a relayed order reached, or
// may have reached, pane: what the relay is typing now, then the node's prompt,
// typed-pane and relay journals. Without the journals it answers an error,
// never "none".
func (client *HubClient) paneDeliveredLast(ctx context.Context, pane string) (time.Time, bool, error) {
	// The order matters: a delivery leaves the in-flight mark only after its
	// journal row is written, so a later read sees what that one just missed.
	inFlight, last := client.paneTyping.read(pane)
	if inFlight {
		return client.nowUTC(), true, nil
	}
	client.outboxMu.Lock()
	store := client.outbox
	client.outboxMu.Unlock()
	if store == nil {
		return time.Time{}, false, errors.New("delivery journal unavailable")
	}
	found := !last.IsZero()
	prompted := func(ctx context.Context, pane string) (time.Time, bool, error) {
		return store.AttemptedDeliveryLastAt(ctx, pane, client.nowUTC())
	}
	for _, read := range []func(context.Context, string) (time.Time, bool, error){prompted, store.PaneTypedLastAt, store.RelayFirstDeliveredLastAt} {
		at, ok, err := read(ctx, pane)
		if err != nil {
			return time.Time{}, false, err
		}
		if ok && (!found || at.After(last)) {
			last, found = at, true
		}
	}
	return last, found, nil
}

// nodeTaskPaneSweeper is the node's one TaskPaneSweeper. The local pass and the
// hub's pane.sweep command share it: its deferred failure reps and idle times
// live on it, so both must reach this instance under taskPaneSweepMu.
func (client *HubClient) nodeTaskPaneSweeper() *fleet.TaskPaneSweeper {
	client.taskPaneSweeperOnce.Do(func() {
		client.taskPaneSweeper = &fleet.TaskPaneSweeper{
			Grace: client.taskPaneSweepGrace,
			Info:  slog.Info,
			// The at-end job dir delete waits for the relay rows it owes
			// (job_dir_end.go, hk 3704).
			RelayOwed: client.jobRelayOwed,
			// A consult report is not completed over a later prompt
			// (hk 10040).
			PaneDelivered: client.paneDeliveredLast,
			PaneHold:      client.paneTyping.hold,
			Exclusive: func() func() {
				client.nodeCommandMu.Lock()
				return client.nodeCommandMu.Unlock
			},
			// The hub alarms a host whose sweep leaves finished panes open
			// (hk 4904); the count travels on the heartbeat.
			EndedOpen: func(open int) {
				client.endedPanesOpen.Store(int64(open))
				client.endedPanesMeasured.Store(true)
			},
			// The worktree tail's flow enters the node's worktree_flow
			// mechanism (hk 5117): one item per worktree of an ended job.
			NoteWorktreeSeen: func(jobID string) {
				client.nodeLoopNoteMade(nodeWorktreeFlow, jobID)
			},
			NoteWorktreeRemoved: func(jobID string) {
				client.nodeLoopNoteDone(nodeWorktreeFlow, jobID)
			},
		}
	})
	return client.taskPaneSweeper
}

// endedPanesForHeartbeat is the sweep's last count of ended-job panes still
// open past paneSweepStaleAge, nil until a pass has measured one or while the
// hub has not advertised hubFeatureEndedPanes.
func (client *HubClient) endedPanesForHeartbeat() *int {
	peer := client.signalsPeer.Load()
	if peer == nil || !peer.acceptsEndedPanes.Load() || !client.endedPanesMeasured.Load() {
		return nil
	}
	open := int(client.endedPanesOpen.Load())
	return &open
}

// sweepTaskPanes runs one local pass over this node's jobs. It builds the fleet
// app afresh, as the node's job.done does, so a changed config or hk credential
// is picked up; the sweeper keeps the idle times between passes. The pass holds
// taskPaneSweepMu, which the hub's pane.sweep command also takes.
func (client *HubClient) sweepTaskPanes(ctx context.Context, sweeper *fleet.TaskPaneSweeper) {
	client.nodeLoopTick(nodeTaskPaneSweep)
	// The worktree tail runs inside this pass, so the pass ticks its flow
	// too: the sweep interval is the tail's liveness cadence, and the daily
	// revisit ticks it between removals as well.
	client.nodeLoopTick(nodeWorktreeFlow)
	client.taskPaneSweepMu.Lock()
	app, reason := client.taskPaneSweepApp(sweeper)
	var err error
	var stale []fleet.StalePane
	listed := false
	if reason == "" {
		if err = sweeper.Pass(ctx, app); err == nil {
			// The panes left without use are listed after the closes, on the
			// node's own pass only (internal/fleet/pane_stale_told.go).
			stale, listed = sweeper.TellStalePanes(ctx, app)
		}
	}
	client.taskPaneSweepMu.Unlock()
	if reason != "" {
		slog.Warn("task pane sweep skipped", "reason", reason)
		client.nodeLoopNoteError(nodeTaskPaneSweep)
		return
	}
	if err != nil {
		slog.Warn("task pane sweep failed", "reason", "jobs-unreadable")
		client.nodeLoopNoteError(nodeTaskPaneSweep)
	}
	if listed {
		client.writeStalePaneListing(ctx, stale)
	}
	// The long runs with nothing pushed are judged after the stale panes, on
	// the node's own pass only, and outside taskPaneSweepMu: it asks each
	// job's remote (internal/fleet/long_run_notice.go).
	if err == nil {
		sweeper.TellLongRuns(ctx, app, client.longRunNoticeSetting())
	}
	// Reports an ended job announced but never published are retried here, on
	// their own budget and outside taskPaneSweepMu: an upload that waits on hk
	// must not hold the hub's pane.sweep command (report_republish.go). The job
	// dir TTL runs on its own loop (runJobDirTTL), not here.
	if err := sweeper.RepublishReports(ctx, app); err != nil {
		slog.Warn("report republish failed", "reason", "jobs-unreadable")
		client.nodeLoopNoteError(nodeTaskPaneSweep)
	}
}

// taskPaneSweepApp builds the fleet app for one sweep and points the sweeper at
// the hk readers. It returns the reason the sweep cannot run, for its log line.
// The caller holds taskPaneSweepMu, because this writes the shared sweeper.
func (client *HubClient) taskPaneSweepApp(sweeper *fleet.TaskPaneSweeper) (*fleet.App, string) {
	app, err := fleet.New(slogWarnWriter{}, slogWarnWriter{})
	if err != nil {
		return nil, "app-unavailable"
	}
	app.Jobs = filepath.Join(client.jobsInboxRoot, "jobs")
	app.JobOwnerNode = client.machineID
	app.JobFenceCapability = client.noteJobFenceSupport
	app.HerdrSession = client.nodeSpawnSession()
	if app.JobStore, err = client.nodeJobStoreForCommand(); err != nil {
		return nil, "hk-unavailable"
	}
	sweeper.TaskState, sweeper.PR = client.nodeTaskState, client.nodePR
	if workRoot, err := client.nodeWorkRoot(); err == nil {
		// Only a worktree of a clone under this root is the node's to remove
		// (sweep_worktree.go); without the root nothing proves one is.
		sweeper.WorkRoot = workRoot
	}
	if sweeper.TaskState == nil || sweeper.PR == nil {
		env, err := client.nodeHandoffkeepEnv()
		if err == nil {
			if sweeper.TaskState == nil {
				sweeper.TaskState, err = fleet.NewTaskStateReader(env.URL, env.Token, env.CFID, env.CFSecret)
			}
			if err == nil && sweeper.PR == nil {
				sweeper.PR, err = fleet.NewPRReader(env.URL, env.Token, env.CFID, env.CFSecret)
			}
		}
		if err != nil {
			return nil, "hk-unavailable"
		}
	}
	if app.BenchStore == nil {
		if env, err := client.nodeHandoffkeepEnv(); err == nil {
			app.BenchStore, _ = fleet.NewBenchStore(env.URL, env.Token, env.CFID, env.CFSecret)
		}
	}
	return app, ""
}

// sweepJobDirs runs one job dir TTL pass. It builds the fleet app the pane
// sweep's app has — this node's own jobs root, herdr session and hk job
// store — but not the sweeper the TTL never reads. [reap] job_dir_ttl is
// checked on the loaded config first, so an unset key costs one config
// read an hour and no hk credential reads.
func (client *HubClient) sweepJobDirs(ctx context.Context, expiry *fleet.JobDirTTL) {
	client.nodeLoopTick(nodeJobDirTTL)
	app, err := fleet.New(slogWarnWriter{}, slogWarnWriter{})
	if err != nil {
		slog.Warn("job dir ttl skipped", "reason", "app-unavailable")
		client.nodeLoopNoteError(nodeJobDirTTL)
		return
	}
	if _, ok := fleet.ConfiguredJobDirTTL(app.Config); !ok {
		return
	}
	app.Jobs = filepath.Join(client.jobsInboxRoot, "jobs")
	app.JobOwnerNode = client.machineID
	app.JobFenceCapability = client.noteJobFenceSupport
	app.HerdrSession = client.nodeSpawnSession()
	if app.JobStore, err = client.nodeJobStoreForCommand(); err != nil {
		slog.Warn("job dir ttl skipped", "reason", "hk-unavailable")
		client.nodeLoopNoteError(nodeJobDirTTL)
		return
	}
	if listing := client.expireJobDirs(ctx, app, expiry); listing != nil {
		client.reportJobDirPass(ctx, app, expiry, *listing)
	}
}

// reportJobDirPass is what follows a TTL pass that ran. The pass has returned
// and holds none of its locks: its listing is written now, when one is due
// (node_job_dir_listing.go), and, in every hour, the owner lanes are told of
// the folders it kept for their work (fleet job_dir_kept_told.go).
func (client *HubClient) reportJobDirPass(ctx context.Context, app *fleet.App, expiry *fleet.JobDirTTL, listing fleet.JobDirListing) {
	client.writeJobDirListing(ctx, listing)
	expiry.TellKeptWork(ctx, app, listing)
}

// expireJobDirs runs the job dir TTL (docs/job-dir-ttl.md), deleting, only
// when the node's hosts config sets [reap] job_dir_ttl. Unset, it does
// nothing: a deploy changes no dir until the key is set. Each locked
// re-check and delete holds the node's command lock, as a sweep close does.
// It returns the listing of the pass it ran, nil when it ran none; the caller
// writes that listing (it writes no document itself).
func (client *HubClient) expireJobDirs(ctx context.Context, app *fleet.App, expiry *fleet.JobDirTTL) *fleet.JobDirListing {
	ttl, ok := fleet.ConfiguredJobDirTTL(app.Config)
	if !ok {
		return nil
	}
	expiry.TTL, expiry.Apply = ttl, true
	expiry.Exclusive = func() func() {
		client.nodeCommandMu.Lock()
		return client.nodeCommandMu.Unlock
	}
	var listing *fleet.JobDirListing
	expiry.Listing = func(l fleet.JobDirListing) { listing = &l }
	if _, err := expiry.Pass(ctx, app); err != nil {
		slog.Warn("job dir ttl failed", "reason", "jobs-unreadable")
		client.nodeLoopNoteError(nodeJobDirTTL)
		return nil
	}
	return listing
}

// longRunNoticeSetting is spawn.json's long_run_notice, read on each pass; nil,
// the defaults, when the file or the key is absent or the file cannot be read.
// It does not go through the spawn config loader, so a file that refuses spawns
// (enabled false) still turns the notice off.
func (client *HubClient) longRunNoticeSetting() json.RawMessage {
	info, err := os.Lstat(client.spawnConfigPath)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return nil
	}
	contents, err := os.ReadFile(client.spawnConfigPath)
	if err != nil {
		return nil
	}
	var config struct {
		LongRunNotice json.RawMessage `json:"long_run_notice"`
	}
	if json.NewDecoder(bytes.NewReader(contents)).Decode(&config) != nil {
		return nil
	}
	return config.LongRunNotice
}

// slogWarnWriter sends the fleet app's warning lines to the daemon's log.
type slogWarnWriter struct{}

var _ io.Writer = slogWarnWriter{}

func (slogWarnWriter) Write(p []byte) (int, error) {
	for _, line := range bytes.Split(bytes.TrimRight(p, "\n"), []byte("\n")) {
		slog.Warn("task pane sweep", "detail", string(line))
	}
	return len(p), nil
}
