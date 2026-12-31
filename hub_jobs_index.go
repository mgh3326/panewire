package panewire

// The inbox event index. Every hot path of the node daemon (the heartbeat's
// active-job scan, the relay outbox scan, the quota stop's pane lookup, the
// pane-to-herdr-session lookup) used to walk every job directory under
// <inbox>/jobs and re-read and re-parse every event file in it, on every call.
// With thousands of retained job directories that was the daemon's CPU.
//
// The index keeps what those scans derive from a job's events directory and
// refreshes it by the directory's own stat: a node's event files are written
// once, by create or rename, so a job's events can change only when its
// events directory's mtime changes. A pass therefore costs one stat per job
// directory plus a re-read of only the directories that changed; a job whose
// newest event is older than the active window is "dormant" and contributes no
// event to any scan, so its parsed events are dropped and only its stat is kept.
// The contract, refresh rule and bounds are in docs/job-event-index.md.

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	// hubIndexRacyWindow is how close to the read an events directory's mtime
	// may be before the read is not trusted to be final. A write that lands in
	// the same timestamp tick as the read leaves the mtime unchanged, so a read
	// that close to the mtime is repeated until the mtime is older than this
	// (the same rule git applies to "racily clean" index entries). It also
	// covers filesystems with whole-second mtimes.
	hubIndexRacyWindow = 2 * time.Second
	// hubIndexMaxRoots bounds the number of inbox roots indexed at once. A
	// daemon has one; the rest is test fixtures.
	hubIndexMaxRoots = 8
	// hubIndexByteBudget bounds the parsed event data one root's index keeps.
	// Data beyond it is served for the pass that read it and read again on the
	// next one, which is the pre-index cost for that data and nothing worse.
	hubIndexByteBudget = 48 << 20
	// hubIndexMaxLaneFiles bounds the lane-event directory listing kept.
	hubIndexMaxLaneFiles = 200_000
	// hubIndexMaxEventBytes is the largest event file the scanners read.
	hubIndexMaxEventBytes = laneEventFrameMax

	hubIndexJobOverhead   = 512
	hubIndexEventOverhead = 1024
	hubIndexLaneOverhead  = 320
)

// hubIndexedEvent is one parsed event file of a job: the record plus the two
// derived values the scanners key on.
type hubIndexedEvent struct {
	name      string
	modTime   time.Time
	infoOK    bool
	eventTime time.Time
	kind      string
	event     hubInboxEvent
}

// hubPaneBindingFact is a job event that binds a pane to a herdr session.
type hubPaneBindingFact struct {
	pane      string
	session   string
	createdAt string
	seq       int64
}

// paneBindingCandidate is one job's binding of a pane, with the facts that
// decide between competing bindings of the same pane.
type paneBindingCandidate struct {
	jobID     string
	session   string
	live      bool
	createdAt string
	seq       int64
}

// betterPaneBinding reports whether cand beats best for its pane: a live
// (un-ended) job over an ended one, otherwise the newer binding event.
func betterPaneBinding(cand, best paneBindingCandidate) bool {
	return (!best.live && cand.live) ||
		(best.live == cand.live && (cand.createdAt > best.createdAt || (cand.createdAt == best.createdAt && cand.seq > best.seq)))
}

// hubJobReduction is the time-independent result of folding a job's events in
// file order: the claim, the spawned pane and the newest event. The age checks
// that depend on the clock are applied per pass by scanned.
type hubJobReduction struct {
	active        HubActiveJob
	claimTime     time.Time
	lastEvent     time.Time
	lastEventKind string
	paneID        string
	// revivedCompletion is the completion timestamp for a run restored by a
	// completed-pane reprompt. It remains tied to that active run only.
	revivedCompletion time.Time
	// profile is the profile the job's newest run was spawned on, from its
	// job.spawned receipt; the pool cap counts the job under it (hk 3399).
	profile string
	// ended is the run an end event last cleared. A completed job whose pane the
	// sweep revives (fleet.CompletedPaneReviveReason, hk 5799) is live again on
	// that run, so the reprompt restores it.
	ended hubEndedRun
}

// hubEndedRun is the live run an end event cleared, kept so a revive can
// restore it.
type hubEndedRun struct {
	active            HubActiveJob
	claimTime         time.Time
	paneID            string
	profile           string
	kind              string
	reason            string
	completedAt       time.Time
	revivedCompletion time.Time
	superseded        bool
}

// hubIndexedJob is the retained view of one job's events directory. Once
// stored it is immutable: a refresh or a compaction replaces it.
type hubIndexedJob struct {
	id      string
	dir     os.FileInfo
	settled bool
	gen     uint64
	// compact marks a dormant job whose parsed events were dropped.
	compact   bool
	events    []hubIndexedEvent
	newest    time.Time
	reduction hubJobReduction
	// ended and bindings serve the pane-to-session lookup, which has no age
	// window and so keeps them for dormant jobs too.
	ended    bool
	bindings []hubPaneBindingFact
	cost     int64
}

type hubLaneFile struct {
	name    string
	modTime time.Time
	size    int64
	infoOK  bool
	parsed  bool
	ok      bool
	event   hubScannedRelayEvent
	cost    int64
	// info identifies the file the parsed event came from.
	info os.FileInfo
}

// hubBindingBytes is what retaining pane-binding facts costs: the facts and
// the strings they hold.
func hubBindingBytes(facts []hubPaneBindingFact) int64 {
	var bytes int64
	for i := range facts {
		bytes += 64 + int64(len(facts[i].pane)+len(facts[i].session)+len(facts[i].createdAt))
	}
	return bytes
}

// hubInboxIndex indexes one inbox root. All state is guarded by mu; the scans
// run under it, which also makes concurrent callers share one refresh.
type hubInboxIndex struct {
	mu      sync.Mutex
	jobsDir string
	laneDir string
	lastUse uint64
	// budget bounds jobBytes plus laneBytes.
	budget int64

	jobsInfo    os.FileInfo
	jobsSettled bool
	names       []string
	sweep       bool
	jobs        map[string]*hubIndexedJob
	jobBytes    int64
	gen         uint64

	laneInfo    os.FileInfo
	laneSettled bool
	lane        []hubLaneFile
	laneBytes   int64
}

var hubIndexRegistry struct {
	mu     sync.Mutex
	byRoot map[string]*hubInboxIndex
	tick   uint64
}

// hubIndexFor returns the index of an inbox root, creating it on first use.
func hubIndexFor(inboxRoot string) *hubInboxIndex {
	key := filepath.Clean(inboxRoot)
	registry := &hubIndexRegistry
	registry.mu.Lock()
	defer registry.mu.Unlock()
	registry.tick++
	if ix, ok := registry.byRoot[key]; ok {
		ix.lastUse = registry.tick
		return ix
	}
	if registry.byRoot == nil {
		registry.byRoot = make(map[string]*hubInboxIndex, hubIndexMaxRoots)
	}
	if len(registry.byRoot) >= hubIndexMaxRoots {
		var oldest string
		var oldestUse uint64
		for root, ix := range registry.byRoot {
			if oldest == "" || ix.lastUse < oldestUse {
				oldest, oldestUse = root, ix.lastUse
			}
		}
		delete(registry.byRoot, oldest)
	}
	ix := &hubInboxIndex{jobsDir: filepath.Join(key, "jobs"), laneDir: filepath.Join(key, "events-lane"), lastUse: registry.tick, jobs: map[string]*hubIndexedJob{}, budget: hubIndexByteBudget}
	registry.byRoot[key] = ix
	return ix
}

// hubDirUnchanged reports whether a directory is the one a read described: the same
// directory with the same mtime, and that read was not racy.
func hubDirUnchanged(prev, now os.FileInfo, settled bool) bool {
	return prev != nil && settled && os.SameFile(prev, now) && prev.ModTime().Equal(now.ModTime())
}

func hubDirSettled(started time.Time, info os.FileInfo) bool {
	return started.Sub(info.ModTime()) > hubIndexRacyWindow
}

// hubJobEventsLoad is what one read of a job's events directory yields.
type hubJobEventsLoad struct {
	events   []hubIndexedEvent
	ended    bool
	bindings []hubPaneBindingFact
	bytes    int64
	// incomplete marks a read that failed on an event file or its stat, so the
	// directory is read again next pass whatever its mtime says.
	incomplete bool
}

func hubBindingEventName(name string) bool {
	return strings.HasSuffix(name, "-job.spawned.json") ||
		strings.HasSuffix(name, "-job.claim.json") ||
		strings.HasSuffix(name, "-job.claimed.json") ||
		strings.HasSuffix(name, "-job.reclaim.json")
}

// loadHubJobEvents reads one events directory in file-name order. A file that
// cannot be read, is over the size cap, or is not JSON is skipped, exactly as
// the scans always skipped it.
func loadHubJobEvents(eventsDir string) (hubJobEventsLoad, bool) {
	entries, err := os.ReadDir(eventsDir)
	if err != nil {
		return hubJobEventsLoad{}, false
	}
	var load hubJobEventsLoad
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		// The end/restart markers come from the file name alone, as the
		// pane-binding lookup always read them, before the file is opened.
		switch {
		case strings.HasSuffix(name, "-job.completed.json") ||
			strings.HasSuffix(name, "-job.lost.json") ||
			strings.HasSuffix(name, "-job.revoked.json") ||
			strings.HasSuffix(name, "-job.handed_off.json") ||
			strings.HasSuffix(name, "-job.joined.json"):
			load.ended = true
		case strings.HasSuffix(name, "-job.spawned.json") ||
			strings.HasSuffix(name, "-job.claim.json") ||
			strings.HasSuffix(name, "-job.claimed.json") ||
			strings.HasSuffix(name, "-job.reclaim.json") ||
			strings.HasSuffix(name, "-job.reprompted.json"):
			load.ended = false
		}
		contents, err := os.ReadFile(filepath.Join(eventsDir, name))
		if err != nil {
			// Unlike a bad record, a failed read says nothing about the file:
			// the load is not final, so the next pass reads the directory again.
			load.incomplete = true
			continue
		}
		if hubBindingEventName(name) {
			// The binding lookup never had the event size cap.
			var binding struct {
				Seq       int64  `json:"seq"`
				CreatedAt string `json:"created_at"`
				Payload   struct {
					PaneID       string `json:"pane_id"`
					HerdrSession string `json:"herdr_session"`
				} `json:"payload"`
			}
			if json.Unmarshal(contents, &binding) == nil && binding.Payload.PaneID != "" && binding.Payload.HerdrSession != "" {
				load.bindings = append(load.bindings, hubPaneBindingFact{pane: binding.Payload.PaneID, session: binding.Payload.HerdrSession, createdAt: binding.CreatedAt, seq: binding.Seq})
			}
		}
		if len(contents) > hubIndexMaxEventBytes {
			continue
		}
		var event hubInboxEvent
		if json.Unmarshal(contents, &event) != nil {
			continue
		}
		var modTime time.Time
		info, infoErr := entry.Info()
		if infoErr == nil {
			modTime = info.ModTime()
		} else {
			load.incomplete = true
		}
		load.events = append(load.events, hubIndexedEvent{name: name, modTime: modTime, infoOK: infoErr == nil, eventTime: event.eventTimeAt(modTime, infoErr == nil), kind: event.eventKind(), event: event})
		load.bytes += int64(len(contents)) + hubIndexEventOverhead
	}
	return load, true
}

// quotaStopRetry matches another announcement for the stopped pane. A final
// loss has already closed the attempt (internal/fleet/watch_quota_stop.go).
func (ev *hubIndexedEvent) quotaStopRetry(paneID string) bool {
	if ev.kind != "job.lost" || ev.event.reason() != "quota_stop" || ev.event.Payload.Final {
		return false
	}
	pane := ev.event.paneID()
	return pane == "" || pane == paneID
}

// reduceHubJobEvents folds a job's events, in file order, into its claim,
// spawned pane and newest event.
func reduceHubJobEvents(jobID string, events []hubIndexedEvent) hubJobReduction {
	var r hubJobReduction
	for i := range events {
		ev := &events[i]
		// A stale-pane notice is the node's own note, not the job's activity
		// (internal/fleet/pane_stale_told.go).
		if ev.kind != fleet.StalePaneToldKind && !ev.eventTime.Before(r.lastEvent) {
			r.lastEvent = ev.eventTime
			r.lastEventKind = ev.kind
		}
		seq, seqOK := hubEventSequence(ev.name)
		switch ev.kind {
		case "job.claimed", "job.claim":
			r.revivedCompletion = time.Time{}
			epoch := ev.event.Epoch
			if epoch == 0 {
				epoch = 1
			}
			candidate := HubActiveJob{JobID: jobID, AgentLabel: ev.event.agentLabel(), LastEventSeq: seq, Epoch: epoch, OwnerLane: ev.event.ownerLane(), Tier: ev.event.tLevel(), Role: ev.event.role()}
			if !ev.eventTime.IsZero() {
				candidate.StartedAt = ev.eventTime.UTC().Format(time.RFC3339)
			}
			normalizeHubActiveJobMetadata(&candidate)
			if seqOK && validHubActiveJob(candidate) {
				r.active, r.claimTime = candidate, ev.eventTime
			}
			// A claim starts a new run: the prior run's placement is not its
			// profile until its own job.spawned names one.
			r.profile = ""
		case "job.spawned":
			// The spawn record is the only place the worker pane and the
			// placed profile are named.
			r.paneID = ev.event.paneID()
			r.profile = ev.event.profile()
		case "job.reprompted":
			if validHubActiveJob(r.active) || !validHubActiveJob(r.ended.active) {
				continue
			}
			claimed := r.ended.claimTime
			switch ev.event.reason() {
			case fleet.QuotaStopResumeReason:
				// The watcher took back its announcement on the same run.
				if r.ended.superseded || r.ended.kind != "job.lost" || r.ended.reason != "quota_stop" {
					continue
				}
				if pane := ev.event.paneID(); pane != "" && pane != r.ended.paneID {
					continue
				}
				// Preserve a prior completed-pane revival on this same run.
				r.revivedCompletion = r.ended.revivedCompletion
			case fleet.CompletedPaneReviveReason:
				if r.ended.kind == "job.completed" {
					r.revivedCompletion = r.ended.completedAt
				}
				// A busy completed pane can outlive the active window (hk 5799).
				if !ev.eventTime.IsZero() {
					claimed = ev.eventTime
				}
			default:
				continue
			}
			r.active, r.claimTime, r.paneID, r.profile = r.ended.active, claimed, r.ended.paneID, r.ended.profile
			r.ended = hubEndedRun{}
		default:
			end := hubJobEndKind(ev.kind)
			if !end && ev.kind != "job.joined" && ev.kind != "job.handed_off" {
				continue
			}
			if !validHubActiveJob(r.active) {
				// Watcher startup can fail after the announcement was written.
				// Its retry keeps the first loss and cannot undo a later end.
				if !ev.quotaStopRetry(r.ended.paneID) {
					r.ended.superseded = true
				}
				continue
			}
			// A join or hand-off leaves a live run in the active scan.
			if end {
				r.ended = hubEndedRun{
					active: r.active, claimTime: r.claimTime, paneID: r.paneID, profile: r.profile,
					kind: ev.kind, reason: ev.event.reason(), completedAt: ev.eventTime,
					revivedCompletion: r.revivedCompletion,
					superseded:        ev.event.Payload.Final,
				}
				r.revivedCompletion = time.Time{}
				r.active, r.claimTime, r.paneID = HubActiveJob{}, time.Time{}, ""
				r.profile = ""
			}
		}
	}
	return r
}

// revivedCompletionForJob reports a completion preserved by a completed-pane
// reprompt while that same run is still active.
func (ix *hubInboxIndex) revivedCompletionForJob(ctx context.Context, jobID string) (time.Time, bool, error) {
	var at time.Time
	found := false
	err := ix.visitJobs(ctx, true, func(job *hubIndexedJob) bool {
		if job.id != jobID || !validHubActiveJob(job.reduction.active) || job.reduction.revivedCompletion.IsZero() {
			return true
		}
		at = job.reduction.revivedCompletion
		found = true
		return false
	})
	return at, found, err
}

// completedJobsByPane returns the most recently completed run still associated
// with each pane. The stall safety net uses this only after a new order arrives
// after the completed turn; active jobs always take precedence.
func (ix *hubInboxIndex) completedJobsByPane(ctx context.Context) (map[string]HubActiveJob, error) {
	completed := make(map[string]HubActiveJob)
	completedAt := make(map[string]time.Time)
	err := ix.visitJobs(ctx, true, func(job *hubIndexedJob) bool {
		run := job.reduction.ended
		if run.kind != "job.completed" || run.paneID == "" || !validHubActiveJob(run.active) || !run.completedAt.After(completedAt[run.paneID]) {
			return true
		}
		active := run.active
		active.Pane = run.paneID
		active.Profile = run.profile
		active.LastEventKind = run.kind
		active.LastEventAt = run.completedAt.UTC().Format(time.RFC3339Nano)
		completed[run.paneID] = active
		completedAt[run.paneID] = run.completedAt
		return true
	})
	if err != nil {
		return nil, err
	}
	return completed, nil
}

// scanned applies the clock-dependent checks to a reduction: the claim must be
// inside the active window, and a job that never named a pane must have been
// heard from inside the stale window (#770).
func (r hubJobReduction) scanned(activeCutoff, staleCutoff time.Time) (hubScannedJob, bool) {
	if !validHubActiveJob(r.active) || r.claimTime.Before(activeCutoff) {
		return hubScannedJob{}, false
	}
	if r.paneID == "" && !r.lastEvent.IsZero() && r.lastEvent.Before(staleCutoff) {
		return hubScannedJob{}, false
	}
	active, ok := r.activeJob()
	if !ok {
		return hubScannedJob{}, false
	}
	return hubScannedJob{job: active, lastEvent: r.lastEvent, paneID: r.paneID}, true
}

// activeJob is the reduction as the active job its claim names, without the
// active-window gate: the caller holds another proof that the job still runs
// (hk, hk 4836).
func (r hubJobReduction) activeJob() (HubActiveJob, bool) {
	if !validHubActiveJob(r.active) {
		return HubActiveJob{}, false
	}
	active := r.active
	active.Pane = r.paneID
	active.Profile = r.profile
	active.LastEventKind = r.lastEventKind
	if !r.lastEvent.IsZero() {
		active.LastEventAt = r.lastEvent.UTC().Format(time.RFC3339)
	}
	normalizeHubActiveJobMetadata(&active)
	return active, true
}

func newHubIndexedJob(id string, dir os.FileInfo, settled bool, load hubJobEventsLoad) *hubIndexedJob {
	job := &hubIndexedJob{id: id, dir: dir, settled: settled, events: load.events, ended: load.ended, bindings: load.bindings, reduction: reduceHubJobEvents(id, load.events)}
	for i := range load.events {
		if load.events[i].kind != fleet.StalePaneToldKind && load.events[i].eventTime.After(job.newest) {
			job.newest = load.events[i].eventTime
		}
	}
	job.cost = hubIndexJobOverhead + load.bytes + hubBindingBytes(load.bindings)
	return job
}

// dormant reports whether no scan can take anything from the job: its newest
// event is older than the active window, so the claim is, and every event is.
func (job *hubIndexedJob) dormant(activeCutoff time.Time) bool {
	return job.newest.Before(activeCutoff)
}

// jobNamesLocked lists the job directories, in directory order, reusing the
// last listing while the jobs directory is unchanged.
func (ix *hubInboxIndex) jobNamesLocked() ([]string, error) {
	info, err := os.Stat(ix.jobsDir)
	if err != nil {
		ix.resetJobsLocked()
		return nil, err
	}
	if hubDirUnchanged(ix.jobsInfo, info, ix.jobsSettled) {
		return ix.names, nil
	}
	started := time.Now()
	entries, err := os.ReadDir(ix.jobsDir)
	if err != nil {
		ix.resetJobsLocked()
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() && hubJobIDPattern.MatchString(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	ix.jobsInfo, ix.names, ix.jobsSettled = info, names, hubDirSettled(started, info)
	// A job directory that went away changes the jobs directory, so a changed
	// listing is the one moment a retained record can have lost its job.
	ix.sweep = true
	return names, nil
}

func (ix *hubInboxIndex) resetJobsLocked() {
	ix.jobsInfo, ix.names, ix.jobsSettled = nil, nil, false
	clear(ix.jobs)
	ix.jobBytes = 0
}

func (ix *hubInboxIndex) dropJobLocked(id string) {
	if prev, ok := ix.jobs[id]; ok {
		ix.jobBytes -= prev.cost
		delete(ix.jobs, id)
	}
}

// storeJobLocked retains a job within the byte budget; over it the job is only
// served for this pass.
func (ix *hubInboxIndex) storeJobLocked(job *hubIndexedJob) {
	var prevCost int64
	if prev, ok := ix.jobs[job.id]; ok {
		prevCost = prev.cost
	}
	if ix.jobBytes+ix.laneBytes-prevCost+job.cost > ix.budget {
		ix.dropJobLocked(job.id)
		return
	}
	ix.jobBytes += job.cost - prevCost
	job.gen = ix.gen
	ix.jobs[job.id] = job
}

// refreshJobLocked returns the job's current record: the retained one when its
// events directory is unchanged, else a fresh read. needEvents forces a read
// of a compacted job. A job with no readable events directory has no record.
func (ix *hubInboxIndex) refreshJobLocked(id string, needEvents bool) *hubIndexedJob {
	eventsDir := filepath.Join(ix.jobsDir, id, "events")
	info, err := os.Stat(eventsDir)
	if err != nil {
		ix.dropJobLocked(id)
		return nil
	}
	if prev := ix.jobs[id]; prev != nil && (!prev.compact || !needEvents) && hubDirUnchanged(prev.dir, info, prev.settled) {
		prev.gen = ix.gen
		return prev
	}
	started := time.Now()
	load, ok := loadHubJobEvents(eventsDir)
	if !ok {
		ix.dropJobLocked(id)
		return nil
	}
	job := newHubIndexedJob(id, info, hubDirSettled(started, info) && !load.incomplete, load)
	ix.storeJobLocked(job)
	return job
}

// compactJobLocked drops a dormant job's parsed events, keeping what the
// pane lookup needs and the stat that detects a change.
func (ix *hubInboxIndex) compactJobLocked(job *hubIndexedJob) *hubIndexedJob {
	if ix.jobs[job.id] != job {
		return job
	}
	compact := &hubIndexedJob{id: job.id, dir: job.dir, settled: job.settled, compact: true, newest: job.newest, ended: job.ended, reduction: job.reduction, bindings: job.bindings}
	compact.cost = hubIndexJobOverhead + hubBindingBytes(job.bindings)
	ix.jobBytes += compact.cost - job.cost
	compact.gen = job.gen
	ix.jobs[job.id] = compact
	return compact
}

// visitJobs calls fn for each job directory, in directory order, with its
// current record. Dormant jobs, which no scan takes anything from, are visited
// only when includeDormant is set, and then without their events. fn runs
// under the index lock and must stay in memory. A nil ctx never cancels. The
// error is the jobs directory's read error or the context's.
func (ix *hubInboxIndex) visitJobs(ctx context.Context, includeDormant bool, fn func(*hubIndexedJob) bool) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	names, err := ix.jobNamesLocked()
	if err != nil {
		return err
	}
	activeCutoff := time.Now().Add(-hubJobActiveMaxAge())
	ix.gen++
	for _, id := range names {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		job := ix.refreshJobLocked(id, false)
		if job == nil {
			continue
		}
		if job.dormant(activeCutoff) {
			if !job.compact {
				job = ix.compactJobLocked(job)
			}
			if !includeDormant {
				continue
			}
		} else if job.compact {
			// The active window grew since the job was compacted.
			if job = ix.refreshJobLocked(id, true); job == nil {
				continue
			}
		}
		if !fn(job) {
			return nil
		}
	}
	if ix.sweep {
		for id, job := range ix.jobs {
			if job.gen != ix.gen {
				ix.jobBytes -= job.cost
				delete(ix.jobs, id)
			}
		}
		ix.sweep = false
	}
	return nil
}

// oldJobsByPane returns, per pane, the job that pane's newest live binding
// names, but only for panes whose job started before activeCutoff. It is the
// stall safety net's candidate lookup past the active window (hk 4836).
//
// A job is returned with its events loaded even when it is dormant, because
// the caller reads the claim and the spawn receipt; compaction keeps only a
// dormant job's bindings. A job inside the window is the normal active-job
// lookup's, and an ended job no longer holds its pane, so neither is returned.
func (ix *hubInboxIndex) oldJobsByPane(ctx context.Context, activeCutoff time.Time) map[string]HubActiveJob {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	names, err := ix.jobNamesLocked()
	if err != nil {
		return nil
	}
	ix.gen++
	best := make(map[string]paneBindingCandidate)
	for _, id := range names {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil
			}
		}
		job := ix.refreshJobLocked(id, false)
		if job == nil {
			continue
		}
		if job.dormant(activeCutoff) {
			if !job.compact {
				job = ix.compactJobLocked(job)
			}
		} else if job.compact {
			if job = ix.refreshJobLocked(id, true); job == nil {
				continue
			}
		}
		for i := range job.bindings {
			fact := job.bindings[i]
			cand := paneBindingCandidate{jobID: job.id, session: fact.session, live: !job.ended, createdAt: fact.createdAt, seq: fact.seq}
			if prev, ok := best[fact.pane]; ok && !betterPaneBinding(cand, prev) {
				continue
			}
			best[fact.pane] = cand
		}
	}
	out := make(map[string]HubActiveJob, len(best))
	for pane, cand := range best {
		job := ix.refreshJobLocked(cand.jobID, true)
		if job == nil || job.ended || !job.reduction.claimTime.Before(activeCutoff) {
			continue
		}
		active, ok := job.reduction.activeJob()
		if !ok || active.Pane != pane {
			continue
		}
		out[pane] = active
	}
	return out
}

// laneEvents is the lane-event scan over the index: the same files, filters and
// order as reading events-lane afresh, with files parsed once.
func (ix *hubInboxIndex) laneEvents(maxAge time.Duration) []hubScannedRelayEvent {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	files, ok := ix.laneFilesLocked()
	if !ok {
		return nil
	}
	var cutoff time.Time
	if maxAge > 0 {
		cutoff = time.Now().Add(-maxAge)
	}
	out := make([]hubScannedRelayEvent, 0, 8)
	for i := range files {
		file := &files[i]
		if !cutoff.IsZero() && (!file.infoOK || file.modTime.Before(cutoff)) {
			continue
		}
		event, ok := file.event, file.ok
		if !file.parsed {
			var cost int64
			var ioErr bool
			event, ok, cost, ioErr = readLaneEventFile(filepath.Join(ix.laneDir, file.name))
			if !ioErr && ix.laneInfo != nil && ix.jobBytes+ix.laneBytes+cost <= ix.budget {
				file.parsed, file.ok, file.event, file.cost = true, ok, event, cost
				ix.laneBytes += cost
			}
		}
		if ok {
			out = append(out, event)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].OwnerLane == out[j].OwnerLane {
			return out[i].EventID < out[j].EventID
		}
		return out[i].OwnerLane < out[j].OwnerLane
	})
	return out
}

// laneFilesLocked lists the lane-event files in name order. While the
// directory is unchanged the previous listing, with its parsed events, stands;
// after a change only new or modified files are parsed again.
func (ix *hubInboxIndex) laneFilesLocked() ([]hubLaneFile, bool) {
	info, err := os.Stat(ix.laneDir)
	if err != nil {
		ix.resetLaneLocked()
		return nil, false
	}
	if hubDirUnchanged(ix.laneInfo, info, ix.laneSettled) {
		return ix.lane, true
	}
	started := time.Now()
	entries, err := os.ReadDir(ix.laneDir)
	if err != nil {
		ix.resetLaneLocked()
		return nil, false
	}
	// A listing is carried over only from the same directory: a restored or
	// replaced events-lane may hold other files under the same names.
	var prev []hubLaneFile
	if ix.laneInfo != nil && os.SameFile(ix.laneInfo, info) {
		prev = ix.lane
	}
	files := make([]hubLaneFile, 0, len(entries))
	var bytes int64
	statFailed := false
	p := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		file := hubLaneFile{name: name}
		if fi, err := entry.Info(); err == nil {
			file.modTime, file.size, file.infoOK, file.info = fi.ModTime(), fi.Size(), true, fi
		} else {
			// A failed stat is retried: the listing is read again next pass.
			statFailed = true
		}
		for p < len(prev) && prev[p].name < name {
			p++
		}
		if p < len(prev) && prev[p].name == name && prev[p].parsed && file.infoOK && prev[p].infoOK && prev[p].modTime.Equal(file.modTime) && prev[p].size == file.size && os.SameFile(prev[p].info, file.info) {
			file = prev[p]
		}
		bytes += hubIndexLaneOverhead + file.cost
		files = append(files, file)
	}
	if len(files) > hubIndexMaxLaneFiles {
		// Too many to keep: serve this pass from the listing, keep nothing.
		ix.resetLaneLocked()
		return files, true
	}
	if ix.jobBytes+bytes > ix.budget {
		// Over budget: drop the parsed events, which are read again on demand.
		for i := range files {
			bytes -= files[i].cost
			files[i] = hubLaneFile{name: files[i].name, modTime: files[i].modTime, size: files[i].size, infoOK: files[i].infoOK, info: files[i].info}
		}
		if ix.jobBytes+bytes > ix.budget {
			ix.resetLaneLocked()
			return files, true
		}
	}
	ix.laneInfo, ix.laneSettled, ix.lane, ix.laneBytes = info, hubDirSettled(started, info) && !statFailed, files, bytes
	return files, true
}

func (ix *hubInboxIndex) resetLaneLocked() {
	ix.laneInfo, ix.laneSettled, ix.lane, ix.laneBytes = nil, false, nil, 0
}

// readLaneEventFile parses one lane-event file; ok is false for a file the scan
// skips. cost is what keeping the result retains. ioErr reports that the file
// could not be read at all, which is not a result.
func readLaneEventFile(path string) (hubScannedRelayEvent, bool, int64, bool) {
	contents, err := os.ReadFile(path)
	if err != nil {
		// An I/O failure says nothing about the record, so it is not kept: the
		// next pass reads the file again.
		return hubScannedRelayEvent{}, false, 0, true
	}
	if len(contents) > hubIndexMaxEventBytes {
		return hubScannedRelayEvent{}, false, hubIndexLaneOverhead, false
	}
	var event hubInboxEvent
	if json.Unmarshal(contents, &event) != nil || event.eventKind() != "lane.event" {
		return hubScannedRelayEvent{}, false, hubIndexLaneOverhead, false
	}
	lane, eventID, text := event.ownerLane(), event.eventID(), event.text()
	if !validInboxCause(event.Cause) || !validLaneReference(lane) || !validLaneEventID(eventID) || !validLaneEventText(text) || (!event.Ceiling && len(text) > laneEventTextLimitSink) {
		return hubScannedRelayEvent{}, false, hubIndexLaneOverhead, false
	}
	epoch := event.Epoch
	if epoch == 0 {
		epoch = 1
	}
	// An invalid notice is dropped, as the hub's lane decoder drops it (hk 5454).
	var notice *ownerInfoNotice
	if validOwnerInfoNotice(event.Notice) {
		notice = event.Notice
	}
	return hubScannedRelayEvent{DeliveryClass: event.DeliveryClass, NotifyType: event.notifyType(), Priority: event.orderPriority(), Cause: event.Cause, Notice: notice, Head: event.head(), PR: event.pr(), Kind: "lane.event", HubActiveJob: HubActiveJob{JobID: laneEventTransportID(lane, eventID), Epoch: epoch, OwnerLane: lane, Label: event.label(), Host: event.host()}, PaneID: event.paneID(), EventID: eventID, Text: text, Truncated: event.truncated(), Sink: !event.Ceiling}, true, hubIndexLaneOverhead + int64(len(contents)) + hubIndexEventOverhead, false
}
