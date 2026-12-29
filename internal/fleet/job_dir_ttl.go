package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/handoffkeep/client"

	"github.com/mgh3326/panewire/internal/fleetevent"
	"github.com/mgh3326/panewire/internal/textbound"
)

// The job dir TTL (hk 3624, docs/job-dir-ttl.md) deletes a job directory on
// this host once nothing can still need it: hk holds the job's end and every
// artifact the directory recorded, no pane of the job is left, and nothing
// has written to the directory for the TTL. mergewake's reap and the node's
// pane.capture read a missing job directory as "not a fleet job" and then
// never close its pane, so a directory whose pane may still exist is never
// deleted. Any read error or doubt keeps the directory.
//
// A pass is a dry run unless Apply is set, which only `panewire reap --apply
// --expire-job-dirs` and the node sweep loop under [reap] job_dir_ttl do.
// Only the node's loop uploads: before it judges such a dir again it sends hk
// the report and result files hk does not confirm (ArchiveUnconfirmed).

const (
	// DefaultJobDirTTL is the TTL `reap --expire-job-dirs` uses when
	// [reap] job_dir_ttl is unset.
	DefaultJobDirTTL = 72 * time.Hour
	// MinJobDirTTL is the shortest TTL a pass runs with. It stays above the
	// 24 h relay hold ceiling, so no held relay row outlives its job dir.
	MinJobDirTTL          = 24 * time.Hour
	maxArchivedDraftBytes = 32 << 20
	maxEventReceiptBytes  = 1 << 20
	// jobDirLock is the job's operation lock, the one `panewire done` holds
	// (lifecycle.go); the gate is decided again under it before a delete.
	jobDirLock    = ".panewire-operation.lock"
	jobEventsLock = ".wrk-events.lock"
	// jobDirTombstone starts the name a dir is renamed to right before it is
	// deleted: <root>/.expiring-<job>-<unixnano>. A leading dot is never a
	// valid job id, so nothing reads a tombstone as a job.
	jobDirTombstone = ".expiring-"
	// jobDirTombstoneIDBytes bounds the dir name inside a tombstone name, so
	// that the whole stays a file name. No job id reaches it.
	jobDirTombstoneIDBytes = 200
)

// ConfiguredJobDirTTL is [reap] job_dir_ttl; ok is false when it is unset.
// LoadConfig refuses a value jobDirTTLValue cannot read.
func ConfiguredJobDirTTL(c Config) (time.Duration, bool) {
	text, _ := c.Reap["job_dir_ttl"].(string)
	ttl := jobDirTTLValue(text)
	return ttl, ttl > 0
}

// jobDirTTLValue reads a job_dir_ttl value ("72h", "3d"); 0 when it does not
// parse or is under MinJobDirTTL.
func jobDirTTLValue(text string) time.Duration {
	d, err := duration(strings.TrimSpace(text))
	if err != nil || d < MinJobDirTTL {
		return 0
	}
	return d
}

// JobDirTTL is the job dir expiry pass over a.Jobs. The zero value with a
// TTL is a dry run.
type JobDirTTL struct {
	// TTL is how long nothing may have written to a dir; at least
	// MinJobDirTTL.
	TTL time.Duration
	// Apply deletes the dirs the gate lets go; false only lists them.
	Apply bool
	// ArchiveUnconfirmed uploads every report and result file hk does not
	// confirm, then judges the dir again. Only the node's TTL pass sets it,
	// and only an apply pass acts on it.
	ArchiveUnconfirmed bool
	// Only limits the pass to these job ids; empty means every dir.
	Only []string
	// Out receives one line per dir and the summary; nil discards them.
	Out io.Writer
	// Listing, when set, receives the listing of a pass that ran
	// (job_dir_listing.go), as the pass's last step. Nil for the CLI and the
	// at-end pass. It reads the pass's result only: no verdict or log line
	// depends on it.
	Listing func(JobDirListing)
	// Exclusive, when set, is held around each locked re-check and delete
	// (the node's one-acting-command lock) and returns its release.
	Exclusive func() func()
	// Every skips a pass that comes sooner than this after the last one;
	// zero runs every pass.
	Every time.Duration
	last  time.Time
	// refused holds the path and sha256 of each upload hk refused; they are
	// not sent again while the process runs.
	refused map[jobDirRefusal]bool
	// toldFailing is whether the current streak of failing TellKeptWork passes
	// has logged its warning (job_dir_kept_told.go).
	toldFailing bool
	// beforeRecheck runs between the scan and the locked re-check of a dir
	// the scan would delete; tests only.
	beforeRecheck func(job string)
	// beforeRename and afterRename run right before and right after the dir
	// is renamed to its tombstone; tests only.
	beforeRename func(job string)
	afterRename  func(job, tombstone string)
	// RelayOwed reports whether the node still owes the hub a relay row of
	// the job. When set, the TTL pass and the at-end pass both keep a dir it
	// owes. The at-end pass needs it set: nil keeps every at-end dir
	// (job_dir_end.go). The node sets it on both loops.
	RelayOwed func(ctx context.Context, job string) (bool, error)
	// atEnd marks the at-end pass: no age wait, and the job's own end and
	// its relay rows must be settled (hk 3704).
	atEnd bool
	// disposal is set only by `job-dirs dispose`
	// (job_dir_artifact_dispose.go): the reasons the gate passes over, and
	// what a delete is recorded as. Every other pass leaves it nil.
	disposal *jobDirDisposal
}

// JobDirTTLSummary counts one pass: dirs deleted (or, in a dry run, that
// would be), dirs kept, the bytes freed (or that would be), the dirs per
// reason and the files it uploaded that hk then confirmed.
type JobDirTTLSummary struct {
	Delete, Keep int
	Bytes        int64
	Reasons      map[string]int
	Archived     int
}

// jobDirVerdict is the gate's answer for one dir: delete or keep, why, and
// the dir's shape when it was read.
type jobDirVerdict struct {
	remove bool
	reason string
	shape  jobDirShape
	// shapeOK is whether shape was read in full; a listing row without it
	// has null bytes and newest.
	shapeOK bool
	// owner is the owner lane the job's own spawn receipt or submission named,
	// when the gate read one (the listing's owner column).
	owner string
	// artifacts is what the gate read to judge the dir's artifacts. It is set
	// once every earlier condition has passed, and nil before.
	artifacts *jobDirArtifactSet
	// waived lists the reasons a disposal passed over to reach remove, in gate
	// order; empty when the gate would delete the dir anyway.
	waived []string
}

// jobDirArtifactSet is what the gate holds when it reaches the artifact check:
// the job, its hk record (nil when hk holds none) and the report paths the job
// recorded.
type jobDirArtifactSet struct {
	job      Job
	rec      map[string]any
	recorded []any
}

// jobDirShape is the inventory a re-check compares to see that a dir did not
// change between the scan and the delete: its file count, bytes, newest
// activity mtime and the relative path of every entry, the operation lock
// left out. Event receipts and lock mtimes are metadata, not job activity.
type jobDirShape struct {
	files          int
	bytes          int64
	newest         time.Time
	paths          []string
	metadataEvents []string
	// sizes is the size of each entry of paths, -1 for a directory. Only a
	// disposal shows and compares them (sameInventory).
	sizes []int64
	// workCopy is an entry named .git, a directory or a regular file;
	// workFiles excludes a top-level header-only worktree patch. A symlink
	// is neither kind (job_dir_work_files.go).
	workCopy  bool
	workFiles []string
}

func (s jobDirShape) same(o jobDirShape) bool {
	return s.files == o.files && s.bytes == o.bytes && s.newest.Equal(o.newest) && slices.Equal(s.paths, o.paths) && slices.Equal(s.metadataEvents, o.metadataEvents)
}

// Pass decides every dir under a.Jobs, deletes those the gate lets go when
// Apply is set, and writes one line per dir and a summary to Out. Only an
// unreadable jobs root or a TTL under the floor is an error; a dir the gate
// cannot decide is kept.
func (p *JobDirTTL) Pass(ctx context.Context, a *App) (JobDirTTLSummary, error) {
	sum := JobDirTTLSummary{Reasons: map[string]int{}}
	if p.TTL < MinJobDirTTL {
		return sum, fail(exitConfig, "job dir TTL %s is under the %s floor", p.TTL, MinJobDirTTL)
	}
	now := a.Now()
	if p.Every > 0 && !p.last.IsZero() && now.Sub(p.last) < p.Every {
		return sum, nil
	}
	p.last = now
	entries, err := os.ReadDir(a.Jobs)
	if errors.Is(err, fs.ErrNotExist) {
		return sum, nil
	}
	if err != nil {
		return sum, err
	}
	root, err := filepath.EvalSymlinks(a.Jobs)
	if err != nil {
		return sum, err
	}
	out := p.Out
	if out == nil {
		out = io.Discard
	}
	panes := jobDirPanes{}
	keepReasons := map[string]int{}
	var uploads jobDirUploads
	var listing *jobDirListingBuilder
	if p.Listing != nil {
		listing = newJobDirListingBuilder()
	}
	for _, entry := range entries {
		if !entry.IsDir() && entry.Type()&fs.ModeSymlink == 0 {
			continue
		}
		id := entry.Name()
		if len(p.Only) > 0 && !slices.Contains(p.Only, id) {
			continue
		}
		var v jobDirVerdict
		if strings.HasPrefix(id, jobDirTombstone) {
			// A tombstone an earlier pass could not delete or rename back:
			// listed for the operator, never deleted or restored here.
			v.reason = "tombstone"
		} else {
			v = p.decide(ctx, a, root, id, panes)
		}
		if p.Apply && p.ArchiveUnconfirmed && jobDirArtifactReason(v.reason) {
			// The scan's pane list may be old by now: the dir is judged afresh
			// before anything of it leaves the host.
			v = p.decide(ctx, a, root, id, jobDirPanes{})
			if v.artifacts != nil && jobDirArtifactReason(v.reason) {
				changed, refused := p.archive(ctx, a, root, id, v, &uploads)
				if changed {
					v = p.decide(ctx, a, root, id, panes)
				}
				if refused && jobDirArtifactReason(v.reason) {
					v.reason = "report-refused"
				}
			}
		}
		if v.remove && p.Apply {
			v = p.expire(ctx, a, root, id, v)
		}
		action := "keep"
		if v.remove {
			action = "delete"
			sum.Delete++
			sum.Bytes += v.shape.bytes
		} else {
			sum.Keep++
			keepReasons[v.reason]++
			if listing != nil {
				listing.keep(root, filepath.Join(a.Jobs, id), id, v)
			}
		}
		sum.Reasons[v.reason]++
		fmt.Fprintf(out, "job=%s action=%s reason=%s bytes=%d\n", id, action, v.reason, v.shape.bytes)
	}
	fmt.Fprintf(out, "job-dir-ttl apply=%t ttl=%s delete=%d keep=%d bytes=%d reasons=%s\n", p.Apply, p.TTL, sum.Delete, sum.Keep, sum.Bytes, reasonCounts(sum.Reasons))
	// The node's loop discards out, so the keep reasons go to the log too
	// (hk 7214): a keep shows on every host without a dry run.
	sum.Archived = uploads.archived
	slog.Info("job dir ttl pass", "apply", p.Apply, "delete", sum.Delete, "keep", sum.Keep, "bytes", sum.Bytes, "keep_reasons", reasonCounts(keepReasons), "archived", sum.Archived)
	if listing != nil {
		p.Listing(listing.finish(now.UTC(), a.Jobs, p.TTL, sum, jobDirListingRowLimit))
	}
	return sum, nil
}

// reasonCounts renders reason counts as reason:n pairs in name order. decide
// returns only constant reasons, so the rendering is bounded.
func reasonCounts(counts map[string]int) string {
	var pairs []string
	for _, reason := range slices.Sorted(maps.Keys(counts)) {
		pairs = append(pairs, fmt.Sprintf("%s:%d", reason, counts[reason]))
	}
	return strings.Join(pairs, ",")
}

// decide runs the delete gate for the dir id under root. The first condition
// that fails names the reason to keep it. For a disposal, a reason it waives is
// noted in the verdict instead, and the gate goes on to every later condition.
func (p *JobDirTTL) decide(ctx context.Context, a *App, root, id string, panes jobDirPanes) jobDirVerdict {
	path := filepath.Join(a.Jobs, id)
	if reason := confineJobDir(root, path, id); reason != "" {
		return jobDirVerdict{reason: reason}
	}
	var waived []string
	waives := func(reason string) bool {
		if !p.disposal.passesOver(reason) {
			return false
		}
		if !slices.Contains(waived, reason) {
			waived = append(waived, reason)
		}
		return true
	}
	// A name that is no job id has no ledger, hk record or pane to look up.
	// A disposal may take one, never a dot name.
	named := validID(id)
	if !named && (strings.HasPrefix(id, ".") || !waives("invalid-id")) {
		return jobDirVerdict{reason: "invalid-id"}
	}
	shape, err := jobDirShapeOf(path)
	v := jobDirVerdict{shape: shape, shapeOK: err == nil}
	keep := func(reason string) jobDirVerdict {
		v.reason = reason
		return v
	}
	if err != nil {
		return keep("unreadable")
	}
	newest := shape.newest
	if !named {
		switch {
		case jobDirRecordMarks(path).keep:
			return keep("protected")
		case a.checkWatchLock(id, p.disposal == nil || p.Apply):
			return keep("watcher-active")
		case a.Now().Sub(newest) < p.TTL:
			return keep("too-young")
		}
		for _, reason := range jobDirWorkReasons(id, shape) {
			if !waives(reason) {
				return keep(reason)
			}
		}
		v.remove, v.reason, v.waived = true, "confirmed", waived
		return v
	}
	var j Job
	submitter, request := false, ""
	// hubSide marks a dir the hub's per-spawn app wrote for a job it
	// delegated: every event is a placement decision, the job never ran
	// here, so there is no pane to check and the hk record — or its
	// absence past the TTL — decides (hk 4670).
	hubSide := false
	// leftover is a dir with neither events/ nor a submission whose job
	// ledger is gone: it is kept unless hk holds a terminal record (hk 3685).
	leftover := false
	// unread is a ledger or submission a disposal passes over: the dir is then
	// judged as a leftover, keeping what its readable records still say.
	unread := false
	var marks jobDirMarks
	// recorded holds every report path the receipt, a completion or the
	// submission named, as recorded; jobDirReports confirms those in the dir.
	var recorded []any
	asLeftover := func() {
		leftover, unread = true, true
		marks = jobDirRecordMarks(path)
		// What can still be read counts: the events' reports and times, the
		// task, and the reports the submission's arguments name.
		j = Job{ID: id, Task: marks.task, Keep: marks.keep, Events: marks.events}
		recorded = append(recorded, marks.reports...)
	}
	if _, err = os.Lstat(filepath.Join(path, "events")); err == nil {
		if j, err = a.job(id); err != nil {
			switch {
			case hubPlacementOnly(j.Events):
				hubSide = true
			case waives("events-unreadable"):
				asLeftover()
			default:
				return keep("events-unreadable")
			}
		}
		v.owner = str(j.Receipt, "owner_lane")
		if !hubSide && !unread && p.failureNeedsLedger(a, j) {
			return keep("failure-refresh-pending")
		}
		archivedReceipts := validatedArchiveReportReceipts(ctx, path, id, j)
		// An archived receipt and a stale-pane notice are the node's own
		// records: neither is activity that makes the dir younger.
		ownRecords := slices.Collect(maps.Keys(archivedReceipts))
		for _, ev := range j.Events {
			if ev.Kind == StalePaneToldKind {
				ownRecords = append(ownRecords, ev.name)
			}
		}
		if len(ownRecords) > 0 {
			slices.Sort(ownRecords)
			shape, err = jobDirShapeOfIgnoringEvents(path, ownRecords)
			if err != nil {
				v.shapeOK = false
				return keep("unreadable")
			}
			v.shape = shape
			newest = shape.newest
		}
		recorded = append(recorded, ttlRecordedReports(j)...)
		if _, pending := pendingCreditRejection(j); pending {
			return keep("credit-publication-pending")
		}
		for _, ev := range j.Events {
			if !slices.Contains(ownRecords, ev.name) && ev.when.After(newest) {
				newest = ev.when
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return keep("unreadable")
	} else {
		// A submitter-side dir: the job ran on another node, so its events
		// and pane live there (finding 3 of hk 3526 unit 6).
		sub, s, err := readSubmissionSpawn(path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// Neither events/ nor a submission: the job's ledger is gone, not
			// the job. hk decides at the record check below.
			leftover = true
			j = Job{ID: id}
		case err != nil:
			if !waives("submission-unreadable") {
				return keep("submission-unreadable")
			}
			asLeftover()
		case s.Job != id:
			if !waives("submission-mismatch") {
				return keep("submission-mismatch")
			}
			asLeftover()
			j.Keep = j.Keep || s.Keep
		default:
			submitter, request = true, sub.RequestID
			v.owner = s.Owner
			j = Job{ID: id, Task: s.Task, Keep: s.Keep}
			recorded = append(recorded, s.Report)
			if s.ReportRelative != "" {
				// Relative to the jobs root of the node that ran it; the same
				// layout here names this dir. Joined as written, never through
				// filepath.Join: cleaning would turn link/../summary.md into
				// summary.md before jobDirReportFiles sees it. A value that is
				// absolute or not clean (a . or .. segment, a doubled or
				// trailing separator) is not clean once joined either, so it
				// keeps the dir there as report-path-unreadable, at its place
				// in the gate order.
				recorded = append(recorded, jobDirRelativeReport(a.Jobs, s.ReportRelative))
			}
		}
	}
	if j.Keep {
		return keep("protected")
	}
	if unread {
		if reason := a.jobDirUnreadHold(ctx, id, marks, panes); reason != "" {
			return keep(reason)
		}
	}
	if a.checkWatchLock(id, p.disposal == nil || p.Apply) {
		return keep("watcher-active")
	}
	// A retained hub-close intent still needs settlement (lease, final
	// job.lost), even with the node and watcher down (#662 review).
	// An unreadable ledger is left to the gates below.
	if open, _ := hubCloseOpenRead(a, id); open {
		return keep("hub-close-open")
	}
	// The at-end pass has no age wait: the job ended just now (hk 3704).
	if !p.atEnd && a.Now().Sub(newest) < p.TTL {
		return keep("too-young")
	}
	// A leftover has no receipt, so its pane is named only by the hk job
	// record (pane_id, label), when the record holds them (hk 3700). The record
	// is read first. A leftover whose record names no pane keeps the dir as
	// pane-unknown, because absence cannot be shown.
	var rec map[string]any
	var reason string
	if leftover {
		rec, reason = a.jobDirRecord(ctx, id, false, "")
		if reason == "hk-missing" && !unread {
			// hk holds no record for this dir: it was never a job.
			reason = "not-a-job"
		}
		if reason != "" && !waives(reason) {
			return keep(reason)
		}
		j.Pane, j.Label = str(rec, "pane_id"), str(rec, "label")
		// The job ran on this node, so its pane is in this node's herdr session.
		j.Receipt = map[string]any{"herdr_session": a.herdrSession()}
	}
	if !submitter && !hubSide {
		pane := panes.check(ctx, a, j)
		if pane == "pane-session-unknown" && waives(pane) {
			// The receipt names no session, so the named pane is looked for
			// in this host's: found there, it keeps the dir.
			here := j
			here.Receipt = map[string]any{"herdr_session": a.herdrSession()}
			pane = panes.check(ctx, a, here)
		}
		if pane != "" && !waives(pane) {
			return keep(pane)
		}
	}
	if !leftover {
		if hubSide {
			rec, reason = a.jobDirHubRecord(ctx, id)
		} else {
			rec, reason = a.jobDirRecord(ctx, id, submitter, request)
		}
		if reason != "" && !waives(reason) {
			return keep(reason)
		}
	}
	// hk holds no record. A submitted spawn still under way has none yet, so a
	// disposal passes that over only when the dir's receipt names a finished one.
	if p.disposal != nil && !hubSide && rec == nil {
		if reason = a.jobDirSpawnPending(ctx, path); reason != "" {
			return keep(reason)
		}
	}
	v.artifacts = &jobDirArtifactSet{job: j, rec: rec, recorded: recorded}
	for reason = range a.jobDirArtifactReasons(ctx, root, path, j, rec, recorded) {
		if !waives(reason) {
			return keep(reason)
		}
	}
	if p.atEnd {
		// hk 3704: the at-end delete also needs the job's end on record in
		// its own ledger, and a relay reader to prove the relay settled.
		if !j.Reaped {
			return keep("not-reaped")
		}
		if p.RelayOwed == nil {
			return keep("relay-unknown")
		}
	}
	if p.RelayOwed != nil {
		// hk 3704: no relay row of the job still owed to the hub, for the
		// TTL pass too. The relay's own window is what bounds the answer, so a
		// relay hold longer than the TTL floor cannot outlive the dir.
		owed, err := p.RelayOwed(ctx, id)
		if err != nil {
			return keep("relay-unreadable")
		}
		if owed {
			return keep("relay-owed")
		}
	}
	// (f), the last condition, so that a dir an earlier one keeps still shows
	// that reason and still has its files uploaded.
	for _, reason := range jobDirWorkReasons(id, v.shape) {
		if !waives(reason) {
			return keep(reason)
		}
	}
	v.remove, v.reason, v.waived = true, "confirmed", waived
	if submitter {
		v.reason = "submission-terminal"
		if rec == nil {
			v.reason = "submission-spawn-failed"
		}
	}
	if hubSide {
		v.reason = "hub-terminal"
		if rec == nil {
			v.reason = "hub-no-record"
		}
	}
	return v
}

// failureNeedsLedger is pendingFailureNeedsLedger, which also drops a saved
// attempt the ledger has moved past. A disposal's plan writes nothing, so it
// only reads; its locked re-check, like a pass, drops it.
func (p *JobDirTTL) failureNeedsLedger(a *App, j Job) bool {
	if p.disposal != nil && !p.Apply {
		needed, _ := pendingFailureLedger(a, j)
		return needed
	}
	return pendingFailureNeedsLedger(a, j)
}

// maxJobDirUploads caps the uploads of one pass. What is left waits for the
// next one.
const maxJobDirUploads = 200

// jobDirResultFiles are the result files of a job dir. A record result
// confirms them; without one, each needs its own document (jobDirResultKey).
var jobDirResultFiles = []string{"findings.json", "result.json"}

// jobDirResultKey is the hk document key of the result file name whose bytes
// have sha256 digest.
func jobDirResultKey(id, name, digest string) string {
	return "reports/" + id + "/files/" + name + "/sha256/" + digest + ".json"
}

// jobDirArtifactReason reports whether the gate kept a dir for a report or a
// result file hk does not confirm: what an upload can change.
func jobDirArtifactReason(reason string) bool {
	return reason == "report-unconfirmed" || reason == "report-sha-mismatch" || reason == "result-unconfirmed"
}

// jobDirUploads counts one pass's uploads: the files sent, and those a read of
// hk then confirmed.
type jobDirUploads struct{ sends, archived int }

// jobDirRefusal names the bytes hk refused to store: a path and its sha256.
type jobDirRefusal struct{ path, sha string }

// jobDirSend is what became of one upload.
type jobDirSend int

const (
	jobDirSendFailed jobDirSend = iota // not sent, or hk did not take it
	jobDirSent                         // hk accepted the put
	jobDirRefused                      // hk refused these bytes, now or before
)

// send runs put for the file at path with sha256 digest, unless hk already
// refused those bytes, the pass has no uploads left or still reports that the
// dir changed. A 4xx answer other than 408 and 429 is hk refusing the content:
// it is remembered and warned about once, without the content or hk's message.
// Every other failure is tried again in a later pass.
func (p *JobDirTTL) send(id, path, digest string, up *jobDirUploads, still func() bool, put func() error) jobDirSend {
	refusal := jobDirRefusal{path: path, sha: digest}
	if p.refused[refusal] {
		return jobDirRefused
	}
	if up.sends >= maxJobDirUploads || !still() {
		return jobDirSendFailed
	}
	up.sends++
	err := put()
	var answer *client.HTTPError
	if errors.As(err, &answer) && answer.Status >= 400 && answer.Status < 500 && answer.Status != http.StatusRequestTimeout && answer.Status != http.StatusTooManyRequests {
		if p.refused == nil {
			p.refused = map[jobDirRefusal]bool{}
		}
		p.refused[refusal] = true
		slog.Warn("job dir upload refused", "job", id, "file", filepath.Base(path), "status", answer.Status)
		return jobDirRefused
	}
	if err != nil {
		return jobDirSendFailed
	}
	return jobDirSent
}

// archive uploads, one at a time and by their exact bytes, every report and
// result file of the dir id that hk does not confirm; gate is the verdict that
// kept it for one of them, so every earlier condition passed. No lock is held
// while a file is read and sent. One file that fails leaves the others to go.
// changed reports an upload or a receipt, after which the dir is judged again;
// refused reports a file hk refused.
func (p *JobDirTTL) archive(ctx context.Context, a *App, root, id string, gate jobDirVerdict, up *jobDirUploads) (changed, refused bool) {
	in := *gate.artifacts
	reports, bad := jobDirReportFiles(root, filepath.Join(a.Jobs, id), id, in.recorded)
	if len(bad) > 0 {
		return false, false
	}
	// A job that came back to life writes into its dir. Every send looks first:
	// a dir that changed since the gate judged it waits for the next pass.
	still := func() bool {
		now, err := jobDirShapeOfIgnoringEvents(filepath.Join(root, id), gate.shape.metadataEvents)
		return err == nil && now.same(gate.shape)
	}
	// owed is the digest of a draft whose receipt is due. It is written last,
	// so that the dir is not changed by the step while files are being sent.
	owed := ""
	for _, path := range reports {
		if ctx.Err() != nil {
			return changed, refused
		}
		sent, no, receipt := p.archiveReport(ctx, a, root, id, in.job, path, up, still)
		changed, refused = changed || sent, refused || no
		if receipt != "" {
			owed = receipt
		}
	}
	if !jobRecordHasResult(in.rec) {
		for _, name := range jobDirResultFiles {
			if ctx.Err() != nil {
				return changed, refused
			}
			sent, no := p.archiveResult(ctx, id, in.job.Task, name, filepath.Join(root, id, name), up, still)
			changed, refused = changed || sent, refused || no
		}
	}
	if owed != "" && p.receiptDraft(ctx, a, root, id, filepath.Join(root, id, "report.draft.md"), owed) {
		changed = true
	}
	return changed, refused
}

// archiveReport publishes the report at path as `done` does, when hk does not
// confirm it. A top-level report.draft.md of a job with events that no
// completion announced also needs a publication receipt: receipt is its digest
// once a read of hk holds its bytes at the content-addressed key.
func (p *JobDirTTL) archiveReport(ctx context.Context, a *App, root, id string, j Job, path string, up *jobDirUploads, still func() bool) (changed, refused bool, receipt string) {
	_, digest, err := hashFile(path)
	if err != nil {
		return false, false, ""
	}
	key := reportDocumentKey(id, digest)
	needsReceipt := path == filepath.Join(root, id, "report.draft.md") && len(j.Events) > 0 && !announcedReportHasSHA(j.Events, digest) && publishedDocument(j.Events, digest) == ""
	var why string
	if needsReceipt {
		// The receipt names the content-addressed key, so only it counts.
		_, why = reportDocumentConfirmed(ctx, key, id, digest)
	} else {
		why = reportConfirmedForPath(ctx, id, path, digest)
	}
	switch {
	case why == "":
	case why == "report-unconfirmed" || why == "report-sha-mismatch" && staleLegacyReportForArchive(ctx, id, path, digest):
		body, err := readArchiveDraft(path, digest)
		// A document body is JSON text, so bytes that are not UTF-8 would be
		// stored altered. Past the inline bound they go as an attachment.
		if err != nil || !utf8.Valid(body) && len(body) <= reportDocumentMaxBytes {
			return false, false, ""
		}
		switch p.send(id, path, digest, up, still, func() error {
			_, err := a.publishReport(ctx, j, path, body, digest)
			return err
		}) {
		case jobDirRefused:
			return false, true, ""
		case jobDirSendFailed:
			return false, false, ""
		}
		changed = true
		if confirmed, _ := reportDocumentConfirmed(ctx, key, id, digest); !confirmed || !jobDirFileHolds(path, digest) {
			return changed, false, ""
		}
		up.archived++
	default:
		return false, false, ""
	}
	if needsReceipt {
		receipt = digest
	}
	return changed, false, receipt
}

// archiveResult uploads a result file of a job whose record holds no result. It
// writes only a key hk has no document at: one holding other bytes is left.
func (p *JobDirTTL) archiveResult(ctx context.Context, id, task, name, path string, up *jobDirUploads, still func() bool) (changed, refused bool) {
	_, digest, err := hashFile(path)
	if err != nil {
		return false, false
	}
	key := jobDirResultKey(id, name, digest)
	const missing = "missing"
	if _, why := hkDocumentSHA(ctx, key, missing); why != missing {
		return false, false
	}
	body, err := readArchiveDraft(path, digest)
	if err != nil || !utf8.Valid(body) {
		return false, false
	}
	// The job and task are set as publishReport sets them.
	doc := client.Document{Key: key, Kind: "report", Job: id, Body: string(body), OriginClass: "job"}
	if taskID, err := hkTaskID(task); err == nil {
		doc.TaskID = &taskID
	}
	switch p.send(id, path, digest, up, still, func() error { return hkPutDocument(ctx, doc) }) {
	case jobDirRefused:
		return false, true
	case jobDirSendFailed:
		return false, false
	}
	if jobDirResultReason(ctx, id, name, path) == "" {
		up.archived++
	}
	return true, false
}

// receiptDraft writes an archived draft's publication receipt under the job's
// operation lock, once the gate still reaches the artifacts, the draft still
// holds digest, no completion or receipt names it and hk holds its bytes.
func (p *JobDirTTL) receiptDraft(ctx context.Context, a *App, root, id, path, digest string) bool {
	// Never open the lock through a dir swapped for a symlink.
	if confineJobDir(root, filepath.Join(a.Jobs, id), id) != "" {
		return false
	}
	unlock, err := TryLockJobOperation(filepath.Join(a.Jobs, id))
	if err != nil {
		return false
	}
	defer unlock()
	if p.decide(ctx, a, root, id, jobDirPanes{}).artifacts == nil {
		return false
	}
	job, err := a.job(id)
	if err != nil || announcedReportHasSHA(job.Events, digest) || publishedDocument(job.Events, digest) != "" {
		return false
	}
	if _, err := readArchiveDraft(path, digest); err != nil {
		return false
	}
	key := reportDocumentKey(id, digest)
	if confirmed, _ := reportDocumentConfirmed(ctx, key, id, digest); !confirmed {
		return false
	}
	return a.event(ctx, id, eventReportPublished, map[string]any{"report_sha256": digest, "document": key, "archived": true}) == nil
}

// jobDirFileHolds reports whether the file at path still has sha256 digest.
func jobDirFileHolds(path, digest string) bool {
	_, got, err := hashFile(path)
	return err == nil && got == digest
}

// readArchiveDraft reads a file the archive step sends: a regular file, no
// symlink anywhere in its path, at most maxArchivedDraftBytes, still with
// sha256 digest.
func readArchiveDraft(path, digest string) ([]byte, error) {
	if err := noSymlinks(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxArchivedDraftBytes {
		return nil, errors.New("archive draft is not a bounded regular file")
	}
	body, err := io.ReadAll(io.LimitReader(f, maxArchivedDraftBytes+1))
	if err != nil || int64(len(body)) > maxArchivedDraftBytes || reportDigest(body) != digest {
		return nil, errors.New("archive draft changed while reading")
	}
	return body, nil
}

func announcedReportHasSHA(events []Event, sha string) bool {
	for _, report := range announcedReports(events) {
		if report.sha == sha {
			return true
		}
	}
	return false
}

func ttlRecordedReports(job Job) []any {
	var recorded []any
	cwd := ""
	for _, ev := range sequenceGroups(job.Events) {
		if ev.Kind == "job.spawned" {
			cwd = str(ev.Payload, "cwd")
		}
		if value, ok := ev.Payload["report"]; ok {
			path, ok := value.(string)
			if ok && path != "" && !filepath.IsAbs(path) {
				if cwd != "" {
					// Keep the recorded components intact until jobDirReportFiles
					// validates them. filepath.Join would erase a .. after a
					// symlink, changing which file the historical path names.
					cwd = filepath.Clean(cwd)
					if cwd != string(filepath.Separator) {
						cwd += string(filepath.Separator)
					}
					path = cwd + path
				}
				recorded = append(recorded, path)
			} else {
				recorded = append(recorded, value)
			}
		}
	}
	return recorded
}

// expire takes the job's operation lock, decides the gate again and deletes
// the dir only when it still passes and did not change since the scan: it
// renames the dir to a tombstone, checks the tombstone holds what the dir
// held, and only then removes it; a changed tombstone is renamed back.
func (p *JobDirTTL) expire(ctx context.Context, a *App, root, id string, scan jobDirVerdict) jobDirVerdict {
	if p.beforeRecheck != nil {
		p.beforeRecheck(id)
	}
	if p.Exclusive != nil {
		defer p.Exclusive()()
	}
	kept := func(reason string) jobDirVerdict {
		scan.remove, scan.reason = false, reason
		return scan
	}
	path := filepath.Join(a.Jobs, id)
	// Never open the lock through a dir swapped for a symlink.
	if reason := confineJobDir(root, path, id); reason != "" {
		return kept(reason)
	}
	dir := filepath.Join(root, id)
	lock, err := secureOpen(filepath.Join(dir, jobDirLock), true, a.warn)
	if err != nil {
		return kept("lock-unavailable")
	}
	defer lock.Close()
	if !tryLock(lock) {
		return kept("locked")
	}
	again := p.decide(ctx, a, root, id, jobDirPanes{})
	if !again.remove {
		return again
	}
	// The gate's herdr and hk reads are all done. An inventory taken now
	// sees a write that landed while they ran; the one decide took came
	// before them.
	before, err := jobDirShapeOfIgnoringEvents(dir, again.shape.metadataEvents)
	if err != nil {
		return kept("unreadable")
	}
	if !p.sameInventory(id, before, scan.shape) {
		return kept("changed-during-pass")
	}
	if reason := confineJobDir(root, path, id); reason != "" {
		return kept(reason)
	}
	// The dir leaves the job namespace in one atomic rename to a tombstone
	// in the same root. A writer that wrote before it shows in the
	// tombstone's inventory. One that runs MkdirAll under the job's name
	// after it makes a fresh dir there, which this pass does not delete: a
	// later pass judges it like any other dir. If the tombstone changed, any
	// dir under the job's name, empty or not, makes the rename back fail
	// (os.Rename refuses an existing directory target) and the tombstone
	// stays. A writer holding an fd opened before the rename can still
	// write unseen (docs/job-dir-ttl.md).
	tomb := filepath.Join(root, fmt.Sprintf("%s%s-%d", jobDirTombstone, textbound.PrefixWithin(id, jobDirTombstoneIDBytes), a.Now().UnixNano()))
	if _, err = os.Lstat(tomb); !errors.Is(err, fs.ErrNotExist) {
		return kept("tombstone-busy")
	}
	if p.beforeRename != nil {
		p.beforeRename(id)
	}
	if err = os.Rename(dir, tomb); err != nil {
		return kept("delete-failed")
	}
	if p.afterRename != nil {
		p.afterRename(id, tomb)
	}
	if after, err := jobDirShapeOfIgnoringEvents(tomb, again.shape.metadataEvents); err != nil || !p.sameInventory(id, after, before) {
		if err = os.Rename(tomb, dir); err != nil {
			// Never deleted, never retried: the next pass lists it as a
			// tombstone for the operator.
			slog.Error("job dir tombstone left", "job", id, "tombstone", filepath.Base(tomb))
			a.fleetEventWriter().EmitEvent(fleetevent.Event{Kind: "job_dir_expired", Job: id, Outcome: "tombstone_left", Reason: "rename-back-failed", Detail: "tombstone=" + filepath.Base(tomb)})
			return kept("tombstone-left")
		}
		return kept("changed-during-pass")
	}
	// RemoveAll unlinks a symlink found inside the dir; it never follows one.
	if err = os.RemoveAll(tomb); err != nil {
		slog.Error("job dir expiry failed", "job", id, "reason", again.reason, "tombstone", filepath.Base(tomb))
		a.fleetEventWriter().EmitEvent(fleetevent.Event{Kind: "job_dir_expired", Job: id, Outcome: "tombstone_left", Reason: "delete-failed", Detail: "tombstone=" + filepath.Base(tomb)})
		return kept("delete-failed")
	}
	reason, detail := again.reason, fmt.Sprintf("bytes=%d", again.shape.bytes)
	logged := []any{"job", id, "bytes", again.shape.bytes}
	if d := p.disposal; d != nil {
		reason = "disposed"
		detail += " lane=" + d.lane + " plan=" + d.plan
		logged = append(logged, "lane", d.lane, "plan", d.plan)
	}
	slog.Info("job dir expired", append(logged, "reason", reason)...)
	// The record goes to the state dir, never into the dir just deleted.
	a.fleetEventWriter().EmitEvent(fleetevent.Event{Kind: "job_dir_expired", Job: id, Outcome: "deleted", Reason: reason, Detail: detail})
	return again
}

// sameInventory is the re-check's comparison. A disposal also compares each
// path's size, because its plan showed them.
func (p *JobDirTTL) sameInventory(id string, x, y jobDirShape) bool {
	// A header can become a diff or unreadable without changing size or mtime.
	if !p.disposal.passesOver("work-files") && x.hasWorkFiles(id) != y.hasWorkFiles(id) {
		return false
	}
	return x.same(y) && (p.disposal == nil || slices.Equal(x.sizes, y.sizes))
}

// confineJobDir names why the jobs-root entry path (named id) must not be
// touched: its real path leaves the root (outside-root), or it is a symlink
// or not the directory root/id itself (symlink). "" for a plain directory
// directly under the root.
func confineJobDir(root, path, id string) string {
	info, err := os.Lstat(path)
	if err != nil {
		return "unreadable"
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		if info.Mode()&fs.ModeSymlink != 0 {
			return "symlink"
		}
		return "unreadable"
	}
	if !within(root, real) {
		return "outside-root"
	}
	if info.Mode()&fs.ModeSymlink != 0 || !info.IsDir() || real != filepath.Join(root, id) {
		return "symlink"
	}
	return ""
}

// jobDirShapeOf walks dir without following a symlink.
func jobDirShapeOf(dir string) (jobDirShape, error) {
	return jobDirShapeOfIgnoringEvents(dir, nil)
}

func jobDirShapeOfIgnoringEvents(dir string, metadataEvents []string) (jobDirShape, error) {
	var s jobDirShape
	ignored := make(map[string]bool, len(metadataEvents))
	for _, name := range metadataEvents {
		ignored[name] = true
	}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == dir || filepath.Dir(path) == dir && entry.Name() == jobDirLock {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		eventsDir := path == filepath.Join(dir, "events") && entry.IsDir()
		eventsLock := filepath.Dir(path) == dir && entry.Name() == jobEventsLock
		metadataEvent := filepath.Base(filepath.Dir(path)) == "events" && filepath.Dir(filepath.Dir(path)) == dir && ignored[entry.Name()]
		if metadataEvent {
			s.metadataEvents = append(s.metadataEvents, entry.Name())
		}
		if !eventsDir && !eventsLock && !metadataEvent && info.ModTime().After(s.newest) {
			s.newest = info.ModTime()
		}
		size := int64(-1)
		if !entry.IsDir() {
			size = info.Size()
			s.files++
			s.bytes += size
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		s.paths = append(s.paths, filepath.ToSlash(rel))
		s.sizes = append(s.sizes, size)
		// info is the entry itself, so a symlink is neither kind. The name .git
		// is read without case, as git on a case-insensitive volume reads it.
		if strings.EqualFold(entry.Name(), ".git") && (info.IsDir() || info.Mode().IsRegular()) {
			s.workCopy = true
		}
		if info.Mode().IsRegular() && jobDirWorkFile(entry.Name()) {
			if rel == AbandonedWorktreeFile && headerOnlyWorktreePatch(path, info) {
				return nil
			}
			s.workFiles = append(s.workFiles, filepath.ToSlash(rel))
		}
		return nil
	})
	return s, err
}

func validEventFileName(name, kind string) bool {
	suffix := "-" + kind + ".json"
	if !strings.HasSuffix(name, suffix) {
		return false
	}
	sequence := strings.TrimSuffix(name, suffix)
	return sequence != "" && strings.Trim(sequence, "0123456789") == ""
}

func validatedArchiveReportReceipts(ctx context.Context, dir, id string, job Job) map[string]bool {
	valid := map[string]bool{}
	path := filepath.Join(dir, "report.draft.md")
	_, local, err := hashFile(path)
	if err != nil {
		return valid
	}
	for _, ev := range job.Events {
		if ev.Kind != eventReportPublished || !validEventFileName(ev.name, eventReportPublished) || !boolean(ev.Payload, "archived", false) {
			continue
		}
		sha, document := str(ev.Payload, "report_sha256"), str(ev.Payload, "document")
		if sha != local || document != reportDocumentKey(id, sha) || announcedReportHasSHA(job.Events, sha) || publishedDocument(job.Events, sha) != document {
			continue
		}
		if confirmed, _ := reportDocumentConfirmed(ctx, document, id, sha); confirmed {
			valid[ev.name] = true
		}
	}
	return valid
}

// submissionRetiredFlags are spawn flags a stored submission.json may record
// that the live spawn parser no longer accepts. A receipt is a frozen record
// written by the panewire of its day, so the gate parses it with these
// accepted as one-value no-ops: the gate names the submitted job and its
// report paths, it does not spawn. mergewake's reviewer submitter dirs record
// builder-family this way, and a consult receipt routing-role (hk 4627). A
// flag the parser has never known stays an error, so a receipt the gate
// cannot trust is still unreadable.
var submissionRetiredFlags = []string{"builder-family", "routing-role"}

// readSubmissionSpawn reads a submitter-side dir's submission.json and the
// spawn its arguments name, with the spawn flags retired since the receipt
// was written accepted and dropped. A missing receipt is fs.ErrNotExist.
func readSubmissionSpawn(dir string) (Submission, Spawn, error) {
	path := filepath.Join(dir, "submission.json")
	info, err := os.Lstat(path)
	if err != nil {
		return Submission{}, Spawn{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return Submission{}, Spawn{}, errors.New("submission receipt is not a regular file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Submission{}, Spawn{}, err
	}
	var sub Submission
	if err = json.Unmarshal(raw, &sub); err != nil {
		return Submission{}, Spawn{}, err
	}
	s, err := parseSpawnIgnoring(sub.Args, submissionRetiredFlags)
	return sub, s, err
}

// jobDirPanes caches herdr's pane inventory per session for one scan.
type jobDirPanes map[string]jobDirInventory

// jobDirInventory is one session's `herdr pane list`, which names plain
// shells as well as agents, and its `herdr agent list`.
type jobDirInventory struct {
	panes  []Pane
	agents []Agent
	err    error
}

// check names why j's pane may still exist: the job recorded neither a pane
// nor a label (pane-unknown), its receipt names no herdr session
// (pane-session-unknown, a receipt from before the session was recorded),
// herdr cannot be read (pane-unreadable), or the pane inventory or agent
// list of the recorded session names the recorded pane id or label
// (pane-live). The agent list alone never proves a pane gone: a shell pane
// whose agent exited is only in the pane list.
func (panes jobDirPanes) check(ctx context.Context, a *App, j Job) string {
	if j.Pane == "" && j.Label == "" {
		return "pane-unknown"
	}
	session := str(j.Receipt, "herdr_session")
	if session == "" {
		return "pane-session-unknown"
	}
	list, ok := panes[session]
	if !ok {
		route := a.laneRoute(j)
		if list.panes, list.err = route.panes(ctx); list.err == nil {
			list.agents, list.err = route.agents(ctx)
		}
		panes[session] = list
	}
	if list.err != nil {
		return "pane-unreadable"
	}
	for _, pane := range list.panes {
		if j.Pane != "" && pane.Pane == j.Pane || j.Label != "" && (pane.Label == j.Label || pane.Name == j.Label) {
			return "pane-live"
		}
	}
	for _, ag := range list.agents {
		if j.Pane != "" && ag.Pane == j.Pane || j.Label != "" && ag.Name == j.Label {
			return "pane-live"
		}
	}
	return ""
}

// spawnStatusReader is a hub transport that can read one spawn operation's
// status (hubHTTP.SpawnStatus).
type spawnStatusReader interface {
	SpawnStatus(ctx context.Context, id string) (string, error)
}

// jobDirRecord reads the hk job record and names why it does not let the
// dir go: unreadable, missing, or not completed or lost (escalated stays).
// A submitter-side dir whose job hk never held may still go when the hub
// spawn operation failed; the record is then nil.
func (a *App) jobDirRecord(ctx context.Context, id string, submitter bool, request string) (map[string]any, string) {
	store, err := a.jobStore()
	if err != nil {
		return nil, "hk-unreadable"
	}
	rec, err := store.Get(ctx, id)
	if errors.Is(err, errJobNotFound) {
		if !submitter {
			return nil, "hk-missing"
		}
		status, err := a.spawnStatus(ctx, request)
		if err != nil {
			return nil, "spawn-status-unreadable"
		}
		if !spawnNeverLanded(status) {
			return nil, "hk-missing"
		}
		return nil, ""
	}
	if err != nil || rec == nil {
		return nil, "hk-unreadable"
	}
	if got := str(rec, "job_id"); got != "" && got != id {
		return nil, "hk-unreadable"
	}
	if state := str(rec, "state"); state != "completed" && state != "lost" {
		return nil, "hk-not-terminal"
	}
	return rec, ""
}

// hubPlacementOnly reports whether every event in a job dir is a
// job.placement decision — the only kind the hub's per-spawn app records
// for a job it delegates, so such a dir never held a claim, receipt or
// pane on this host. At least one event is required: an empty events dir
// is no evidence of a placement.
func hubPlacementOnly(evs []Event) bool {
	if len(evs) == 0 {
		return false
	}
	for _, ev := range evs {
		if ev.Kind != "job.placement" {
			return false
		}
	}
	return true
}

// jobDirHubRecord reads the hk job record for a hub-side placement dir. The
// job ran on another host, so its end states are the job's terminal ones
// plus the spawn outcomes failed and refused. hk holding no record at all
// is no objection: the dir is already past the TTL, so the placement never
// became a claimed job anything could still need.
func (a *App) jobDirHubRecord(ctx context.Context, id string) (map[string]any, string) {
	store, err := a.jobStore()
	if err != nil {
		return nil, "hk-unreadable"
	}
	rec, err := store.Get(ctx, id)
	if errors.Is(err, errJobNotFound) {
		return nil, ""
	}
	if err != nil || rec == nil {
		return nil, "hk-unreadable"
	}
	if got := str(rec, "job_id"); got != "" && got != id {
		return nil, "hk-unreadable"
	}
	switch str(rec, "state") {
	case "completed", "lost", "failed", "refused":
		return rec, ""
	}
	return nil, "hk-not-terminal"
}

func (a *App) spawnStatus(ctx context.Context, request string) (string, error) {
	if request == "" {
		return "", errors.New("submission names no request")
	}
	hub, err := a.hub()
	if err != nil {
		return "", err
	}
	reader, ok := hub.(spawnStatusReader)
	if !ok {
		return "", errors.New("hub transport cannot read a spawn status")
	}
	return reader.SpawnStatus(ctx, request)
}

// jobDirArtifacts names the first artifact in dir (root/<job>) hk does not
// confirm; recorded are the report paths the job recorded. A leftover
// pane-screen.txt is not confirmed here: it is an ordinary file of the dir.
func (a *App) jobDirArtifacts(ctx context.Context, root, dir string, j Job, rec map[string]any, recorded []any) string {
	return firstReason(a.jobDirArtifactReasons(ctx, root, dir, j, rec, recorded))
}

// jobDirArtifactReasons yields, in gate order, why each artifact in dir is not
// confirmed. It reads no further than its caller does.
func (a *App) jobDirArtifactReasons(ctx context.Context, root, dir string, j Job, rec map[string]any, recorded []any) iter.Seq[string] {
	return func(yield func(string) bool) {
		reports, bad := jobDirReportFiles(root, dir, j.ID, recorded)
		for _, reason := range bad {
			if !yield(reason) {
				return
			}
		}
		for reason := range jobDirReportReasons(ctx, reports, j.ID) {
			if !yield(reason) {
				return
			}
		}
		for _, report := range reports {
			if report != filepath.Join(root, j.ID, "report.draft.md") || len(j.Events) == 0 {
				continue
			}
			_, digest, err := hashFile(report)
			if err == nil && (announcedReportHasSHA(j.Events, digest) || publishedDocument(j.Events, digest) != "") {
				continue
			}
			// An unannounced draft is archived only after both hk's exact-byte
			// document and its durable local publication receipt exist.
			if !yield("report-unconfirmed") {
				return
			}
		}
		for _, name := range jobDirResultFiles {
			path := filepath.Join(dir, name)
			reason := ""
			if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
				continue
			} else if err != nil {
				reason = "result-unconfirmed"
			} else if !jobRecordHasResult(rec) {
				reason = jobDirResultReason(ctx, j.ID, name, path)
			}
			if reason != "" && !yield(reason) {
				return
			}
		}
		a.jobDirEvidence(ctx, dir, j, yield)
	}
}

// firstReason is the first of reasons, "" when there is none.
func firstReason(reasons iter.Seq[string]) string {
	for reason := range reasons {
		return reason
	}
	return ""
}

// jobDirResultReason is "" when hk holds the result file's own document with
// the sha256 of its bytes.
func jobDirResultReason(ctx context.Context, id, name, path string) string {
	_, digest, err := hashFile(path)
	if err != nil {
		return "result-unconfirmed"
	}
	got, reason := hkDocumentSHA(ctx, jobDirResultKey(id, name, digest), "result-unconfirmed")
	if reason == "" && got != digest {
		return "result-unconfirmed"
	}
	return reason
}

// jobDirReportFiles lists the report files in dir (named id, under the real
// jobs root) that hk must confirm: every top-level report*.md and each
// recorded report path that lies in the dir and exists. bad holds why a
// recorded path cannot be judged, one per path. A recorded path is
// judged by the file it really names, so any doubt keeps the dir
// (report-path-unreadable): a path that is not absolute or that
// filepath.Clean would change (a .. after a symlink names another file
// than the cleaned path), or one a symlink resolves to another path. Only
// the resolved path is tested against the dir; one outside it is not this
// pass's to delete and is skipped.
func jobDirReportFiles(root, dir, id string, recorded []any) (reports, bad []string) {
	real := filepath.Join(root, id)
	reports, err := filepath.Glob(filepath.Join(real, "report*.md"))
	if err != nil {
		return nil, []string{"report-unconfirmed"}
	}
	for _, value := range recorded {
		if value == nil {
			continue
		}
		text, ok := value.(string)
		if !ok || strings.ContainsRune(text, 0) || text != "" && (!filepath.IsAbs(text) || text != filepath.Clean(text)) {
			bad = append(bad, "report-path-unreadable")
			continue
		}
		if text == "" {
			continue
		}
		// The pass resolved the jobs root itself (Pass), so a path through
		// its alias is read under the real root.
		lexical := text
		if jobs := filepath.Dir(dir); within(jobs, text) {
			rel, _ := filepath.Rel(jobs, text)
			lexical = filepath.Join(root, rel)
		}
		resolved, err := resolveExisting(text)
		if err != nil || resolved != lexical && resolved != text {
			bad = append(bad, "report-path-unreadable")
			continue
		}
		if !within(real, resolved) {
			continue
		}
		if _, err := os.Lstat(resolved); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			bad = append(bad, "report-unconfirmed")
			continue
		}
		if !slices.Contains(reports, resolved) {
			reports = append(reports, resolved)
		}
	}
	return reports, bad
}

// resolveExisting is filepath.EvalSymlinks of path, or for a path that does
// not exist, of its nearest existing parent joined with the rest. A path
// component that exists but cannot be resolved (a dangling symlink, an
// unreadable dir) is an error.
func resolveExisting(path string) (string, error) {
	rest := ""
	for cur := path; ; {
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			return filepath.Join(resolved, rest), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		if _, err := os.Lstat(cur); !errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("resolve %s: %w", cur, fs.ErrInvalid)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", err
		}
		rest = filepath.Join(filepath.Base(cur), rest)
		cur = parent
	}
}

// jobDirReports confirms each local report file by its own bytes: the key
// `panewire done` publishes them to is content-addressed
// (reportDocumentKey), so hk confirms a report when it holds a document at
// that key with the file's sha256. A report published before keys were
// content-addressed is confirmed at the legacy key reports/<job>/<basename>
// instead. The job record's pin and the job's events play no part: a report
// published but never pinned is still in hk.
func jobDirReports(ctx context.Context, reports []string, id string) string {
	return firstReason(jobDirReportReasons(ctx, reports, id))
}

// jobDirReportReasons yields why each report hk does not confirm is not.
func jobDirReportReasons(ctx context.Context, reports []string, id string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, path := range reports {
			reason := "report-unconfirmed"
			if _, local, err := hashFile(path); err == nil {
				reason = reportConfirmedForPath(ctx, id, path, local)
			}
			if reason != "" && !yield(reason) {
				return
			}
		}
	}
}

// staleLegacyReportForArchive allows a report to be archived when only its
// old basename key contains different bytes. The exact digest key must be
// absent; a mismatch at that key remains an integrity failure.
func staleLegacyReportForArchive(ctx context.Context, id, path, digest string) bool {
	confirmed, reason := reportDocumentConfirmed(ctx, reportDocumentKey(id, digest), id, digest)
	if confirmed || reason != "report-unconfirmed" {
		return false
	}
	confirmed, reason = reportDocumentConfirmed(ctx, legacyReportDocumentKey(id, path), id, digest)
	return !confirmed && reason == "report-sha-mismatch"
}

// hkDocumentSHA is the sha256 hk holds for document key; missing is the
// reason when hk has no such document, hk-unreadable when hk cannot be read
// or its answer does not name the key and a sha256.
func hkDocumentSHA(ctx context.Context, key, missing string) (string, string) {
	doc, err := hkGetDocument(ctx, key)
	switch {
	case errors.Is(err, errHKNotFound):
		return "", missing
	case err != nil || doc.Key != key || doc.SHA256 == "":
		return "", "hk-unreadable"
	}
	return doc.SHA256, ""
}

func reportConfirmedForPath(ctx context.Context, id, path, digest string) string {
	confirmed, reason := reportDocumentConfirmed(ctx, reportDocumentKey(id, digest), id, digest)
	if confirmed {
		return ""
	}
	if reason != "report-unconfirmed" {
		return reason
	}
	confirmed, reason = reportDocumentConfirmed(ctx, legacyReportDocumentKey(id, path), id, digest)
	if confirmed {
		return ""
	}
	return reason
}

// jobRecordHasResult reports whether the record's result is non-empty.
func jobRecordHasResult(rec map[string]any) bool {
	switch v := rec["result"].(type) {
	case nil:
		return false
	case string:
		v = strings.TrimSpace(v)
		return v != "" && v != "null" && v != "{}"
	case map[string]any:
		return len(v) > 0
	case []any:
		return len(v) > 0
	}
	return true
}

// jobDirEvidence yields why the evidence and final files of dir are not
// confirmed: unclassified first, then what the archive check answers.
func (a *App) jobDirEvidence(ctx context.Context, dir string, j Job, yield func(string) bool) {
	var pol ArtifactPolicy
	if decode(defaultArtifactPolicy, &pol) != nil {
		yield("evidence-unconfirmed")
		return
	}
	pending, unclassified, err := a.jobDirPendingEvidence(pol, dir, j)
	if err != nil {
		yield("evidence-unconfirmed")
		return
	}
	if unclassified && !yield("evidence-unclassified") {
		return
	}
	if len(pending) == 0 {
		return
	}
	if reason := a.jobDirEvidenceArchived(ctx, pol, dir, j, pending); reason != "" {
		yield(reason)
	}
}

// jobDirPendingEvidence is the files of dir the artifact policy classes
// evidence or final-build, which the archive check must confirm, and whether
// dir holds one under evidence/ or final/ it gives no such class.
func (a *App) jobDirPendingEvidence(pol ArtifactPolicy, dir string, j Job) (map[string]bool, bool, error) {
	pending, unclassified := map[string]bool{}, false
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		class, _, err := a.artifactClass(pol, j.ID, path)
		if err != nil {
			return err
		}
		top, _, _ := strings.Cut(filepath.ToSlash(rel), "/")
		if class == "evidence" || class == "final-build" {
			pending[path] = true
		} else if top == "evidence" || top == "final" {
			// No policy row classes it (a jobs root the policy's root
			// does not match), so neither the mirror requirement nor the
			// uploaded hatch can be decided for it.
			unclassified = true
		}
		return nil
	})
	return pending, unclassified, err
}

// jobDirEvidenceArchived confirms every pending file the way `artifacts sweep`
// would before deleting it: an artifact record of this job on this host lists
// it with the local bytes and sha256, and the archive is drive-confirmed (or
// uploaded, under that hatch, for a final build no mirror needs). It removes
// each confirmed file from pending and answers "" when none is left.
func (a *App) jobDirEvidenceArchived(ctx context.Context, pol ArtifactPolicy, dir string, j Job, pending map[string]bool) string {
	hatch, err := a.artifactDeleteHatch()
	if err != nil {
		return "evidence-unconfirmed"
	}
	if _, err = hkTaskID(j.Task); err != nil {
		return "evidence-unconfirmed"
	}
	body, err := hkTaskBody(ctx, j.Task)
	if errors.Is(err, errHKNotFound) {
		return "evidence-unconfirmed"
	}
	if err != nil {
		return "hk-unreadable"
	}
	var task struct{ Project string }
	if json.Unmarshal(body, &task) != nil {
		return "hk-unreadable"
	}
	if task.Project == "" {
		return "evidence-unconfirmed"
	}
	prefix := "artifacts/" + task.Project + "/" + j.Task + "/" + j.ID
	if body, err = hkDocumentListBody(ctx, prefix); err != nil {
		return "hk-unreadable"
	}
	var listing struct {
		Documents []struct{ Key string } `json:"documents"`
	}
	if json.Unmarshal(body, &listing) != nil {
		return "hk-unreadable"
	}
	for _, doc := range listing.Documents {
		// The prefix is a LIKE pattern: a _ or % in it matches more.
		if doc.Key != prefix && !strings.HasPrefix(doc.Key, prefix+"/") {
			continue
		}
		answer, err := hkDocumentBody(ctx, doc.Key)
		if err != nil {
			return "hk-unreadable"
		}
		rec, ok := a.jobArtifactRecord(answer, j)
		if !ok || rec.Archive.SourceHost != "" && rec.Archive.SourceHost != a.machine() {
			continue
		}
		// The walk names real paths, so the record's paths are resolved
		// before the join: a ./ or .. after a symlink, a symlinked
		// component, or an alias of the jobs root names the file the walk
		// sees, which a lexical filepath.Join would not (hk 3643).
		src := rec.Archive.Source
		if !filepath.IsAbs(src) {
			continue
		}
		if src, err = resolveExisting(src); err != nil || !within(dir, src) {
			continue
		}
		for _, row := range rec.Archive.Contents {
			if filepath.IsAbs(row.Path) {
				continue
			}
			path, err := resolveExisting(src + string(filepath.Separator) + row.Path)
			if err != nil || !within(src, path) || !pending[path] {
				continue
			}
			class, mirror, err := a.artifactClass(pol, j.ID, path)
			if err != nil {
				return "evidence-unconfirmed"
			}
			if !artifactArchived(rec, row, class, row.Mirror || mirror, hatch) {
				continue
			}
			if n, h, err := hashFile(path); err == nil && n == row.Bytes && h == row.SHA {
				delete(pending, path)
			}
		}
	}
	if len(pending) > 0 {
		return "evidence-unconfirmed"
	}
	return ""
}
