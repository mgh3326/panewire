package fleet

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/mgh3326/handoffkeep/client"
)

// `panewire job-dirs dispose` (hk 10916, operator decision 643,
// docs/job-dir-ttl.md "Disposing of a folder the gate cannot confirm"). The TTL
// pass keeps a folder hk cannot confirm for ever; the lane that owns such a
// folder disposes of it here, once: first a plan, then --apply of exactly that
// plan. The gate is the pass's own (job_dir_ttl.go) with the reasons below
// waived, and the delete is its own expire: the operation lock, the re-check,
// the tombstone and the pane checks. Nothing is deleted before a read of hk
// holds the plan's record.

const jobDirDisposeUsage = "Usage: panewire job-dirs dispose --lane LANE --job NAME[,NAME…] --note TEXT [--no-owner] [--json] [--apply --plan ID] (a plan without --apply; docs/job-dir-ttl.md)"

const (
	jobDirDisposeMaxNames  = 100
	jobDirDisposeNoteBytes = 500
	jobDirDisposeLaneBytes = 128
	// The record lists at most this many paths, and its body stays under the
	// inline document bound and the encoded request fits hk.
	jobDirRecordMaxPaths = 4000
	jobDirRecordMaxBytes = reportDocumentMaxBytes
	// jobDirRecordLastWait bounds the write of the outcomes, which goes on
	// when the run was interrupted.
	jobDirRecordLastWait = 30 * time.Second
	// jobDirRecordOutcomeRoom is longer than any outcome, so a record sized
	// with it still fits when the outcomes are written.
	jobDirRecordOutcomeRoom = 32
	// jobDirRecordFileBytes bounds a job record file read on its own. It is
	// well over the submission reader's bound, so that a receipt too large for
	// that one still names its spawn.
	jobDirRecordFileBytes = 16 << 20
)

// jobDirWaivable is every reason a disposal may pass over. It is closed: a
// reason not listed here, and so any reason added to the gate later, refuses
// the folder.
var jobDirWaivable = []string{
	"evidence-unconfirmed",
	"evidence-unclassified",
	"report-unconfirmed",
	"report-sha-mismatch",
	"result-unconfirmed",
	"report-path-unreadable",
	"not-a-job",
	"hk-missing",
	"pane-unknown",
	"pane-session-unknown",
	"events-unreadable",
	"submission-unreadable",
	"submission-mismatch",
	"invalid-id",
}

// jobDirDisposal is one disposal judgement of the gate: the reasons it may pass
// over, and the lane and plan id a delete is recorded under.
type jobDirDisposal struct {
	waive      []string
	lane, plan string
}

// passesOver reports whether d lets the gate go past reason. A pass has no
// disposal and passes over nothing.
func (d *jobDirDisposal) passesOver(reason string) bool {
	return d != nil && slices.Contains(jobDirWaivable, reason) && slices.Contains(d.waive, reason)
}

type jobDirDisposeRequest struct {
	lane, note, plan       string
	names                  []string // in name order
	noOwner, apply, asJSON bool
}

// jobDirDisposer is one run of the command.
type jobDirDisposer struct {
	a   *App
	req jobDirDisposeRequest
	// gate is the delete gate; run sets its TTL, and each judgement its
	// disposal.
	gate JobDirTTL
	// judged rewrites a gate verdict, and names lists the jobs root in place
	// of os.ReadDir; tests only.
	judged func(name string, v jobDirVerdict) jobDirVerdict
	names  func(root string) ([]string, error)
}

// jobDirDisposeRow is one named folder of the plan.
type jobDirDisposeRow struct {
	name, owner string
	// refused is why the folder cannot be disposed of, "" when it can.
	refused string
	// verdict is the gate's answer; its shape is the inventory the plan shows.
	verdict jobDirVerdict
	outcome string // of an apply: "deleted" or why the folder was kept
}

func (a *App) jobDirsCmd(ctx context.Context, args []string) error {
	if len(args) > 0 && (args[0] == "--help" || args[0] == "-h") || len(args) > 1 && (args[1] == "--help" || args[1] == "-h") {
		fmt.Fprintln(a.Out, jobDirDisposeUsage)
		return nil
	}
	if len(args) == 0 || args[0] != "dispose" {
		return fail(exitUsage, "job-dirs takes the dispose subcommand\n%s", jobDirDisposeUsage)
	}
	req, err := parseJobDirDispose(args[1:])
	if err != nil {
		return err
	}
	if a.EnforceTrust {
		if err := a.trust(); err != nil {
			return err
		}
	}
	d := &jobDirDisposer{a: a, req: req}
	return d.run(ctx)
}

// parseJobDirDispose reads the flags. Folders are named one by one: there is no
// selector.
func parseJobDirDispose(args []string) (jobDirDisposeRequest, error) {
	var req jobDirDisposeRequest
	var names []string
	f := flags("job-dirs dispose")
	f.StringVar(&req.lane, "lane", "", "")
	f.StringVar(&req.note, "note", "", "")
	f.StringVar(&req.plan, "plan", "", "")
	f.BoolVar(&req.noOwner, "no-owner", false, "")
	f.BoolVar(&req.apply, "apply", false, "")
	f.BoolVar(&req.asJSON, "json", false, "")
	f.Func("job", "", func(value string) error {
		if names != nil {
			return errors.New("given twice; list every folder in one --job")
		}
		names = strings.Split(value, ",")
		return nil
	})
	usage := func(format string, args ...any) (jobDirDisposeRequest, error) {
		return jobDirDisposeRequest{}, fail(exitUsage, "job-dirs dispose: "+format, args...)
	}
	if err := f.Parse(args); err != nil {
		return usage("%v", err)
	}
	switch {
	case f.NArg() != 0:
		return usage("unexpected argument")
	case req.lane == "" || len(req.lane) > jobDirDisposeLaneBytes || !utf8.ValidString(req.lane) || strings.ContainsFunc(req.lane, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }):
		return usage("--lane names one lane")
	case strings.TrimSpace(req.note) == "" || len(req.note) > jobDirDisposeNoteBytes || !utf8.ValidString(req.note):
		return usage("--note says why, in at most %d bytes", jobDirDisposeNoteBytes)
	case len(names) == 0 || slices.Contains(names, ""):
		return usage("--job names the folders")
	case len(names) > jobDirDisposeMaxNames:
		return usage("--job takes at most %d names", jobDirDisposeMaxNames)
	case req.apply && req.plan == "":
		return usage("--apply needs --plan ID, the id a run without --apply printed; nothing deleted")
	case !req.apply && req.plan != "":
		return usage("--plan belongs to --apply")
	}
	slices.Sort(names)
	if len(slices.Compact(slices.Clone(names))) != len(names) {
		return usage("--job names a folder twice")
	}
	req.names = names
	return req, nil
}

// run plans, and with --apply records the plan and then deletes it.
func (d *jobDirDisposer) run(ctx context.Context) error {
	a := d.a
	ttl, ok := ConfiguredJobDirTTL(a.Config)
	if !ok {
		ttl = DefaultJobDirTTL
	}
	d.gate.TTL = ttl
	// The machine id of the kept listing: the node's HUB_MACHINE_ID.
	machine, ok := a.nodeID()
	if !ok {
		return fail(exitConfig, "job-dirs dispose: no HUB_MACHINE_ID in the node env file")
	}
	root, err := filepath.EvalSymlinks(a.Jobs)
	if errors.Is(err, fs.ErrNotExist) {
		root = a.Jobs // every name is then not-found
	} else if err != nil {
		return fail(exitStateConflict, "job-dirs dispose: jobs root unreadable: %v", err)
	}
	if d.req.apply {
		// Before the plan is computed, so that a second apply of it finds
		// the folders gone rather than writing over the first one's record.
		unlock, err := lockJobsRoot(root)
		if err != nil {
			return fail(exitStateConflict, "job-dirs dispose: %v; nothing deleted", err)
		}
		defer unlock()
	}

	listed, err := d.listed(root)
	if err != nil {
		return fail(exitStateConflict, "job-dirs dispose: jobs root unreadable: %v", err)
	}
	panes := jobDirPanes{}
	rows := make([]jobDirDisposeRow, 0, len(d.req.names))
	var refused []string
	for _, name := range d.req.names {
		row := d.judge(ctx, root, name, listed, panes)
		if row.refused != "" {
			refused = append(refused, printableName(row.name)+": "+row.refused)
		}
		rows = append(rows, row)
	}
	view := jobDirPlanView(machine, d.req, ttl, rows)
	id := ""
	if len(refused) == 0 {
		id = jobDirPlanID(machine, d.req.lane, d.req.note, rows)
		view.Plan = id
	}
	if d.req.asJSON {
		defer func() { _ = json.NewEncoder(a.Out).Encode(view) }()
	} else {
		printJobDirPlan(a.Out, rows, view)
	}
	if len(refused) > 0 {
		return fail(exitStateConflict, "job-dirs dispose: plan refused, nothing deleted: %s", strings.Join(refused, ", "))
	}
	if !d.req.apply {
		return nil
	}
	if d.req.plan != id {
		return fail(exitStateConflict, "job-dirs dispose: the plan computed now is %s, not the --plan given; nothing deleted", id)
	}
	return d.apply(ctx, root, machine, id, rows, &view)
}

// listed is the names of the jobs root's entries as they are spelled there. A
// case-insensitive volume opens a folder under other spellings, and an id
// spelled so has no hk record, which a disposal waives.
func (d *jobDirDisposer) listed(root string) (map[string]bool, error) {
	list := d.names
	if list == nil {
		list = func(root string) ([]string, error) {
			entries, err := os.ReadDir(root)
			names := make([]string, len(entries))
			for i, entry := range entries {
				names[i] = entry.Name()
			}
			return names, err
		}
	}
	names, err := list(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	listed := make(map[string]bool, len(names))
	for _, name := range names {
		listed[name] = true
	}
	return listed, err
}

// judge answers one name of the plan. It writes nothing.
func (d *jobDirDisposer) judge(ctx context.Context, root, name string, listed map[string]bool, panes jobDirPanes) jobDirDisposeRow {
	a := d.a
	row := jobDirDisposeRow{name: name}
	refuse := func(reason string) jobDirDisposeRow {
		row.refused = reason
		return row
	}
	// A name that is a path is refused before anything is looked up.
	if name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		return refuse("invalid-id")
	}
	if !listed[name] {
		return refuse("not-found")
	}
	dir := filepath.Join(a.Jobs, name)
	info, err := os.Lstat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return refuse("not-found")
	case err != nil:
		return refuse("unreadable")
	case !info.IsDir() && info.Mode()&fs.ModeSymlink == 0:
		return refuse("not-found")
	case strings.HasPrefix(name, jobDirTombstone):
		return refuse("tombstone")
	}
	gate := d.gate
	gate.disposal = &jobDirDisposal{waive: jobDirWaivable, lane: d.req.lane}
	v := gate.decide(ctx, a, root, name, panes)
	if d.judged != nil {
		v = d.judged(name, v)
	}
	row.verdict = v
	var owners []string
	if confineJobDir(root, dir, name) == "" {
		owners = a.jobDirOwners(dir, name)
	}
	other := slices.IndexFunc(owners, func(lane string) bool { return lane != d.req.lane })
	if len(owners) > 0 {
		row.owner = owners[max(other, 0)]
	}
	switch {
	case !v.remove:
		return refuse(v.reason)
	case jobDirHoldsGit(v.shape.paths):
		return refuse("holds-git")
	}
	if reason := jobDirLockRefusal(dir); reason != "" {
		return refuse(reason)
	}
	switch {
	case slices.Contains(v.shape.paths, submissionPending):
		// A lost POST response can leave the previous hub status visible.
		// expire also compares this inventory under the operation lock.
		return refuse("spawn-pending")
	case other >= 0:
		return refuse("owner-mismatch")
	case len(owners) == 0 && !d.req.noOwner:
		return refuse("owner-unknown")
	}
	return row
}

// apply writes the record, reads it back, deletes each folder of the plan and
// writes the record again with the outcomes.
func (d *jobDirDisposer) apply(ctx context.Context, root, machine, id string, rows []jobDirDisposeRow, view *jobDirPlanWire) error {
	a := d.a
	key := jobDirDisposalKey(machine, id)
	record, err := newJobDirRecord(machine, d.req.lane, d.req.note, id, a.Now(), rows)
	if err != nil {
		return fail(exitFailure, "job-dirs dispose: %v; nothing deleted", err)
	}
	started, err := record.body("started", nil)
	if err == nil {
		err = putJobDirRecord(ctx, key, started)
	}
	if err != nil {
		return fail(exitFailure, "job-dirs dispose: hk does not hold the record %s (%s); nothing deleted", key, jobDirRecordError(err))
	}
	view.Record = key
	if !d.req.asJSON {
		fmt.Fprintf(a.Out, "record=%s\n", key)
	}

	outcomes := make([]string, len(rows))
	deleted, bytes := 0, int64(0)
	for i := range rows {
		row := &rows[i]
		switch {
		case ctx.Err() != nil:
			row.outcome = "canceled"
		default:
			gate := d.gate
			gate.Apply = true
			gate.disposal = &jobDirDisposal{waive: row.verdict.waived, lane: d.req.lane, plan: id}
			if v := gate.expire(ctx, a, root, row.name, row.verdict); v.remove {
				row.outcome = "deleted"
				deleted++
				bytes += row.verdict.shape.bytes
			} else {
				row.outcome = v.reason
			}
		}
		outcomes[i], view.Rows[i].Outcome = row.outcome, row.outcome
		if !d.req.asJSON {
			fmt.Fprintf(a.Out, "job=%s outcome=%s\n", printableName(row.name), row.outcome)
		}
	}
	kept := len(rows) - deleted
	if !d.req.asJSON {
		fmt.Fprintf(a.Out, "disposed=%d kept=%d bytes=%d\n", deleted, kept, bytes)
	}

	done, err := record.body("done", outcomes)
	if err == nil {
		// What was deleted is recorded even when the run was interrupted.
		last, cancel := context.WithTimeout(context.WithoutCancel(ctx), jobDirRecordLastWait)
		defer cancel()
		err = putJobDirRecord(last, key, done)
	}
	completed := err == nil
	view.RecordCompleted = &completed
	if !completed {
		return fail(exitFailure, "job-dirs dispose: the record %s was not completed (%s); the outcomes above are not in hk", key, jobDirRecordError(err))
	}
	if kept > 0 {
		return fail(exitStateConflict, "job-dirs dispose: %d of %d folders kept", kept, len(rows))
	}
	return nil
}

// lockJobsRoot keeps two applying disposals from writing over each other's
// record. It locks the jobs root directory itself and creates no file.
func lockJobsRoot(root string) (func(), error) {
	f, err := os.Open(root)
	if err != nil {
		return nil, err
	}
	if !tryLock(f) {
		f.Close()
		return nil, errors.New("another disposal is applying on this host")
	}
	return func() { f.Close() }, nil
}

// jobDirLockRefusal reports a held operation lock, the one expire takes,
// without creating or changing the lock file.
func jobDirLockRefusal(dir string) string {
	f, err := os.OpenFile(filepath.Join(dir, jobDirLock), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return ""
	}
	if err != nil {
		return "lock-unavailable"
	}
	defer f.Close()
	if !tryLock(f) {
		return "locked"
	}
	return ""
}

// jobDirHoldsGit reports an entry named .git at any depth, or a directory that
// holds HEAD, objects and refs, a bare repository. Names are compared without
// case, as a case-insensitive volume reads them: decision 643 forbids losing
// unpushed work.
func jobDirHoldsGit(paths []string) bool {
	bare := map[string]int{}
	for _, rel := range paths {
		dir, name := path.Split(rel)
		if strings.EqualFold(name, ".git") {
			return true
		}
		for bit, part := range []string{"HEAD", "objects", "refs"} {
			if strings.EqualFold(name, part) {
				bare[dir] |= 1 << bit
				if bare[dir] == 0b111 {
					return true
				}
			}
		}
	}
	return false
}

// jobDirOwners is every owner lane the dir's own records name: the ledger's
// latest claim and spawn receipt, and the submission. A ledger or submission
// that cannot be read is read file by file for what it still names. It makes no
// hk, hub or herdr call.
func (a *App) jobDirOwners(dir, id string) []string {
	var owners []string
	add := func(lanes ...string) {
		for _, lane := range lanes {
			if lane != "" && lane != "default" && !slices.Contains(owners, lane) {
				owners = append(owners, lane)
			}
		}
	}
	marks := jobDirRecordMarks(dir)
	j, err := a.job(id)
	if err != nil {
		// Even without a task or receipt, foldJob has folded the latest
		// readable claim in ledger sequence order.
		j, _ = foldJob(id, marks.events)
		// Both folded owners may predate an unreadable reclaim. Keep all
		// owner evidence from the current attempt's brief and outcomes.
		for _, ev := range slices.Backward(ledgerOrder(marks.events)) {
			lane := str(ev.Payload, "owner_lane")
			if strings.TrimSpace(lane) == "" {
				continue
			}
			if ev.Kind == "job.claim" || ev.Kind == "job.claimed" || ev.Kind == "job.reclaim" {
				// A damaged claim may have cleared the folded owner.
				// An explicit default still supersedes the prior attempt.
				add(lane)
				break
			}
			switch ev.Kind {
			case eventBriefSent, "job.completed", "job.lost", "job.escalate":
				add(lane)
			}
		}
	}
	add(str(j.Receipt, "owner_lane"), j.Owner)
	if _, s, err := readSubmissionSpawn(dir); err == nil {
		add(s.Owner)
	} else {
		add(marks.submission...)
	}
	return owners
}

// jobDirMarks is what a dir's job records say when each is read on its own, so
// that one unreadable file does not hide the rest.
type jobDirMarks struct {
	events     []Event  // the event files that can be read, in name order
	submission []string // owner lanes the submission's arguments name
	reports    []any    // report paths the submission's arguments name
	task       string   // hk task of a claim or receipt, else of the arguments
	keep       bool     // a record marks the job --keep
}

// jobDirRelativeReport is a --report-relative value under the jobs root,
// joined as written: filepath.Join would clean away what jobDirReportFiles
// has to see.
func jobDirRelativeReport(jobs, relative string) string {
	return strings.TrimSuffix(filepath.Clean(jobs), "/") + "/" + relative
}

// jobDirRecordMarks reads the event files and the submission of dir, following
// no symlink.
func jobDirRecordMarks(dir string) jobDirMarks {
	var marks jobDirMarks
	events := filepath.Join(dir, "events")
	if info, err := os.Lstat(events); err == nil && info.IsDir() {
		entries, _ := os.ReadDir(events)
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".") || filepath.Ext(entry.Name()) != ".json" {
				continue
			}
			var ev Event
			if !readJobDirRecordFile(filepath.Join(events, entry.Name()), &ev) {
				continue
			}
			ev.Kind = cmp.Or(ev.Kind, ev.Type)
			ev.name = entry.Name()
			for _, stamp := range []string{ev.CreatedAt, ev.TS} {
				if at, err := time.Parse(time.RFC3339Nano, stamp); err == nil {
					ev.when = at
					break
				}
			}
			marks.events = append(marks.events, ev)
			switch ev.Kind {
			case "job.claim", "job.claimed", "job.reclaim", "job.spawned":
				marks.task = cmp.Or(scalar(ev.Payload["task_id"]), marks.task)
			}
			marks.keep = marks.keep || boolean(ev.Payload, "keep", false)
		}
	}
	var sub Submission
	if !readJobDirRecordFile(filepath.Join(dir, "submission.json"), &sub) {
		return marks
	}
	for i := 0; i < len(sub.Args); i++ {
		if !strings.HasPrefix(sub.Args[i], "-") {
			continue
		}
		name, value, joined := strings.Cut(strings.TrimLeft(sub.Args[i], "-"), "=")
		if name == "keep" {
			set, err := strconv.ParseBool(value)
			marks.keep = marks.keep || !joined || err == nil && set
			continue
		}
		if name != "owner" && name != "task" && name != "report" && name != "report-relative" {
			continue
		}
		if !joined && i+1 < len(sub.Args) {
			i++
			value = sub.Args[i]
		}
		switch {
		case name == "owner":
			marks.submission = append(marks.submission, value)
		case name == "task":
			marks.task = cmp.Or(marks.task, value)
		case name == "report":
			marks.reports = append(marks.reports, value)
		case value != "":
			marks.reports = append(marks.reports, jobDirRelativeReport(filepath.Dir(dir), value))
		}
	}
	return marks
}

// jobDirUnreadHold names what still keeps a dir whose ledger or submission a
// disposal passes over. The gate cannot fold that ledger, so it looks in the
// events that can be read, and beside the dir, for the conditions it would
// have judged from it. None is waivable.
func (a *App) jobDirUnreadHold(ctx context.Context, id string, marks jobDirMarks, panes jobDirPanes) string {
	if jobDirHubCloseUnsettled(marks.events) {
		return "hub-close-open"
	}
	// A saved failure report may predate a PR that only the ledger names.
	if pendingFailureRefreshHeld(a.Jobs, id) {
		return "failure-refresh-pending"
	}
	if _, err := os.Lstat(filepath.Join(a.Jobs, pendingFailurePrefix+id)); !errors.Is(err, fs.ErrNotExist) {
		return "failure-refresh-pending"
	}
	for _, ev := range marks.events {
		if ev.Kind != "job.spawned" {
			continue
		}
		spawned := Job{ID: id, Pane: str(ev.Payload, "pane_id"), Label: cmp.Or(str(ev.Payload, "label"), str(ev.Payload, "agent_label"))}
		if spawned.Pane == "" && spawned.Label == "" {
			continue
		}
		spawned.Receipt = map[string]any{"herdr_session": cmp.Or(str(ev.Payload, "herdr_session"), a.herdrSession())}
		if reason := panes.check(ctx, a, spawned); reason != "" {
			return reason
		}
	}
	return ""
}

// jobDirHubCloseUnsettled reports a readable hub-close intent that no
// cancellation of its request, settlement or new attempt followed. Unlike
// pendingHubCloseIntent it does not match the intent to the attempt's pane:
// the event that names them may be the one that cannot be read.
func jobDirHubCloseUnsettled(events []Event) bool {
	open := map[string]bool{}
	for _, ev := range ledgerOrder(events) {
		switch {
		case ev.Kind == hubCloseIntentKind:
			open[str(ev.Payload, "request_id")] = true
		case ev.Kind == hubCloseCancelKind:
			delete(open, str(ev.Payload, "request_id"))
		case ev.Kind == "job.claim", ev.Kind == "job.claimed", ev.Kind == "job.reclaim", ev.Kind == "job.spawned", ev.Kind == "job.reprompted", hubCloseSettledLoss(ev):
			clear(open)
		}
	}
	return len(open) > 0
}

// jobDirSpawnPending names why the spawn dir's submission receipt asked for may
// still start: the hub's operation has not finished (spawn-pending), or cannot
// be read. "" when the dir holds no receipt that names a request, or the
// operation ended: without landing, or with the pane up. Every other state, and
// one this client does not know, is under way. A receipt that is there and
// cannot be read may name a spawn under way too (spawn-status-unreadable).
// Neither reason is waivable.
func (a *App) jobDirSpawnPending(ctx context.Context, dir string) string {
	file := filepath.Join(dir, "submission.json")
	var sub Submission
	info, ok := jobDirRecordFileInfo(file, &sub)
	if !ok {
		if _, err := os.Lstat(file); errors.Is(err, fs.ErrNotExist) {
			return ""
		}
		return "spawn-status-unreadable"
	}
	if sub.RequestID == "" {
		return ""
	}
	hub, err := a.hub()
	if err != nil {
		return "spawn-status-unreadable"
	}
	var record SpawnStatusRecord
	if reader, ok := hub.(spawnRecordReader); ok {
		record, err = reader.ReadSpawnStatus(ctx, sub.RequestID)
	} else {
		record.State, err = a.spawnStatus(ctx, sub.RequestID)
	}
	switch {
	case errors.As(err, new(*spawnNotFoundError)) && info.ModTime().After(time.Unix(0, 0)) && a.Now().Sub(info.ModTime()) > 31*24*time.Hour:
		return ""
	case err != nil:
		return "spawn-status-unreadable"
	case record.State == "retryable":
		expires, err := time.Parse(time.RFC3339Nano, record.ExpiresAt)
		if err == nil && !expires.IsZero() && a.Now().After(expires) {
			return ""
		}
	case spawnNeverLanded(record.State) || classifySpawnState(record.State) == spawnLanded:
		return ""
	}
	return "spawn-pending"
}

// readJobDirRecordFile decodes a regular file of bounded size into v.
func readJobDirRecordFile(file string, v any) bool {
	_, ok := jobDirRecordFileInfo(file, v)
	return ok
}

// jobDirRecordFileInfo returns the metadata of the same file we decoded.
func jobDirRecordFileInfo(file string, v any) (fs.FileInfo, bool) {
	f, err := os.OpenFile(file, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > jobDirRecordFileBytes {
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(f, jobDirRecordFileBytes))
	return info, err == nil && json.Unmarshal(body, v) == nil
}

// jobDirPlanID is the first 16 hex digits of the sha256 over the plan: the
// machine, lane and note and, per folder in name order, its waived reasons,
// owner, files, bytes, newest activity and the sha256 of its paths with their
// sizes. No file content is read. Every field is length-prefixed.
func jobDirPlanID(machine, lane, note string, rows []jobDirDisposeRow) string {
	h := sha256.New()
	field := func(values ...string) {
		for _, value := range values {
			fmt.Fprintf(h, "%d:%s;", len(value), value)
		}
	}
	field("job-dir-disposal-v1", machine, lane, note, strconv.Itoa(len(rows)))
	for _, row := range rows {
		waived := slices.Sorted(slices.Values(row.verdict.waived))
		field(row.name, strconv.Itoa(len(waived)))
		field(waived...)
		s := row.verdict.shape
		field(row.owner, strconv.Itoa(s.files), strconv.FormatInt(s.bytes, 10), jobDirNewest(s, time.RFC3339Nano), jobDirPathsDigest(s))
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// jobDirPathsDigest is the sha256 over the shape's paths, sorted, with their
// sizes.
func jobDirPathsDigest(s jobDirShape) string {
	entries := make([]string, len(s.paths))
	for i, rel := range s.paths {
		entries[i] = fmt.Sprintf("%d:%s%d;", len(rel), rel, s.sizes[i])
	}
	slices.Sort(entries)
	sum := sha256.Sum256([]byte(strings.Join(entries, "")))
	return hex.EncodeToString(sum[:])
}

// jobDirNewest is the shape's newest activity, "" when it has none.
func jobDirNewest(s jobDirShape, layout string) string {
	if s.newest.IsZero() {
		return ""
	}
	return s.newest.UTC().Format(layout)
}

// jobDirPlanWire is --json's one object.
type jobDirPlanWire struct {
	Machine         string              `json:"machine"`
	Lane            string              `json:"lane"`
	Note            string              `json:"note"`
	TTL             string              `json:"ttl"`
	Plan            string              `json:"plan,omitempty"`
	Folders         int                 `json:"folders"`
	Files           int                 `json:"files"`
	Bytes           int64               `json:"bytes"`
	Rows            []jobDirPlanRowWire `json:"rows"`
	Record          string              `json:"record,omitempty"`
	RecordCompleted *bool               `json:"record_completed,omitempty"`
}

type jobDirPlanRowWire struct {
	Name    string   `json:"name"`
	Action  string   `json:"action"` // dispose, confirmed or refused
	Reason  string   `json:"reason,omitempty"`
	Waived  []string `json:"waived"`
	Files   *int     `json:"files"`
	Bytes   *int64   `json:"bytes"`
	Newest  string   `json:"newest"`
	Owner   string   `json:"owner"`
	Outcome string   `json:"outcome,omitempty"`
}

// jobDirPlanView is the plan as it is printed. The totals count the folders the
// plan would delete.
func jobDirPlanView(machine string, req jobDirDisposeRequest, ttl time.Duration, rows []jobDirDisposeRow) jobDirPlanWire {
	view := jobDirPlanWire{Machine: machine, Lane: req.lane, Note: req.note, TTL: ttl.String()}
	for _, row := range rows {
		wire := jobDirPlanRowWire{Name: row.name, Action: "dispose", Reason: row.refused, Waived: append([]string{}, row.verdict.waived...), Owner: row.owner}
		if row.verdict.shapeOK {
			files, bytes := row.verdict.shape.files, row.verdict.shape.bytes
			wire.Files, wire.Bytes = &files, &bytes
			wire.Newest = jobDirNewest(row.verdict.shape, time.RFC3339)
		}
		switch {
		case row.refused != "":
			wire.Action = "refused"
		case len(row.verdict.waived) == 0:
			wire.Action = "confirmed"
		}
		if row.refused == "" {
			view.Folders++
			view.Files += row.verdict.shape.files
			view.Bytes += row.verdict.shape.bytes
		}
		view.Rows = append(view.Rows, wire)
	}
	return view
}

// printJobDirPlan writes one line per folder, the total and, when no folder is
// refused, the plan id.
func printJobDirPlan(out io.Writer, rows []jobDirDisposeRow, view jobDirPlanWire) {
	or := func(value string) string { return cmp.Or(value, "-") }
	for _, row := range view.Rows {
		files, bytes := "-", "-"
		if row.Files != nil {
			files, bytes = strconv.Itoa(*row.Files), strconv.FormatInt(*row.Bytes, 10)
		}
		reason := ""
		if row.Reason != "" {
			reason = " reason=" + row.Reason
		}
		fmt.Fprintf(out, "job=%s action=%s waived=%s files=%s bytes=%s newest=%s owner=%s%s\n",
			printableName(row.Name), row.Action, or(strings.Join(row.Waived, ",")), files, bytes, or(row.Newest), or(printableName(row.Owner)), reason)
	}
	fmt.Fprintf(out, "total folders=%d files=%d bytes=%d refused=%d\n", view.Folders, view.Files, view.Bytes, len(rows)-view.Folders)
	if view.Plan != "" {
		fmt.Fprintf(out, "plan=%s\n", view.Plan)
	}
}

// printableName is name as it goes on an output line: quoted when a space, a
// control or a quote would break the line's fields.
func printableName(name string) string {
	if strings.ContainsFunc(name, func(r rune) bool { return r == '"' || r == utf8.RuneError || unicode.IsSpace(r) || !unicode.IsPrint(r) }) {
		return strconv.Quote(name)
	}
	return name
}

// jobDirDisposalKey is the hk document key of one plan's record.
func jobDirDisposalKey(machine, plan string) string {
	return "ops/job-dir-disposals/" + machine + "/" + plan
}

// jobDirRecordWire is the record's document body.
type jobDirRecordWire struct {
	V       int                   `json:"v"`
	At      string                `json:"at"`
	Machine string                `json:"machine"`
	Lane    string                `json:"lane"`
	Note    string                `json:"note"`
	Plan    string                `json:"plan"`
	State   string                `json:"state"` // started, then done
	Rows    []jobDirRecordRowWire `json:"rows"`
}

type jobDirRecordRowWire struct {
	Name     string   `json:"name"`
	Waived   []string `json:"waived"`
	Owner    string   `json:"owner"`
	Files    int      `json:"files"`
	Bytes    int64    `json:"bytes"`
	Newest   string   `json:"newest"`
	Paths    [][]any  `json:"paths"` // ["rel", bytes]
	PathsCut int      `json:"paths_cut"`
	Outcome  string   `json:"outcome"`
}

// jobDirRecord builds the two bodies of one record.
type jobDirRecord struct {
	wire jobDirRecordWire // rows without their paths
	// files is every row's files, largest first; the record lists the first
	// listed of them, the same ones in both bodies.
	files  []jobDirRecordFile
	listed int
}

type jobDirRecordFile struct {
	row   int
	rel   string
	bytes int64
}

func newJobDirRecord(machine, lane, note, plan string, at time.Time, rows []jobDirDisposeRow) (*jobDirRecord, error) {
	r := &jobDirRecord{wire: jobDirRecordWire{V: 1, At: at.UTC().Format(time.RFC3339), Machine: machine, Lane: lane, Note: note, Plan: plan}}
	for i, row := range rows {
		s := row.verdict.shape
		r.wire.Rows = append(r.wire.Rows, jobDirRecordRowWire{Name: row.name, Waived: append([]string{}, row.verdict.waived...), Owner: row.owner, Files: s.files, Bytes: s.bytes, Newest: jobDirNewest(s, time.RFC3339)})
		for k, rel := range s.paths {
			if s.sizes[k] >= 0 {
				r.files = append(r.files, jobDirRecordFile{row: i, rel: rel, bytes: s.sizes[k]})
			}
		}
	}
	slices.SortFunc(r.files, func(x, y jobDirRecordFile) int {
		return cmp.Or(cmp.Compare(y.bytes, x.bytes), cmp.Compare(x.row, y.row), strings.Compare(x.rel, y.rel))
	})
	// The done body is the longer one: size it with room for every outcome.
	longest := make([]string, len(rows))
	for i := range longest {
		longest[i] = strings.Repeat("x", jobDirRecordOutcomeRoom)
	}
	fits := func(listed int) bool {
		r.listed = listed
		body, err := r.body("done", longest)
		if err != nil || len(body) > jobDirRecordMaxBytes {
			return false
		}
		wire, err := json.Marshal(jobDirRecordDocument(jobDirDisposalKey(machine, plan), body))
		return err == nil && len(wire) <= reportDocumentRequestMaxBytes
	}
	listed := min(len(r.files), jobDirRecordMaxPaths)
	if !fits(listed) {
		listed = sort.Search(listed, func(n int) bool { return !fits(n + 1) })
	}
	if !fits(listed) {
		return nil, errors.New("the record does not fit one document; name fewer folders")
	}
	return r, nil
}

// body is the record in state, with outcomes one per row or nil.
func (r *jobDirRecord) body(state string, outcomes []string) ([]byte, error) {
	wire := r.wire
	wire.State = state
	wire.Rows = slices.Clone(r.wire.Rows)
	for i := range wire.Rows {
		wire.Rows[i].Paths = [][]any{}
		if outcomes != nil {
			wire.Rows[i].Outcome = outcomes[i]
		}
	}
	for _, file := range r.files[:r.listed] {
		wire.Rows[file.row].Paths = append(wire.Rows[file.row].Paths, []any{file.rel, file.bytes})
	}
	for i := range wire.Rows {
		wire.Rows[i].PathsCut = wire.Rows[i].Files - len(wire.Rows[i].Paths)
	}
	return json.Marshal(wire)
}

var errJobDirRecordNotHeld = errors.New("hk answered without holding it")

func jobDirRecordDocument(key string, body []byte) client.Document {
	return client.Document{Key: key, Kind: "note", Body: string(body)}
}

// putJobDirRecord writes the record and reads it back: only a read that holds
// these bytes says hk has it.
func putJobDirRecord(ctx context.Context, key string, body []byte) error {
	if err := hkPutDocument(ctx, jobDirRecordDocument(key, body)); err != nil {
		return err
	}
	doc, err := hkGetDocument(ctx, key)
	if errors.Is(err, errHKNotFound) || err == nil && (doc.Key != key || doc.Body != string(body)) {
		return errJobDirRecordNotHeld
	}
	return err
}

// jobDirRecordError names a record failure without the hk URL or a body.
func jobDirRecordError(err error) string {
	if errors.Is(err, errJobDirRecordNotHeld) {
		return err.Error()
	}
	return HKReadErrorKind(err)
}
