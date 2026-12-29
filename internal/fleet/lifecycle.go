package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/panewire/internal/arbiter"
	"github.com/mgh3326/panewire/internal/jobowner"
	"github.com/mgh3326/panewire/internal/laneevent"
)

func (a *App) lifecycle(ctx context.Context, kind string, args []string) error {
	return a.lifecycleWithOptions(ctx, kind, args, false, false)
}

// lifecycleWithOptions is lifecycle for the completion watcher: watchResult
// attaches the job-dir findings.json (hk 2927), late marks a completion a
// re-armed watcher found (hk 2986).
func (a *App) lifecycleWithOptions(ctx context.Context, kind string, args []string, watchResult, late bool) error {
	if len(args) == 0 || !validID(args[0]) {
		return fail(exitUsage, "%s requires a job id", kind)
	}
	id := args[0]
	f := flags(kind)
	report := f.String("report", "", "")
	question := f.String("question", "", "")
	resultFile := f.String("result", "", "")
	readyEvent := f.String("ready-event", "", "")
	noPR := f.Bool("no-pr", false, "")
	reason := f.String("reason", "", "")
	if e := f.Parse(args[1:]); e != nil {
		return fail(exitUsage, "%v", e)
	}
	if f.NArg() > 0 {
		return fail(exitUsage, "unexpected arguments")
	}
	readyEventSet := false
	f.Visit(func(set *flag.Flag) { readyEventSet = readyEventSet || set.Name == "ready-event" })
	if readyEventSet && kind != "done" {
		return fail(exitUsage, "%s accepts no --ready-event", kind)
	}
	// Checked before any step runs: the relay emit would refuse a bad id only
	// after the job had completed, and the announcement would be lost.
	if readyEventSet && !laneevent.ValidID(*readyEvent) {
		return fail(exitUsage, "--ready-event is not a lane.event id (1 to 512 bytes, no control characters)")
	}
	if (flagPassed(f, "no-pr") || flagPassed(f, "reason")) && kind != "done" {
		return fail(exitUsage, "%s accepts no --no-pr or --reason", kind)
	}
	// --no-pr records a deliberate no-PR outcome (hk 7997): its reason is the
	// record's only evidence, so it is required, bounded and never blank.
	if *noPR && strings.TrimSpace(*reason) == "" {
		return fail(exitUsage, "--no-pr requires --reason TEXT")
	}
	if !*noPR && flagPassed(f, "reason") {
		return fail(exitUsage, "--reason requires --no-pr")
	}
	if len(*reason) > donePRReasonMaxBytes {
		return fail(exitUsage, "--reason is longer than %d bytes", donePRReasonMaxBytes)
	}
	j, e := a.job(id)
	if e != nil {
		return e
	}
	ctx = withJobEpoch(ctx, j)
	if kind == "restore" {
		if *report != "" || *question != "" {
			return fail(exitUsage, "restore accepts only JOB")
		}
		return a.restore(ctx, j)
	}
	if kind == "escalate" && (*question == "" || j.Parent == "") {
		return fail(exitUsage, "escalate requires --question and a recorded parent lane")
	}
	var result json.RawMessage
	var rejected string
	if !watchResult && *resultFile != "" {
		if kind != "done" {
			return fail(exitUsage, "%s accepts no --result", kind)
		}
		result, e = readResult(*resultFile)
		if e != nil {
			return e
		}
	}
	if *report == "" && kind == "done" {
		*report = newestReport(filepath.Join(a.Jobs, id))
	}
	if kind == "done" && *report == "" {
		return fail(exitUsage, "done requires an existing report")
	}
	if watchResult {
		*resultFile, rejected = watcherResultFile(a.Jobs, id, *report)
		if *resultFile != "" {
			result, e = readResult(*resultFile)
			if e != nil {
				result, rejected = nil, "result failed validation"
			}
		}
	}
	strictResult := kind == "done" && !watchResult && result != nil
	body := []byte{}
	// A reportless command (an escalate with no --report) has no bytes, and
	// its digest is the sha256 of none: the duplicate check still matches the
	// record the first such escalation wrote. A readable report replaces it.
	digest := reportDigest(body)
	// readErr is the report read's failure. An absent report on `done` is not
	// necessarily an error: the fleet deletes it after the pin (hk 3685), and
	// the completion that announced it names the bytes hk holds.
	var readErr error
	if *report != "" {
		if e = noSymlinks(*report); e != nil {
			return e
		}
		body, readErr = os.ReadFile(*report)
		switch {
		case readErr == nil:
			digest = reportDigest(body)
		case errors.Is(readErr, os.ErrNotExist) && kind == "done":
		default:
			return readErr
		}
	}
	lock, e := os.OpenFile(filepath.Join(a.Jobs, id, ".panewire-operation.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	defer lock.Close()
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); e != nil {
		return e
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	j, e = a.job(id)
	if e != nil {
		return e
	}
	if watchResult && (j.Terminal || j.Reaped) {
		return nil
	}
	if kind == "done" || kind == "escalate" {
		if e := a.refuseReassigned(j); e != nil {
			return e
		}
	}
	if kind == "done" {
		// A pane whose submit the node could not confirm (rc 76) wrote no
		// job.spawned but may have run: its delivered-brief receipt becomes the
		// spawn receipt before anything is recorded (hk 5174).
		if j, e = a.adoptBriefSent(ctx, j); e != nil {
			return e
		}
		// The implementer checkout check (hk 7997) runs before anything is
		// recorded, so a refused done writes nothing. The watcher's completion
		// is not checked. A job that already completed is a rerun that repairs
		// receipts (the upload or pin failed after completion); its checkout may
		// have been merged and its branch deleted since, so it is not re-judged.
		if !watchResult && j.Ended != "job.completed" {
			if e = a.doneCheckout(ctx, j, *noPR); e != nil {
				return e
			}
		}
	}
	recovered := false
	if readErr != nil {
		// The file is gone. The newest completion announcing this path names
		// the report's bytes, so the rerun asks the ledger's receipts exactly
		// as the first run left them instead of republishing nothing.
		named, ok := completedReportDigest(j, *report)
		if !ok {
			return readErr
		}
		digest, recovered = named, true
	}
	if rejected != "" {
		if e = a.event(ctx, id, "job.result_rejected", map[string]any{"reason": rejected}); e != nil {
			return e
		}
		a.warn("watcher result rejected: %s", rejected)
	}
	eventKind := "job.completed"
	if kind == "escalate" {
		eventKind = "job.escalate"
	}
	// A report already announced (same bytes, same question) is the case where
	// every receipt exists; it is not a branch of its own. rounds and usedPath
	// pick the -rN snapshot name for a later answer at the same path.
	rounds, usedPath, announced := 0, false, false
	copies := relayCopies(j.Events)
	for i, ev := range j.Events {
		if ev.Kind == eventKind {
			if !copies[i] {
				rounds++
			}
			if str(ev.Payload, "report_sha256") == digest && str(ev.Payload, "question") == *question {
				announced = true
			}
			if str(ev.Payload, "report") == *report {
				usedPath = true
			}
		}
	}
	if recovered && !announced {
		// The report file is gone and no completion announced this path for
		// this run: there are no bytes here to complete, and the -rN snapshot
		// a later round writes is not this rerun's to make.
		return readErr
	}
	if kind == "escalate" && announced {
		fmt.Fprintf(a.Out, "OK job=%s report=%s duplicate=yes\n", id, *report)
		return nil
	}
	if usedPath && !announced && *report != "" {
		ext := filepath.Ext(*report)
		stem := strings.TrimSuffix(*report, ext)
		for n := rounds + 1; ; n++ {
			path := fmt.Sprintf("%s-r%d%s", stem, n, ext)
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if os.IsExist(err) {
				continue
			}
			if err != nil {
				return err
			}
			_, err = file.Write(body)
			closeErr := file.Close()
			if err != nil {
				return err
			}
			if closeErr != nil {
				return closeErr
			}
			*report = path
			break
		}
	}
	if kind == "done" {
		// A READY the job's worker emitted is recorded in the job dir; its
		// producer event id is the completion's result_id unless --ready-event
		// named one (hk 7014). The latest READY is the recorded one.
		ready := *readyEvent
		if !readyEventSet {
			ready = a.recordedReadyEvent(j, digest, *question)
		}
		return a.doneReport(ctx, j, doneInput{
			report: *report, body: body, digest: digest, question: *question, result: result,
			strict: strictResult, watcher: watchResult, late: late, recovered: recovered,
			readyEvent: ready, noPRReason: noPRReason(*noPR, *reason),
		})
	}
	return a.escalateReport(ctx, j, *report, *question, body, digest, late)
}

// recordedReadyEvent returns the READY event id the job's emit recorded in
// its dir, or "" when there is nothing usable: no record, a record a
// superseded or revoked attempt wrote, or a READY a completion already
// claimed for a different report or question. The record pairs one READY
// with the result it announced, so a later distinct completion goes out on
// its own instead of folding into the READY's inbox item again (hk 7014).
func (a *App) recordedReadyEvent(j Job, digest, question string) string {
	record, ok := laneevent.ReadReadyEvent(filepath.Join(a.Jobs, j.ID))
	if !ok {
		return ""
	}
	if _, err := jobowner.ProducerEpoch(a.Jobs, j.ID, record.Epoch, 0); err != nil {
		a.warn("ready event record ignored for job %s: %v", j.ID, err)
		return ""
	}
	for _, ev := range j.Events {
		if ev.Kind != "job.completed" {
			continue
		}
		claim := str(ev.Payload, "result_id")
		if claim == "" {
			// The flat emit form (`panewire emit --kind job.completed`) keeps
			// result_id at top level and names its report by path, not
			// digest: a claim it made cannot be compared to this report, so
			// it consumes the id.
			if ev.ResultID == record.ID {
				return ""
			}
			continue
		}
		if claim == record.ID &&
			(str(ev.Payload, "report_sha256") != digest || str(ev.Payload, "question") != question) {
			return ""
		}
	}
	return record.ID
}

func readResult(path string) (json.RawMessage, error) {
	if e := noSymlinks(path); e != nil {
		return nil, e
	}
	// Read at most one byte past the limit: the watcher runs this on any
	// worker-written findings.json, which must not be loaded whole.
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	body, e := io.ReadAll(io.LimitReader(f, 64<<10+1))
	if e != nil {
		return nil, e
	}
	if len(body) > 64<<10 {
		return nil, fail(exitUsage, "--result exceeds 64 KiB")
	}
	var v any
	if e := json.Unmarshal(body, &v); e != nil {
		return nil, fail(exitUsage, "--result is not valid JSON: %v", e)
	}
	if _, ok := v.(map[string]any); !ok {
		return nil, fail(exitUsage, "--result must be a JSON object")
	}
	return json.RawMessage(body), nil
}

// watcherResultFile finds the result a finished pane filed in its job dir:
// findings.json, a reviewer's convention. The report's directory is checked
// first, where a reviewer writes it.
func watcherResultFile(jobs, id, report string) (string, string) {
	var candidates []string
	if report != "" {
		candidates = append(candidates, filepath.Join(filepath.Dir(report), "findings.json"))
	}
	candidates = append(candidates, filepath.Join(jobs, id, "findings.json"))
	seen := map[string]bool{}
	for _, path := range candidates {
		if seen[path] {
			continue
		}
		seen[path] = true
		info, e := os.Lstat(path)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil || !info.Mode().IsRegular() {
			return "", "result is not a regular file"
		}
		return path, ""
	}
	return "", ""
}

// sameJSONValue compares two decoded JSON values: key order, whitespace and
// number spelling do not matter.
func sameJSONValue(x, y any) bool {
	cx, ok := canonicalJSON(x)
	if !ok {
		return false
	}
	cy, ok := canonicalJSON(y)
	return ok && cx == cy
}

func canonicalJSON(v any) (string, bool) {
	b, e := json.Marshal(v)
	if e != nil {
		return "", false
	}
	var decoded any
	if e := json.Unmarshal(b, &decoded); e != nil {
		return "", false
	}
	b, e = json.Marshal(decoded)
	if e != nil {
		return "", false
	}
	return string(b), true
}

// releaseQuota releases the quota rows the captured attempt acquired: each row
// records the grant epoch it was acquired under (hk 5294), and only a row of
// j's epoch is released, whichever grant the job holds now. After A1→B2→A3 the
// epoch-1 attempt's release leaves the epoch-3 attempt's row alone, and the
// other way round.
//
// A row with no epoch was written before epochs were recorded and cannot be
// told apart from a newer attempt's. Every caller is ending its attempt, some
// before the final end event is written (a close intent, a hub close), so the
// row is released when j is still the job's current attempt and no revocation
// stands; a delayed watcher of an older attempt, for a job that has since
// started again, leaves it.
func (a *App) releaseQuota(ctx context.Context, j Job) error {
	pools, err := a.ledger().QuotaPools(ctx, j.ID)
	if err != nil {
		return ledgerFail(err, "status")
	}
	if len(pools) == 0 {
		return nil
	}
	epoch := j.OwnerEpoch
	if epoch == 0 {
		epoch = 1
	}
	// Asked only for a row with no epoch. A ledger that cannot be read does not
	// prove the job ended: the row is kept for gc.
	terminal := func() bool {
		current, err := a.job(j.ID)
		if err != nil {
			a.warn("quota without a recorded epoch retained for job %s: ledger unreadable: %v", j.ID, err)
			return false
		}
		ending, now := viewLedger(j.Events), viewLedger(current.Events)
		return ending.Attempt == now.Attempt && !now.Revoked
	}
	for _, pool := range pools {
		if pool == "" {
			return fail(exitStateConflict, "invalid quota record")
		}
		if _, err := a.ledger().ReleaseQuotaPoolEpoch(ctx, j.ID, pool, epoch, terminal); err != nil {
			return ledgerFail(err, "release")
		}
	}
	return nil
}
func (a *App) restore(ctx context.Context, j Job) error {
	unlock, e := LockJobEndContext(ctx, filepath.Join(a.Jobs, j.ID))
	if e != nil {
		return e
	}
	defer unlock()
	// Re-read after waiting: the reap may already have ended this attempt.
	j, e = a.job(j.ID)
	if e != nil {
		return e
	}
	d, e := a.durable(ctx, j.ID)
	if e != nil {
		return e
	}
	if d.State != "released" {
		return fail(exitUsage, "restore requires released job")
	}
	agents, e := a.agents(ctx)
	if e != nil {
		return e
	}
	found := 0
	for _, ag := range agents {
		if ag.Pane == j.Pane {
			if ag.Tab != j.Tab || ag.Name != j.Label || !liveStatus(ag.Status) {
				return fail(exitUsage, "restore pane identity or liveness mismatch")
			}
			found++
		}
	}
	if found != 1 || j.Pane == "" || j.Tab == "" {
		return fail(exitUsage, "restore requires one verified existing pane")
	}
	role := "implementer"
	if j.Role == "builder" {
		role = "builder"
	}
	claim := arbiter.Claim{ReclaimReleased: true, Job: j.ID, Lane: j.Owner, AgentLabel: j.Label, T: j.T, Role: role, TaskID: j.Task}
	if role == "builder" {
		claim.ParentLane = j.Parent
	}
	if _, e = a.ledger().Claim(ctx, claim); e != nil {
		return ledgerFail(e, "claim")
	}
	if e = a.event(ctx, j.ID, "job.spawned", j.Receipt); e != nil {
		return fail(exitFailure, "job reclaimed; restoring receipt failed: %v", e)
	}
	if e = a.startWatch(j.ID); e != nil {
		return e
	}
	fmt.Fprintf(a.Out, "OK job=%s restored pane=%s tab=%s label=%s\n", j.ID, j.Pane, j.Tab, j.Label)
	return nil
}
func liveStatus(s string) bool { return s == "working" || s == "idle" || s == "done" }

// newestReport picks the most recently modified report*.md in dir. Equal
// modification times fall back to lexical name order so the choice is stable;
// files that vanish between the glob and the stat are skipped.
func newestReport(dir string) string {
	type candidate struct {
		path string
		mod  time.Time
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "report*.md"))
	var found []candidate
	for _, m := range matches {
		if st, e := os.Stat(m); e == nil {
			found = append(found, candidate{m, st.ModTime()})
		}
	}
	if len(found) == 0 {
		return ""
	}
	slices.SortStableFunc(found, func(x, y candidate) int {
		if c := y.mod.Compare(x.mod); c != 0 {
			return c
		}
		return strings.Compare(x.path, y.path)
	})
	return found[0].path
}
