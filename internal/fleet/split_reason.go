package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/handoffkeep/client"
)

// A split reason (hk 9190) is the operator's answer to "why can this task not
// be split?" for a spawn bound to an hk task. The submitting host keeps it in
// hk, one document per task, and `panewire split-reasons` counts the spawns in
// a window. The rule that asks for a reason is split_check.go (hk 9188).

// splitReasonSchema is the body schema of a spawn-split-reason/<task> document.
const splitReasonSchema = "spawn-split-reason/v1"

// splitReasonKeyPrefix starts every split-reason document key; the key is the
// prefix followed by the task id.
const splitReasonKeyPrefix = "spawn-split-reason/"

// splitReasonKey matches a task's split-reason key. A key with more path after
// the id is not one, and the count ignores it.
var splitReasonKey = regexp.MustCompile(`^spawn-split-reason/[0-9]+$`)

// splitReasonTaskID is the form --task takes for a task id.
var splitReasonTaskID = regexp.MustCompile(`^[0-9]+$`)

// splitReasonListLimit is the most documents one list reads: hk's maximum.
const splitReasonListLimit = 1000

// splitReasonRefusal is a split reason this host refuses to record or count. It
// is not an hk failure, so it prints as its own text.
type splitReasonRefusal string

func (r splitReasonRefusal) Error() string { return string(r) }

var (
	errSplitReasonUnreadable = splitReasonRefusal("stored document is not a spawn-split-reason/v1 record")
	errSplitReasonTaskID     = splitReasonRefusal("task id is not a number")
)

// splitReasonDoc is the body of spawn-split-reason/<task>.
type splitReasonDoc struct {
	Schema   string             `json:"schema"`
	Task     int64              `json:"task"`
	Project  string             `json:"project"`
	Expected *string            `json:"expected"`
	Reasons  []splitReasonEntry `json:"reasons"`
	Spawns   []splitReasonSpawn `json:"spawns"`
}

// splitReasonEntry is one reason, recorded when it differs from the latest
// reason of the task, with the time and job that gave it.
type splitReasonEntry struct {
	Text string `json:"text"`
	At   string `json:"at"`
	Job  string `json:"job"`
}

// splitReasonSpawn is one spawn the task took while a split reason was on it.
// Request is the hub request id the spawn was submitted under: a replay of the
// same command carries the same id, so it is recorded once.
type splitReasonSpawn struct {
	Job     string `json:"job"`
	At      string `json:"at"`
	Role    string `json:"role"`
	Request string `json:"request"`
}

// splitReasonWriteAttempts bounds the read, append, write and read-back cycle a
// spawn runs when another writer replaces the document under it. hk's document
// PUT is an unconditional upsert, so a write can be lost to a concurrent one.
const splitReasonWriteAttempts = 3

// errSplitReasonNotConfirmed is a write whose read-back never showed the spawn.
var errSplitReasonNotConfirmed = splitReasonRefusal(fmt.Sprintf("write not confirmed after %d attempts; another writer kept replacing the document", splitReasonWriteAttempts))

// errSplitReasonFullPage is a count that cannot be complete: hk answers at most
// splitReasonListLimit documents in key order and has no cursor here.
var errSplitReasonFullPage = splitReasonRefusal(fmt.Sprintf("hk returned a full page of %d documents; the count cannot be complete", splitReasonListLimit))

// recordSplitReason writes the spawn into its task's split-reason document
// (hk 9190). The submitting host calls it after the local validation and before
// the hub request, with the request id the spawn is submitted under and what
// checkSplitReason found. Without --task, or without both --split-reason and a
// stored reason the check relies on, it does nothing and makes no hk call. Any
// failure fails open: one stderr line names the task and the error, and the
// spawn goes on exactly as it would without the flag.
func (a *App) recordSplitReason(ctx context.Context, s Spawn, requestID string, check splitReasonCheck) {
	if !check.records(s) {
		return
	}
	if err := a.writeSplitReason(ctx, s, requestID, check.task); err != nil {
		fmt.Fprintf(a.Err, "split-reason not recorded for task %s: %s\n", s.Task, splitReasonErrText(err))
	}
}

// splitReasonErrText is the text of a failed split-reason step: a refusal of
// this host as it reads, an hk failure as hk's CLI printed it.
func splitReasonErrText(err error) string {
	var refusal splitReasonRefusal
	if errors.As(err, &refusal) {
		return err.Error()
	}
	return hkErrText(err)
}

// writeSplitReason takes the task's project and expected duration from known,
// or reads the task when known is nil, then adds this spawn to the task's document and puts it back as a note bound to
// the task. A reason equal to the latest one is not appended again. A spawn
// already in the document under the same request id is not appended again, so
// a replay records it once. After each put it reads the document back and runs
// the cycle again if this spawn is missing, which repairs a write that another
// writer replaced. It cannot close the window in which a concurrent writer
// replaces the document after the read-back; only a conditional hk write can.
func (a *App) writeSplitReason(ctx context.Context, s Spawn, requestID string, known *client.Task) error {
	if !splitReasonTaskID.MatchString(s.Task) {
		return errSplitReasonTaskID
	}
	id, err := strconv.ParseInt(s.Task, 10, 64)
	if err != nil {
		return errSplitReasonTaskID
	}
	task := strconv.FormatInt(id, 10)
	if known == nil {
		t, err := hkGetTask(ctx, task)
		if err != nil {
			return err
		}
		known = &t
	}
	key := splitReasonKeyPrefix + task
	for attempt := 0; attempt < splitReasonWriteAttempts; attempt++ {
		rec, err := readSplitReasonDocument(ctx, key, id)
		if err != nil {
			return err
		}
		if splitReasonHasRequest(rec, requestID) {
			return nil
		}
		appendSplitReason(&rec, *known, s, requestID, a.Now().UTC().Format(time.RFC3339Nano))
		body, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		if err := hkPutDocument(ctx, client.Document{Key: key, Kind: "note", TaskID: &id, Body: string(body)}); err != nil {
			return err
		}
		back, err := readSplitReasonDocument(ctx, key, id)
		if err != nil {
			return err
		}
		if splitReasonHasRequest(back, requestID) {
			return nil
		}
	}
	return errSplitReasonNotConfirmed
}

// readSplitReasonDocument reads the task's document, or an empty record when hk
// has none. A stored document that is not a v1 record is errSplitReasonUnreadable.
func readSplitReasonDocument(ctx context.Context, key string, id int64) (splitReasonDoc, error) {
	doc, err := hkGetDocument(ctx, key)
	if errors.Is(err, errHKNotFound) {
		return splitReasonDoc{Schema: splitReasonSchema, Task: id, Reasons: []splitReasonEntry{}, Spawns: []splitReasonSpawn{}}, nil
	}
	if err != nil {
		return splitReasonDoc{}, err
	}
	rec, _, ok := readSplitReason(doc.Body)
	if !ok {
		return splitReasonDoc{}, errSplitReasonUnreadable
	}
	return rec, nil
}

// splitReasonHasRequest reports whether a spawn under the request id is recorded.
func splitReasonHasRequest(rec splitReasonDoc, requestID string) bool {
	for _, sp := range rec.Spawns {
		if sp.Request == requestID {
			return true
		}
	}
	return false
}

// appendSplitReason adds the spawn to rec: the task's project and expected
// duration, the reason when the spawn gives one that differs from the latest,
// and the spawn.
func appendSplitReason(rec *splitReasonDoc, t client.Task, s Spawn, requestID, now string) {
	rec.Project = hkTaskProject(t)
	rec.Expected = t.Expected
	text := splitReasonText(strings.TrimSpace(s.SplitReason))
	if n := len(rec.Reasons); text != "" && (n == 0 || rec.Reasons[n-1].Text != text) {
		rec.Reasons = append(rec.Reasons, splitReasonEntry{Text: text, At: now, Job: s.Job})
	}
	rec.Spawns = append(rec.Spawns, splitReasonSpawn{Job: s.Job, At: now, Role: firstNonempty(s.Role, "implementer"), Request: requestID})
}

// previewSplitReason is the dry run's word on the split reason: it applies the
// rule, names the task it would record for and writes nothing (hk 9190, 9188).
// The error is the rule's refusal.
func (a *App) previewSplitReason(ctx context.Context, s Spawn) error {
	check, err := a.checkSplitReason(ctx, s)
	if err != nil || !check.records(s) {
		return err
	}
	stored := ""
	if check.stored {
		stored = " (stored reason)"
	}
	fmt.Fprintf(a.Out, "split-reason: would record for task %s%s\n", s.Task, stored)
	return nil
}

// readSplitReason parses a stored split-reason body and the times of its
// spawns. ok is false when the body does not parse, names another schema, or
// holds a spawn time that is not RFC 3339.
func readSplitReason(body string) (splitReasonDoc, []time.Time, bool) {
	var rec splitReasonDoc
	if json.Unmarshal([]byte(body), &rec) != nil || rec.Schema != splitReasonSchema {
		return rec, nil, false
	}
	times := make([]time.Time, 0, len(rec.Spawns))
	for _, sp := range rec.Spawns {
		at, err := time.Parse(time.RFC3339, sp.At)
		if err != nil {
			return rec, nil, false
		}
		times = append(times, at)
	}
	return rec, times, true
}

// splitReasonProject is one hk project's spawns in the window.
type splitReasonProject struct {
	Project string            `json:"project"`
	Spawns  int               `json:"spawns"`
	Tasks   []splitReasonTask `json:"tasks"`
}

// splitReasonTask is one task with spawns in the window.
type splitReasonTask struct {
	Task     int64   `json:"task"`
	Expected *string `json:"expected"`
	Spawns   int     `json:"spawns"`
	Reason   string  `json:"reason"`
}

// splitReasonCount is what `panewire split-reasons` reports, in text or as JSON.
type splitReasonCount struct {
	WindowStart time.Time            `json:"window_start"`
	WindowEnd   time.Time            `json:"window_end"`
	Projects    []splitReasonProject `json:"projects"`
	Unreadable  []string             `json:"unreadable"`
}

// splitReasonsCmd is `panewire split-reasons [--since DURATION] [--json]`, the
// read-only weekly count (hk 9190).
func (a *App) splitReasonsCmd(ctx context.Context, args []string) error {
	f := flags("split-reasons")
	since := f.String("since", "168h", "window length as a Go duration")
	asJSON := f.Bool("json", false, "print the count as one JSON object")
	if e := f.Parse(args); e != nil {
		return fail(exitUsage, "%v", e)
	}
	if f.NArg() != 0 {
		return fail(exitUsage, "unexpected split-reasons arguments")
	}
	window, e := time.ParseDuration(*since)
	if e != nil || window <= 0 {
		return fail(exitUsage, "--since needs a positive duration such as 168h")
	}
	end := a.Now()
	count, e := countSplitReasons(ctx, end.Add(-window), end)
	if e != nil {
		return fail(exitConfig, "split-reasons: %s", splitReasonErrText(e))
	}
	if *asJSON {
		b, e := json.MarshalIndent(count, "", "  ")
		if e != nil {
			return e
		}
		fmt.Fprintln(a.Out, string(b))
		return nil
	}
	writeSplitReasonText(a.Out, count)
	return nil
}

// countSplitReasons reads every split-reason document and counts the spawns
// whose time is inside [start, end]. A document that does not parse is listed
// as unreadable and does not fail the count; an hk failure does.
func countSplitReasons(ctx context.Context, start, end time.Time) (splitReasonCount, error) {
	out := splitReasonCount{WindowStart: start, WindowEnd: end, Projects: []splitReasonProject{}, Unreadable: []string{}}
	docs, err := hkDocumentList(ctx, splitReasonKeyPrefix, splitReasonListLimit)
	if err != nil {
		return out, err
	}
	if len(docs) >= splitReasonListLimit {
		return out, errSplitReasonFullPage
	}
	var keys []string
	for _, d := range docs {
		if splitReasonKey.MatchString(d.Key) {
			keys = append(keys, d.Key)
		}
	}
	sort.Strings(keys)
	byProject := map[string]*splitReasonProject{}
	for _, key := range keys {
		doc, err := hkGetDocument(ctx, key)
		if errors.Is(err, errHKNotFound) {
			continue
		}
		if err != nil {
			return out, err
		}
		rec, times, ok := readSplitReason(doc.Body)
		task, idErr := strconv.ParseInt(strings.TrimPrefix(key, splitReasonKeyPrefix), 10, 64)
		if !ok || idErr != nil {
			out.Unreadable = append(out.Unreadable, key)
			continue
		}
		n := 0
		for _, at := range times {
			if !at.Before(start) && !at.After(end) {
				n++
			}
		}
		if n == 0 {
			continue
		}
		p := byProject[rec.Project]
		if p == nil {
			p = &splitReasonProject{Project: rec.Project, Tasks: []splitReasonTask{}}
			byProject[rec.Project] = p
		}
		p.Spawns += n
		p.Tasks = append(p.Tasks, splitReasonTask{Task: task, Expected: rec.Expected, Spawns: n, Reason: latestSplitReason(rec.Reasons)})
	}
	for _, p := range byProject {
		sort.Slice(p.Tasks, func(i, j int) bool { return p.Tasks[i].Task < p.Tasks[j].Task })
		out.Projects = append(out.Projects, *p)
	}
	sort.Slice(out.Projects, func(i, j int) bool { return out.Projects[i].Project < out.Projects[j].Project })
	return out, nil
}

// latestSplitReason is the reason the task most recently recorded.
func latestSplitReason(reasons []splitReasonEntry) string {
	if n := len(reasons); n > 0 {
		return reasons[n-1].Text
	}
	return ""
}

// writeSplitReasonText prints one block per project, then the unreadable keys.
// A reason is shown on one line whatever whitespace it holds.
func writeSplitReasonText(w io.Writer, c splitReasonCount) {
	if len(c.Projects) == 0 && len(c.Unreadable) == 0 {
		fmt.Fprintln(w, "no split-reason spawns in the window")
	}
	for _, p := range c.Projects {
		name := p.Project
		if name == "" {
			name = "(none)"
		}
		fmt.Fprintf(w, "project %s: %d spawns, %d tasks\n", name, p.Spawns, len(p.Tasks))
		for _, t := range p.Tasks {
			expected := "-"
			if t.Expected != nil && *t.Expected != "" {
				expected = *t.Expected
			}
			fmt.Fprintf(w, "  task %d expected %s spawns %d reason: %s\n", t.Task, expected, t.Spawns, strings.Join(strings.Fields(t.Reason), " "))
		}
	}
	for _, key := range c.Unreadable {
		fmt.Fprintf(w, "unreadable: %s\n", key)
	}
}
