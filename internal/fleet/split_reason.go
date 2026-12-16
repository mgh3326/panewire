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
// a window. Nothing here refuses a spawn; the rule that asks for a reason is a
// later change (hk 9188).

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

// splitReasonEntry is one distinct reason, with when it was first given and by
// which job.
type splitReasonEntry struct {
	Text string `json:"text"`
	At   string `json:"at"`
	Job  string `json:"job"`
}

// splitReasonSpawn is one spawn the task took while a split reason was on it.
type splitReasonSpawn struct {
	Job  string `json:"job"`
	At   string `json:"at"`
	Role string `json:"role"`
}

// recordSplitReason writes the spawn's split reason into its task's hk document
// (hk 9190). The submitting host calls it after the local validation and before
// the hub request. Without --split-reason or --task it does nothing and makes no
// hk call. Any failure fails open: one stderr line names the task and the error,
// and the spawn goes on exactly as it would without the flag.
func (a *App) recordSplitReason(ctx context.Context, s Spawn) {
	if strings.TrimSpace(s.SplitReason) == "" || s.Task == "" {
		return
	}
	if err := a.writeSplitReason(ctx, s); err != nil {
		text := hkErrText(err)
		var refusal splitReasonRefusal
		if errors.As(err, &refusal) {
			text = err.Error()
		}
		fmt.Fprintf(a.Err, "split-reason not recorded for task %s: %s\n", s.Task, text)
	}
}

// writeSplitReason reads the task for its project and expected duration, adds
// this spawn to the task's document, and puts the document back as a note bound
// to the task. A reason equal to the latest one is not appended again; every
// spawn is.
func (a *App) writeSplitReason(ctx context.Context, s Spawn) error {
	if !splitReasonTaskID.MatchString(s.Task) {
		return errSplitReasonTaskID
	}
	id, err := strconv.ParseInt(s.Task, 10, 64)
	if err != nil {
		return errSplitReasonTaskID
	}
	task := strconv.FormatInt(id, 10)
	t, err := hkGetTask(ctx, task)
	if err != nil {
		return err
	}
	key := splitReasonKeyPrefix + task
	rec := splitReasonDoc{Schema: splitReasonSchema, Task: id}
	doc, err := hkGetDocument(ctx, key)
	switch {
	case errors.Is(err, errHKNotFound):
	case err != nil:
		return err
	default:
		prior, _, ok := readSplitReason(doc.Body)
		if !ok {
			return errSplitReasonUnreadable
		}
		rec = prior
	}
	now := a.Now().UTC().Format(time.RFC3339)
	text := splitReasonText(strings.TrimSpace(s.SplitReason))
	rec.Project = hkTaskProject(t)
	rec.Expected = t.Expected
	if n := len(rec.Reasons); n == 0 || rec.Reasons[n-1].Text != text {
		rec.Reasons = append(rec.Reasons, splitReasonEntry{Text: text, At: now, Job: s.Job})
	}
	rec.Spawns = append(rec.Spawns, splitReasonSpawn{Job: s.Job, At: now, Role: firstNonempty(s.Role, "implementer")})
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return hkPutDocument(ctx, client.Document{Key: key, Kind: "note", TaskID: &id, Body: string(body)})
}

// previewSplitReason is the dry run's word on the split reason: it names the
// task it would record for and writes nothing (hk 9190).
func (a *App) previewSplitReason(s Spawn) {
	if strings.TrimSpace(s.SplitReason) == "" || s.Task == "" {
		return
	}
	fmt.Fprintf(a.Out, "split-reason: would record for task %s\n", s.Task)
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
		return fail(exitConfig, "split-reasons: %s", hkErrText(e))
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
