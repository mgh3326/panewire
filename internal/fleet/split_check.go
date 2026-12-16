package fleet

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/handoffkeep/client"
)

// The split reason rule (hk 9188, operator decision 594): a worker spawn bound
// to an hk task expected to take a day or more goes ahead only when a reason
// why the ticket cannot be split is on record. Only the submitting host asks;
// the hub and the nodes do not run this. docs/config.md, Split reason.

// splitReasonRequiredFrom is the expected duration from which the rule applies.
const splitReasonRequiredFrom = 24 * time.Hour

// splitReasonRequiredText is the refusal, filled with the task id and the
// task's expected duration. refusal.go matches its --split-reason.
const splitReasonRequiredText = "refused: hk task %s expects %s, one day or more (decision 594): add --split-reason '<why this ticket cannot be split>' once; later spawns of this task reuse it"

// errSplitReasonOtherTask is a task read that answered for another task.
var errSplitReasonOtherTask = splitReasonRefusal("task response ID mismatch")

// splitReasonCheck is what the rule tells the record step. The zero value
// leaves the record step to --split-reason alone.
type splitReasonCheck struct {
	// task is the task the check read, so the record step does not read it
	// again; nil when the check read none.
	task *client.Task
	// stored records a spawn without --split-reason under the task's stored
	// reason.
	stored bool
	// skipped is a task read that failed or answered for another task: the
	// spawn's one line is printed and nothing is recorded.
	skipped bool
}

// checkSplitReason applies the rule. It covers an implementer spawn with
// --task whose task is not research and expects a day or more; any other spawn
// passes, and one by another role or without --task makes no hk call. The
// error is the refusal. A saved submission is never refused. An hk failure
// never refuses either: one stderr line says the check was skipped.
func (a *App) checkSplitReason(ctx context.Context, s Spawn) (splitReasonCheck, error) {
	var check splitReasonCheck
	if s.Task == "" || firstNonempty(s.Role, "implementer") != "implementer" {
		return check, nil
	}
	id, t, err := splitReasonReadTask(ctx, s.Task)
	if err != nil {
		a.splitReasonCheckSkipped(s.Task, err)
		check.skipped = true
		return check, nil
	}
	check.task = &t
	expected, _ := taskExpected(t)
	if t.Kind == "research" || expected < splitReasonRequiredFrom || strings.TrimSpace(s.SplitReason) != "" {
		return check, nil
	}
	task := strconv.FormatInt(id, 10)
	rec, err := readSplitReasonDocument(ctx, splitReasonKeyPrefix+task, id)
	if err != nil {
		a.splitReasonCheckSkipped(s.Task, err)
		return check, nil
	}
	receipt := a.hasSubmissionReceipt(s.Job)
	if !splitReasonStored(rec) {
		// A replay of an accepted request must reach the hub's idempotent
		// lookup even if the task has changed since, as in submitPreflight.
		// saveSubmission still refuses a command that differs from the saved
		// one before anything is sent.
		if receipt {
			return check, nil
		}
		return check, fail(exitUsage, splitReasonRequiredText, task, *t.Expected)
	}
	// A replay adds no spawn from the stored reason: it records only when
	// --split-reason is given, and that path dedupes by request id.
	check.stored = !receipt
	return check, nil
}

// splitReasonStored reports whether rec holds a reason: an entry whose text is
// not blank. A document whose entries are all blank holds no reason.
func splitReasonStored(rec splitReasonDoc) bool {
	for _, r := range rec.Reasons {
		if strings.TrimSpace(r.Text) != "" {
			return true
		}
	}
	return false
}

// splitReasonReadTask reads the task --task names. The id is normalized first
// ("0042" is task 42), so the answer's identity can be held against it: another
// task's kind and expected duration must not decide this spawn.
func splitReasonReadTask(ctx context.Context, task string) (int64, client.Task, error) {
	id, err := hkTaskID(task)
	if err != nil {
		return 0, client.Task{}, err
	}
	want := strconv.FormatInt(id, 10)
	t, err := hkGetTask(ctx, want)
	if err == nil && !hkTaskIDIs(t, want) {
		err = errSplitReasonOtherTask
	}
	return id, t, err
}

func (a *App) splitReasonCheckSkipped(task string, err error) {
	fmt.Fprintf(a.Err, "split-reason check skipped for task %s: %s\n", task, splitReasonErrText(err))
}

// records reports whether the spawn goes into its task's split-reason document.
func (c splitReasonCheck) records(s Spawn) bool {
	return !c.skipped && s.Task != "" && (c.stored || strings.TrimSpace(s.SplitReason) != "")
}
