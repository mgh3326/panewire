package panewire

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/textbound"
)

// A job id an earlier job holds is refused before placement, by the dry run and
// by the submit alike. The refusal names that job (its task, state and time) and
// a free name when the request's task differs. See docs/hub-spawn-operations.md,
// "A job id an earlier job holds" (hk 12606).

// jobUsedFix is the fix a refused job id carries. It does not change with the
// facts: the name offered is the way to proceed.
const jobUsedFix = "inspect the existing job; use a new job id for independent work"

// jobUsedTries is how many candidate names are read before none is offered:
// <job>-<task>, then with -2 and -3.
const jobUsedTries = 3

// usedJob is what the hub knows of the earlier job holding a job id. A field it
// does not know is empty, and is then left out of the refusal.
type usedJob struct{ task, state, at string }

// usedFromRecord reads the facts of an hk job record: its task_id, its state,
// and claimed_at (else created_at) as RFC 3339 in UTC.
func usedFromRecord(record map[string]any) usedJob {
	used := usedJob{}
	used.state, _ = record["state"].(string)
	switch task := record["task_id"].(type) {
	case float64:
		used.task = strconv.FormatFloat(task, 'f', -1, 64)
	case string:
		used.task = task
	}
	for _, key := range []string{"claimed_at", "created_at"} {
		if at, ok := recordTimeUTC(record[key]); ok {
			used.at = at
			break
		}
	}
	return used
}

// recordTimeUTC reads an RFC 3339 timestamp from an hk record and renders it in
// UTC at second precision. Anything else is not a time.
func recordTimeUTC(value any) (string, bool) {
	text, ok := value.(string)
	if !ok {
		return "", false
	}
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return "", false
	}
	return at.UTC().Format(time.RFC3339), true
}

// usedFromOperation reads the facts of the operation whose reservation holds the
// job id: its task, its public status and its creation time.
func usedFromOperation(op hubSpawnTask) usedJob {
	used := usedJob{state: spawnPublicStatus(op.Status)}
	if spawn, err := storedSpawn(op.Request); err == nil {
		used.task = spawn.Task
	}
	if !op.Created.IsZero() {
		used.at = op.Created.UTC().Format(time.RFC3339)
	}
	return used
}

// jobUsedName is the candidate name for job when the earlier job's task is not
// the request's: job-task, with -2 or -3 after the task on a later attempt. The
// base is cut so the whole name fits 32 characters, without a trailing - or _.
func jobUsedName(job, task string, attempt int) string {
	suffix := "-" + task
	if attempt > 1 {
		suffix += "-" + strconv.Itoa(attempt)
	}
	base := job
	if limit := 32 - len(suffix); len(base) > limit {
		base = strings.TrimRight(textbound.PrefixWithin(base, max(limit, 0)), "-_")
	}
	return base + suffix
}

// freeJobName returns the first candidate name for job that hk and the hub's
// reservations both leave free. A failed read gives none: nothing is offered
// that was not checked.
func (h *HubServer) freeJobName(ctx context.Context, app *fleet.App, job, task string) (string, bool) {
	if h.inbox == nil {
		return "", false
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for attempt := 1; attempt <= jobUsedTries; attempt++ {
		name := jobUsedName(job, task, attempt)
		if !fleet.ValidAgentName(name) {
			continue
		}
		_, exists, err := app.ExistingJob(readCtx, name)
		if err != nil {
			return "", false
		}
		if exists {
			continue
		}
		reserved, err := h.inbox.store.spawnJobReserved(readCtx, name)
		if err != nil {
			return "", false
		}
		if !reserved {
			return name, true
		}
	}
	return "", false
}

// jobUsedFields is what a refusal of a used job id adds to its body: the job,
// and the facts of the earlier job that are known. A free name is offered only
// when the earlier job's task is known, differs from the request's, and the
// request has a task: for the same task the live job may be the earlier one, and
// a new name would start the work twice.
func (h *HubServer) jobUsedFields(ctx context.Context, app *fleet.App, spawn fleet.Spawn, used usedJob) map[string]string {
	fields := map[string]string{"job": spawn.Job}
	if used.task != "" {
		fields["used_by_task"] = used.task
	}
	if used.state != "" {
		fields["used_state"] = used.state
	}
	if used.at != "" {
		fields["used_at"] = used.at
	}
	if used.task != "" && spawn.Task != "" && used.task != spawn.Task {
		if free, ok := h.freeJobName(ctx, app, spawn.Job, spawn.Task); ok {
			fields["free_job"] = free
		}
	}
	return fields
}

// jobUsedBody is the 409 body a dry run or a submit gives for a job id an
// earlier job holds.
func (h *HubServer) jobUsedBody(ctx context.Context, app *fleet.App, spawn fleet.Spawn, used usedJob) map[string]string {
	body := map[string]string{"error": "job_already_claimed", "fix": jobUsedFix}
	for key, value := range h.jobUsedFields(ctx, app, spawn, used) {
		body[key] = value
	}
	return body
}

// withJobHolder adds the facts of the operation whose reservation holds spawn's
// job id to body, when one does. Without such a reservation, or when the read
// fails, body is returned as it is.
func (h *HubServer) withJobHolder(ctx context.Context, app *fleet.App, spawn fleet.Spawn, body map[string]string) map[string]string {
	if h.inbox == nil {
		return body
	}
	holder, held, err := h.inbox.store.spawnJobHolder(ctx, spawn.Job)
	if err != nil || !held {
		return body
	}
	for key, value := range h.jobUsedFields(ctx, app, spawn, usedFromOperation(holder)) {
		body[key] = value
	}
	return body
}
