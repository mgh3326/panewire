package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/jobowner"
)

type Event struct {
	Kind string `json:"kind"`
	// Type is the kind of a hub revocation record, which the node writes
	// with no kind field (writeHubRevocation); events reads it as the kind.
	Type string `json:"type"`
	// Epoch is a hub revocation record's ownership epoch: the hub reassigned
	// the job, so this node no longer owns its shared terminal record.
	Epoch     uint64         `json:"epoch"`
	CreatedAt string         `json:"created_at"`
	TS        string         `json:"ts"`
	Payload   map[string]any `json:"payload"`
	// ResultID is the flat result_id a `panewire emit` job.* record stores at
	// top level; envelope events carry it inside Payload instead.
	ResultID string `json:"result_id"`
	// ReportPath is the flat report_path of a job.* record with no payload, such
	// as the copy `panewire emit` files for the relay.
	ReportPath string `json:"report_path"`
	// Outcome is the flat outcome a `panewire job close` record carries
	// (completed, abandoned or superseded); other events leave it empty.
	Outcome string `json:"outcome"`
	when    time.Time
	mtime   time.Time
	name    string
}
type Job struct {
	ID                                                                                                string
	Owner, Parent, Role, Label, Pane, Tab, Task, Family, Profile, Effort, Report, HubLane, Machine, T string
	Keep, Terminal, Reaped                                                                            bool
	// Reassigned is whether a hub revocation record (hubRevocation) stands in
	// the job's current attempt, in ledger sequence order (viewLedger):
	// the hub gave the job to another node, so the shared hk record is that
	// node's. It outlives a later local end or reprompt of this node's pane and
	// is cleared only by a new claim or spawn. A writer of that record asks
	// hubReassigned, which reads the ledger again, not this snapshot.
	Reassigned bool
	// OwnerEpoch is the local hub grant when this job snapshot was read.
	OwnerEpoch uint64
	// SpawnRole is the role the job.spawned receipt names (reviewer, consult, ...).
	// The claim records only implementer or builder, so the role a quota stop is
	// handled by comes from here (QuotaRole).
	SpawnRole string
	// Ended is the kind of the newest terminal event since the last claim,
	// spawn or reprompt; empty while the job is live.
	Ended string
	// Outcome is the outcome the newest terminal event declared, if it named
	// one (job close). Inherited is the job whose task the claim inherited
	// (--parent-job); both are empty when the events do not say.
	Outcome, Inherited string
	At                 time.Time
	Receipt            map[string]any
	Events             []Event
}

// revive clears the terminal state a later claim, spawn or reprompt supersedes.
// Ended and At then describe the job's current run only: At is the time of the
// newest terminal event that still stands, never one a revived job left behind.
func (j *Job) revive() { j.Terminal, j.Ended, j.Outcome, j.At = false, "", "", time.Time{} }

// hubRevocation reports whether ev is a hub revocation record: the type-only
// job.revoked that writeHubRevocation stores with the hub's ownership epoch,
// which no local end carries. The hub gave the job to another node, so this
// node must not write the shared hk record (#662 review, hk 5062).
func hubRevocation(ev Event) bool {
	return ev.Kind == "job.revoked" && ev.Kind == ev.Type && ev.Epoch > 0
}

// relayCopies marks, by index into events, each job.completed and job.escalate
// record that is the relay copy `panewire emit` files next to the ledger record
// it copies (emitRecord, emit.go, and docs/reps.md). A copy has no payload and
// is matched one to one with an earlier event of the same kind that has one. A
// payload-less event with no such earlier event left (an old ledger, or a
// completion only the emitter wrote) is not a copy: it stands for its own
// round, so no job loses one. Round counts (outcomeRounds, the -rN snapshot in
// lifecycle.go) count the events this marks false.
func relayCopies(events []Event) []bool {
	copies := make([]bool, len(events))
	open := map[string]int{}
	for i, ev := range events {
		if ev.Kind != "job.completed" && ev.Kind != "job.escalate" {
			continue
		}
		if ev.Payload != nil {
			open[ev.Kind]++
			continue
		}
		if open[ev.Kind] > 0 {
			open[ev.Kind]--
			copies[i] = true
		}
	}
	return copies
}

// hubReassigned reports whether the hub reassigned the job, by the ledger as
// it is now (the caller's snapshot is not consulted: it may predate the
// revocation, or be ordered by timestamps). A hub revocation is written without
// the job end lock (the dispatcher must not stall behind it), so a snapshot
// taken before a slow read can predate it: a writer of the shared hk record
// calls this immediately before the write. A ledger that cannot be read fails
// closed. The recheck narrows the window; the hub's own refusal to reassign a
// job with a non-final close action is the other fence (hk 4745).
func (a *App) hubReassigned(j Job) bool {
	reassigned, err := a.checkHubReassignment(j)
	return err != nil || reassigned
}

func (a *App) checkHubReassignment(j Job) (bool, error) {
	current, err := a.job(j.ID)
	if err != nil {
		a.warn("job %s: ledger unreadable before a shared hk write; the write is skipped: %v", j.ID, err)
		return false, err
	}
	return current.Reassigned, nil
}

// refuseReassigned is the refusal of a worker command (done, escalate) that
// would write the shared hk record of a job the hub gave to another node: its
// pane here is no longer the job's owner. The same job could not be read at
// all before #662, so the command failed the same way.
func (a *App) refuseReassigned(j Job) error {
	if a.hubReassigned(j) {
		return fail(exitStateConflict, "job %s was reassigned by the hub; its record belongs to the new owner", j.ID)
	}
	return nil
}

func (a *App) events(id string) ([]Event, error) {
	out, _, err := a.listEvents(id)
	return out, err
}

// listEvents is events that also reports how many entries, of any kind, the
// one listing of the events directory held.
func (a *App) listEvents(id string) ([]Event, int, error) {
	if !validID(id) {
		return nil, 0, fail(exitUsage, "invalid job id")
	}
	dir := filepath.Join(a.Jobs, id, "events")
	if e := noSymlinks(dir); e != nil {
		return nil, 0, e
	}
	entries, e := os.ReadDir(dir)
	if e != nil {
		return nil, 0, e
	}
	var out []Event
	for _, ent := range entries {
		if ent.Type()&os.ModeSymlink != 0 {
			return nil, 0, fail(exitStateConflict, "symlink event refused")
		}
		// A dot name is the ledger writer's unpublished temporary file
		// (arbiter writeArtifact ".tmp-*.json"), which another process (the
		// node recording a hub-close intent) may be writing or removing.
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".json" || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		info, e := ent.Info()
		if e != nil {
			return nil, 0, e
		}
		b, e := os.ReadFile(filepath.Join(dir, ent.Name()))
		if e != nil {
			return nil, 0, e
		}
		var ev Event
		if e = json.Unmarshal(b, &ev); e != nil {
			return nil, 0, fail(exitStateConflict, "unreadable job event %s", ent.Name())
		}
		if ev.Kind == "" && ev.Type == "job.revoked" {
			ev.Kind = ev.Type
		}
		if ev.Kind == "" {
			return nil, 0, fail(exitStateConflict, "event kind missing")
		}
		ev.name = ent.Name()
		ev.when = info.ModTime()
		ev.mtime = info.ModTime()
		for _, s := range []string{ev.CreatedAt, ev.TS} {
			if t, e := time.Parse(time.RFC3339Nano, s); e == nil {
				ev.when = t
				break
			}
		}
		out = append(out, ev)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].when.Equal(out[j].when) {
			if !out[i].mtime.Equal(out[j].mtime) {
				return out[i].mtime.Before(out[j].mtime)
			}
			return out[i].name < out[j].name
		}
		return out[i].when.Before(out[j].when)
	})
	return out, len(entries), nil
}
func (a *App) job(id string) (Job, error) {
	if !validID(id) {
		return Job{ID: id}, fail(exitUsage, "invalid job id")
	}
	epoch, err := jobowner.Epoch(a.Jobs, id)
	if err != nil {
		return Job{ID: id}, err
	}
	evs, err := a.events(id)
	if err != nil {
		return Job{ID: id, Events: evs}, err
	}
	j, err := foldJob(id, evs)
	if err != nil {
		return j, err
	}
	current, err := jobowner.Epoch(a.Jobs, id)
	if err != nil {
		return j, err
	}
	if current != epoch {
		return j, errors.New("job owner changed while reading ledger")
	}
	j.OwnerEpoch = epoch
	return j, nil
}

// foldJob builds the job from its events in ledger sequence order, never in
// timestamp order (ledgerView).
func foldJob(id string, evs []Event) (Job, error) {
	j := Job{ID: id, Events: evs}
	claimed := false
	// The fields the attempt decides (pane, receipt, report, role, end) are
	// folded in the view's sequence order, so a respawn stamped earlier by a
	// stepped clock is still the current attempt (hk 5224).
	for _, ev := range sequenceGroups(evs) {
		p := ev.Payload
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim":
			claimed = true
			j.Owner = str(p, "owner_lane")
			j.Parent = str(p, "parent_lane")
			if r := str(p, "role"); r != "" {
				if r == "builder" || j.Role == "" {
					j.Role = r
				}
			}
			j.Task = scalar(p["task_id"])
			j.Inherited = str(p, "task_inherited_from")
			j.T = str(p, "t_level")
			j.revive()
			j.Reaped = false
		case "job.spawned":
			j.Receipt = p
			j.SpawnRole = str(p, "role")
			j.Pane = str(p, "pane_id")
			j.Tab = str(p, "tab_id")
			j.Label = str(p, "label")
			if j.Label == "" {
				j.Label = str(p, "agent_label")
			}
			j.Family = str(p, "family")
			j.Profile = str(p, "profile")
			j.Effort = str(p, "effort")
			j.Report = str(p, "report")
			j.HubLane = str(p, "hub_lane")
			j.Machine = str(p, "hub_lane_machine")
			j.revive()
			j.Reaped = false
			if j.Task == "" {
				j.Task = scalar(p["task_id"])
			}
		case "job.lane_registered":
			// A takeover registers its lane after job.spawned, and the hub may
			// have moved a predecessor's row, so the recorded name is the
			// pane's route.
			if lane := str(p, "hub_lane"); lane != "" {
				j.HubLane = lane
			}
			if machine := str(p, "hub_lane_machine"); machine != "" {
				j.Machine = machine
			}
		case "job.reprompted":
			j.revive()
		case "job.completed", "job.joined", "job.revoked", "job.handed_off", "job.lost":
			j.Terminal, j.Ended = true, ev.Kind
			j.Outcome = firstNonempty(ev.Outcome, str(p, "outcome"))
			j.At = ev.when
		case "job.reaped":
			j.Reaped = true
		}
		if boolean(p, "keep", false) {
			j.Keep = true
		}
	}
	j.Reassigned = viewLedger(evs).Reassigned
	// A claim that names no task is a job all the same: a failed launch leaves
	// one, and the sweep ends it (pane_sweep_failed_spawn.go).
	if !claimed && j.Receipt == nil && j.Task == "" {
		return j, fail(exitStateConflict, "no claim or receipt for job %s", id)
	}
	return j, nil
}
func scalar(v any) string {
	switch n := v.(type) {
	case string:
		return n
	case float64:
		b, _ := json.Marshal(n)
		return string(b)
	}
	return ""
}

// ledgerEvents is events for a ledger that may not exist yet: only an absent
// events directory reads as empty. A listed event that vanished or cannot be
// read is missing evidence and an error.
func (a *App) ledgerEvents(id string) ([]Event, error) {
	if validID(id) {
		if _, err := os.Lstat(filepath.Join(a.Jobs, id, "events")); errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
	}
	return a.events(id)
}

// eventIf appends kind to the job's ledger only if check accepts the ledger as
// it is under the job's events lock, the lock every sequence allocation and
// hub revocation takes: the view check reads sees exactly what the append
// numbers after. A check error appends nothing and is returned as it is, so a
// caller recognizes errQuotaStopSuperseded; so is a ledger that cannot be
// read, which is never permission to append. A nil check appends as event does.
func (a *App) eventIf(ctx context.Context, id, kind string, p map[string]any, check func(ledgerView) error) error {
	if check == nil {
		return a.event(ctx, id, kind, p)
	}
	var refused error
	_, e := a.ledger().AppendEventIf(ctx, id, kind, p, nil, func() error {
		evs, err := a.ledgerEvents(id)
		if err == nil {
			err = check(viewLedger(evs))
		}
		refused = err
		return err
	})
	if refused != nil {
		return refused
	}
	return ledgerFail(e, "event")
}

func (a *App) event(ctx context.Context, id, kind string, p map[string]any) error {
	// No local claim is needed: a job claimed on another host (a remote
	// placement) still has its events recorded here.
	_, e := a.ledger().AppendEvent(ctx, id, kind, p, nil)
	return ledgerFail(e, "event")
}

type DurableJob struct {
	State   string         `json:"state"`
	Owner   string         `json:"owner_lane"`
	Label   string         `json:"agent_label"`
	Receipt DurableReceipt `json:"receipt"`
}

// DurableReceipt is the newest job.spawned receipt of a durable job: nil when
// the job has none (a released job stays reclaimable that way).
type DurableReceipt map[string]any

func (a *App) durable(ctx context.Context, id string) (DurableJob, error) {
	var j DurableJob
	v, e := a.ledger().JobGet(ctx, id)
	if e != nil {
		return j, ledgerFail(e, "job-get")
	}
	if v.State == "" {
		return j, fail(exitStateConflict, "unreadable durable job %s", id)
	}
	j = DurableJob{State: v.State, Owner: v.OwnerLane, Label: v.AgentLabel}
	if v.Receipt != nil {
		j.Receipt = DurableReceipt{}
		for k, val := range v.Receipt {
			j.Receipt[k] = val
		}
	}
	return j, nil
}
