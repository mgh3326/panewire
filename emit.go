package panewire

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/mgh3326/panewire/internal/filelock"
	"github.com/mgh3326/panewire/internal/jobowner"
	"github.com/mgh3326/panewire/internal/laneevent"
)

// emitRelayKinds is the closed set of relay record kinds, and the node
// scanner reads this same map — the set lives in exactly one place. It covers
// the shared terminal set (job.completed, job.joined, job.revoked) plus the
// job.lost sentinel observation, which is relayed but deliberately not
// terminal: a lost job may still complete. handoffkeep's own relay_events
// CHECK constraint must name these kinds before nodes that can produce them
// deploy; an older handoffkeep rejects the append and the hub reports
// relay.unpersisted (docs/r20-relay-persistence.md).
var emitRelayKinds = map[string]bool{"job.completed": true, "job.escalate": true, "job.joined": true, "job.lost": true, "job.revoked": true, "lane.event": true}

// relayTerminalSignalKinds are the relay kinds whose record is a terminal
// signal rather than a report: they must state why (the hub decode requires a
// non-empty reason) and name a routable owner lane. The owner-lane rule is
// also the echo guard — the hub's own revocation marker carries neither
// field, so a hub→node job.revoked can never be relayed back.
var relayTerminalSignalKinds = map[string]bool{"job.lost": true, "job.revoked": true}

// relaySignalReportPath treats the sentinel's empty-report spelling as absent.
// the sentinel writer records report_path=/dev/null when a lost job produced no report; for
// the self-record kinds the durable event file is the better pointer, so emit,
// the dedupe reader, and the scanner all normalize through this one helper —
// a key built from different spellings of "no report" is how one event would
// arrive twice.
func relaySignalReportPath(kind, path string) string {
	if relayTerminalSignalKinds[kind] && path == "/dev/null" {
		return ""
	}
	return path
}

const (
	laneEventTextLimit     = 2048
	laneEventTextLimitSink = 8192
)

var errDuplicateLaneEventID = errors.New("duplicate lane event id")

// errEmitDuplicateOutboxKey means an existing file has the same relay key but
// represents different metadata. Unlike an externally written record followed by its
// immediate notification, that second record would be lost if treated as an
// ordinary duplicate.
var errEmitDuplicateOutboxKey = errors.New("duplicate outbox key")

// relayEventPathFallbackKinds are the kinds whose own event file is the durable
// record when no separate report exists. `panewire emit` and the node scanner
// both consult this map: if only one of them substituted the event path, the
// same event would carry two different report paths and so two dedupe keys.
var relayEventPathFallbackKinds = map[string]bool{"job.escalate": true, "job.joined": true, "job.lost": true, "job.revoked": true}

// emitInboxRoot resolves the same namespace the daemon watches, so an event a
// worker writes is the event the node later scans.
func emitInboxRoot(explicit string) string {
	if explicit != "" {
		return explicit
	}
	if root := os.Getenv("PANEWIRE_INBOX_ROOT"); root != "" {
		return root
	}
	return defaultInboxRoot()
}

// emitRecord is the flat local event form hubInboxEvent already reads. The
// file is the offline fallback, so it must stay readable without the daemon.
type emitRecord struct {
	DeliveryClass string `json:"delivery_class,omitempty"`
	Late          bool   `json:"late,omitempty"`
	NotifyType    string `json:"notify_type,omitempty"`
	Priority      string `json:"priority,omitempty"`
	Cause         string `json:"cause,omitempty"`
	// Notice names the job an info lane.event is about (--notice-job, hk 5454).
	Notice *ownerInfoNotice `json:"notice,omitempty"`
	Type   string           `json:"type"`
	// Kind carries the same value as Type under the key the reap reader
	// (document["kind"]), scanJobCloseState and the fleet census read, so an
	// emitted terminal kind is terminal for every consumer, not only the
	// scanner. Readers that decode emitRecord itself still see Type.
	Kind           string `json:"kind,omitempty"`
	JobID          string `json:"job_id"`
	Epoch          uint64 `json:"epoch"`
	CreatedAt      string `json:"created_at"`
	AgentLabel     string `json:"agent_label,omitempty"`
	OwnerLane      string `json:"owner_lane,omitempty"`
	Label          string `json:"label,omitempty"`
	Host           string `json:"host,omitempty"`
	ReportPath     string `json:"report_path,omitempty"`
	ReportLastLine string `json:"report_last_line,omitempty"`
	Reason         string `json:"reason,omitempty"`
	Question       string `json:"question,omitempty"`
	PR             string `json:"pr,omitempty"`
	Head           string `json:"head,omitempty"`
	PaneID         string `json:"pane_id,omitempty"`
	EventID        string `json:"event_id,omitempty"`
	Text           string `json:"text,omitempty"`
	Truncated      bool   `json:"truncated,omitempty"`
	// ResultID names the READY a job.completed concludes (--result-id): the
	// READY's producer event id (hk 4289 T5).
	ResultID string `json:"result_id,omitempty"`
	// Sink marks a lane.event emitted with --sink: its text is cut to the sink
	// bound at emit, and the node keeps that bound on the wire (relayWire).
	Sink bool `json:"sink,omitempty"`
	// Ceiling marks a non-sink lane.event whose text is kept whole up to the
	// ceiling (hk 4835). A file without it predates that change, so its text was
	// cut to the sink bound or the typed line at emit and the node treats it as sink-bounded.
	Ceiling bool `json:"ceiling,omitempty"`
}

func runEmitCLI(args []string, stdout, stderr io.Writer, cfg CLIConfig) int {
	fs := flag.NewFlagSet("panewire emit", flag.ContinueOnError)
	fs.SetOutput(stderr)
	kind := fs.String("kind", "", "job.completed | job.escalate | job.joined | job.lost | job.revoked | lane.event")
	job := fs.String("job", "", "job id")
	lane := fs.String("lane", "", "direct destination lane for lane.event")
	eventID := fs.String("event-id", "", "producer event id for lane.event (generated when omitted)")
	text := fs.String("text", "", "payload for lane.event")
	late := fs.Bool("late", false, "completion found by a re-armed watcher")
	resultID := fs.String("result-id", "", "with --kind job.completed: the event id of the READY this completion concludes; on an inbox-only lane the hub keeps both as one inbox item (docs/quiet-delivery.md)")
	deliver := fs.String("deliver", "", "interrupt | inbox (otherwise receiving-lane policy)")
	notifyType := fs.String("type", "", "notification type: decision | order | ready | merged | blocked | findings | idle-wake | progress | report | ack | info | deploy-approval | watch-hold | culprit-hold | automation-failed")
	priority := fs.String("priority", "", "order priority: stop | hold | urgent | normal | low (only with --kind lane.event --type order; normal and low wait for the lane's next idle moment, an unmarked order and the rest interrupt)")
	sink := fs.Bool("sink", false, "sink lane.event text: at most 8192 bytes, cut to that at emit (otherwise text up to 16 KiB is kept whole in the lane inbox)")
	report := fs.String("report", "", "report path")
	ownerLane := fs.String("owner-lane", "", "owning lane")
	epoch := fs.Uint64("epoch", 0, "attempt epoch: required above grant epoch 1 unless the launch environment binds one (docs/producer-attempt-grant.md)")
	label := fs.String("label", "", "agent label for the relay note")
	host := fs.String("host", "", "originating host label")
	pane := fs.String("pane", "", "originating pane id")
	reportLastLine := fs.String("report-last-line", "", "last line of the report")
	reason := fs.String("reason", "", "escalation or join reason")
	question := fs.String("question", "", "escalation question")
	pr := fs.String("pr", "", "pull request URL")
	head := fs.String("head", "", "head SHA")
	cause := fs.String("cause", "", "cause key: pr:owner/repo#number, job:id, or task:id")
	noticeJob := fs.String("notice-job", "", "with --type info: the job this owner notice is about; its spawn's --owner-notify mode decides it (hk 5454)")
	noticeCause := fs.String("notice-cause", "", "with --notice-job: the count cause this notice is grouped under in the loops row (hk 5454)")
	inboxRoot := fs.String("inbox-root", "", "inbox root containing jobs/<job>/events")
	timeout := fs.Duration("timeout", 2*time.Second, "local daemon call timeout")
	if fs.Parse(args) != nil || fs.NArg() != 0 {
		return ExitUsage
	}
	// Every rejection names its flag on stderr: a bare exit 2 after the event
	// was already recorded reads as a delivery failure that never was.
	if !emitRelayKinds[*kind] {
		fmt.Fprintln(stderr, "emit: invalid --kind", *kind)
		return ExitUsage
	}
	if *late && *kind != "job.completed" {
		fmt.Fprintln(stderr, "emit: --late requires job.completed")
		return ExitUsage
	}
	resultIDSet := false
	fs.Visit(func(f *flag.Flag) { resultIDSet = resultIDSet || f.Name == "result-id" })
	if resultIDSet && *kind != "job.completed" {
		fmt.Fprintln(stderr, "emit: --result-id requires job.completed")
		return ExitUsage
	}
	if resultIDSet && !validProducerLaneEventID(*resultID) {
		fmt.Fprintln(stderr, "emit: invalid --result-id")
		return ExitUsage
	}
	if *timeout <= 0 {
		fmt.Fprintln(stderr, "emit: --timeout must be positive")
		return ExitUsage
	}
	if !validDeliveryClass(*deliver) {
		fmt.Fprintln(stderr, "emit: invalid --deliver", *deliver)
		return ExitUsage
	}
	if !validNotifyType(*notifyType) {
		fmt.Fprintln(stderr, "emit: invalid --type", *notifyType)
		return ExitUsage
	}
	if *priority != "" && (!orderPriorities[*priority] || *kind != "lane.event" || *notifyType != "order") {
		fmt.Fprintln(stderr, "emit: invalid --priority", *priority, "(stop, hold, urgent, normal or low, only with --kind lane.event --type order)")
		return ExitUsage
	}
	if !validInboxCause(*cause) {
		fmt.Fprintln(stderr, "emit: invalid --cause")
		return ExitUsage
	}
	var notice *ownerInfoNotice
	if *noticeJob != "" || *noticeCause != "" {
		candidate := ownerNoticeFor(*noticeJob, *noticeCause, false)
		if *kind != "lane.event" || *notifyType != "info" || !validOwnerInfoNotice(candidate) {
			fmt.Fprintln(stderr, "emit: --notice-job and --notice-cause need --kind lane.event --type info, a job id and a cause key")
			return ExitUsage
		}
		notice = candidate
	}
	if *kind == "lane.event" {
		if !LaneNamePattern.MatchString(*lane) {
			fmt.Fprintln(stderr, "emit: invalid --lane", *lane)
			return ExitUsage
		}
		if *eventID == "" {
			*eventID = "emit-" + uuid.NewString()
		}
		if strings.HasPrefix(*eventID, "stall:") || strings.HasPrefix(*eventID, "stall-info:") {
			fmt.Fprintln(stderr, "emit: --event-id prefix stall: and stall-info: is reserved for node notices")
			return ExitUsage
		}
		if !validProducerLaneEventID(*eventID) {
			fmt.Fprintln(stderr, "emit: invalid --event-id")
			return ExitUsage
		}
		if len(*text) > laneEventTextCeiling {
			fmt.Fprintf(stderr, "emit: --text is %d bytes; the lane.event ceiling is %d\n", len(*text), laneEventTextCeiling)
			return ExitUsage
		}
		if !validLaneEventText(*text) {
			fmt.Fprintln(stderr, "emit: invalid --text")
			return ExitUsage
		}
		// Lane events skip the job-field normalization, so an oversized or
		// newline-bearing value would be stored, sent raw and dropped by the hub
		// while the command still reported success.
		if !validLaneEventRef(*pr) {
			fmt.Fprintln(stderr, "emit: invalid --pr")
			return ExitUsage
		}
		if !validLaneEventRef(*head) {
			fmt.Fprintln(stderr, "emit: invalid --head")
			return ExitUsage
		}
		// Non-sink text is kept whole up to the ceiling: the hub types a head and
		// keeps the rest in the lane inbox, and the node cuts the wire form for a
		// hub that cannot take it (lane_event_long.go). A sink lane types nothing,
		// so its text is cut here to the sink bound.
		finalText, truncated := *text, false
		if *sink {
			finalText, truncated = truncateLaneEventTextAtLimit(*text, laneEventTextLimitSink)
		}
		// The completion watcher ties a READY, DONE or ESC event to its job by
		// this pane, so a worker's emit names its pane without being asked.
		paneID := *pane
		if paneID == "" {
			paneID = os.Getenv("HERDR_PANE_ID")
		}
		record := emitRecord{DeliveryClass: *deliver, NotifyType: *notifyType, Priority: *priority, Type: *kind, Cause: *cause, Notice: notice, PR: *pr, Head: *head, Epoch: *epoch, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano), OwnerLane: *lane, Label: *label, Host: *host, PaneID: paneID, EventID: *eventID, Text: finalText, Truncated: truncated, Sink: *sink, Ceiling: !*sink}
		if record.Epoch == 0 {
			record.Epoch = 1
		}
		root := emitInboxRoot(*inboxRoot)
		if _, err := writeLaneEmitRecord(root, record); err != nil {
			if errors.Is(err, errDuplicateLaneEventID) {
				fmt.Fprintln(stderr, "emit: duplicate event_id")
				return ExitUsage
			}
			fmt.Fprintln(stderr, "emit: event file could not be written:", err)
			return ExitInternal
		}
		// A READY emitted inside a job records its producer event id in the
		// job dir, so `panewire done` can name it as the completion's
		// result_id without the worker repeating it (hk 7014, docs/
		// quiet-delivery.md "A READY and its completion"). The record is
		// best-effort: the lane event is already durable, and a missed write
		// leaves done exactly as before. Only the current grant may write it,
		// so a stale or revoked attempt's READY cannot replace the live one.
		if *notifyType == "ready" {
			if job, dir := readyEventJob(root, *job); dir != "" {
				grant, err := producerEpoch(filepath.Join(root, "jobs"), job, *epoch)
				if err != nil {
					fmt.Fprintln(stderr, "emit: ready event id could not be recorded:", err)
				} else if err := laneevent.WriteReadyEvent(dir, grant, record.EventID); err != nil {
					fmt.Fprintln(stderr, "emit: ready event id could not be recorded:", err)
				}
			}
		}
		socket := cfg.SocketPath
		if socket == "" {
			socket = socketPathFromEnv()
		}
		// The sender keeps the id it just sent and the one command that answers
		// whether the text reached the pane. It prints even when the daemon is
		// absent: the durable file is what the node later relays.
		result := pushEmitRecord(socket, record, root, *timeout)
		fmt.Fprintf(stdout, "event_id=%s\npanewire inbox status --event-id %s\n", record.EventID, record.EventID)
		return reportEmitPushResult(stderr, result)
	}
	record := emitRecord{
		DeliveryClass: *deliver, Late: *late, NotifyType: *notifyType, Type: *kind, Cause: *cause, JobID: *job, Epoch: *epoch, CreatedAt: time.Now().UTC().Format(time.RFC3339),
		AgentLabel: *label, OwnerLane: *ownerLane, Label: *label, Host: *host, ReportPath: *report,
		ReportLastLine: *reportLastLine, Reason: *reason, Question: *question, PR: *pr, Head: *head, PaneID: *pane, ResultID: *resultID,
	}
	socket := cfg.SocketPath
	if socket == "" {
		socket = socketPathFromEnv()
	}
	return emitJobRecord(record, emitInboxRoot(*inboxRoot), socket, *timeout, stderr)
}

// emitJobRecord is the job.* half of `panewire emit` after flag parsing. It is
// shared with `panewire job`, so the event file reuse, the relay key and the
// socket request are produced by one piece of code whichever command asked:
// the outbox key is what goes on the wire (docs/r20-relay-persistence.md), and
// two builders of that request are how two keys for one event would appear.
func emitJobRecord(record emitRecord, root, socket string, timeout time.Duration, stderr io.Writer) int {
	if record.JobID == "" || !hubJobIDPattern.MatchString(record.JobID) {
		fmt.Fprintln(stderr, "emit: invalid --job", record.JobID)
		return ExitUsage
	}
	record.ReportPath = relaySignalReportPath(record.Type, record.ReportPath)
	// A terminal signal must state why and name a routable owner lane. The hub
	// decode rejects a missing reason, and a missing lane can never resolve a
	// route — producing either record would only stamp an outbox row no
	// acknowledgement can ever retire.
	if relayTerminalSignalKinds[record.Type] && (record.Reason == "" || !validLaneReference(record.OwnerLane)) {
		fmt.Fprintln(stderr, "emit: terminal kind requires --reason and a routable --owner-lane")
		return ExitUsage
	}
	// A completion is meaningless without the report it announces. An escalation
	// or a join carries its own question in the event file, so an empty report is
	// the normal shape there and the event file stands in for the report path.
	if record.ReportPath == "" && !relayEventPathFallbackKinds[record.Type] {
		fmt.Fprintln(stderr, "emit: --report is required")
		return ExitUsage
	}
	// The epoch is fixed before the event file exists: the attempt the caller
	// was launched as (or --epoch) must be the node's current grant, so neither
	// the scanner nor a later grant changes which attempt produced the record
	// (docs/producer-attempt-grant.md).
	epoch, err := producerEpoch(filepath.Join(root, "jobs"), record.JobID, record.Epoch)
	if producerRefusal(err) {
		fmt.Fprintln(stderr, "emit: refused:", err)
		return ExitUsage
	}
	if err != nil {
		fmt.Fprintln(stderr, "emit: job assignment unavailable")
		return ExitInternal
	}
	record.Epoch = epoch
	if !hubAgentLabelPattern.MatchString(record.AgentLabel) {
		record.AgentLabel = ""
	}
	// The file lands before the socket call: a dead daemon must never cost the
	// record, and the node outbox is what picks it up afterwards.
	eventPath, err := writeEmitRecord(root, record)
	if err != nil {
		if errors.Is(err, errEmitDuplicateOutboxKey) {
			fmt.Fprintln(stderr, "emit: duplicate outbox key")
			return ExitDeliveryFailure
		}
		if producerRefusal(err) {
			fmt.Fprintln(stderr, "emit: refused:", err)
			return ExitUsage
		}
		fmt.Fprintln(stderr, "emit: event file could not be written:", err)
		return ExitInternal
	}
	// Only the pushed record is rewritten; the file on disk keeps its empty
	// report_path so the scanner derives the very same substitution from the
	// same root, byte for byte.
	if record.ReportPath == "" && relayEventPathFallbackKinds[record.Type] {
		record.ReportPath = eventPath
	}
	// The push carries the namespace the file was written in. A daemon that
	// watches a different root refuses it, so a run against a temporary inbox
	// root cannot reach the operator's live relay outbox.
	return reportEmitPushResult(stderr, pushEmitRecord(socket, record, root, timeout))
}

// emitEventsLockWait bounds the wait for a job's .wrk-events.lock in
// writeEmitRecord.
const emitEventsLockWait = 5 * time.Second

// writeEmitRecord recognizes a byte-for-byte equivalent relay record already
// written by another producer as the durable half of the same event. It returns that path so
// emit can still make the immediate socket notification. A same-key record with
// different metadata is an explicit conflict: silently reusing its file would
// discard a real event.
func writeEmitRecord(inboxRoot string, record emitRecord) (string, error) {
	record.Kind = record.Type
	eventsDir := filepath.Join(inboxRoot, "jobs", record.JobID, "events")
	if err := os.MkdirAll(eventsDir, 0700); err != nil {
		return "", err
	}
	// The sequence is chosen and the record published under the job's
	// .wrk-events.lock, the same lock completionEvent and the flat writers
	// take, so two writers cannot pick one seq and drop a record. The wait is
	// bounded: a stuck holder fails this emit instead of stalling it.
	ctx, cancel := context.WithTimeout(context.Background(), emitEventsLockWait)
	defer cancel()
	release, err := filelock.Acquire(ctx, filepath.Join(filepath.Dir(eventsDir), ".wrk-events.lock"))
	if err != nil {
		return "", err
	}
	defer release()
	// The epoch was checked before the lock wait. A revocation or regrant
	// written under this same lock while emit waited is only visible now, so
	// the captured epoch is checked again before dedupe or publish (T5698).
	if _, err := producerEpoch(filepath.Join(inboxRoot, "jobs"), record.JobID, record.Epoch); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(eventsDir)
	if err != nil {
		return "", err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	key := relayEventOutboxKey(record.Type, record.JobID, record.Epoch, record.ReportPath, record.Reason)
	var highest uint64
	for _, entry := range entries {
		if seq, ok := hubEventSequence(entry.Name()); ok && seq > highest {
			highest = seq
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		existing, ok := readEmitDedupeKey(eventsDir, entry.Name(), record.JobID)
		if !ok || existing.key != key {
			continue
		}
		// Empty-report escalations derive their eventual relay key from their
		// own event-file path. Different questions must therefore receive
		// separate files, even though the pre-file key is the same.
		if record.Type == "job.escalate" && record.ReportPath == "" && existing.question != record.Question {
			continue
		}
		// job.lost is an observation, not a declaration: two panes can each
		// observe a loss, and the scanner keys each event by its own file. A
		// second lost differing on the compared fields (matches ignores
		// created_at/agent_label) is a distinct event and needs its own file.
		// One identical on the compared fields is indistinguishable from a
		// retry and reuses the first — a same-pane re-loss folds too, since
		// emit has no producer event id to tell it apart. job.revoked,
		// job.joined and job.completed stay strict — a second record under
		// the same key is a conflict, not a new event.
		if record.Type == "job.lost" && !existing.matches(record) {
			continue
		}
		if existing.matches(record) {
			return filepath.Join(eventsDir, entry.Name()), nil
		}
		return "", errEmitDuplicateOutboxKey
	}
	contents, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	final := filepath.Join(eventsDir, fmt.Sprintf("%05d-%s.json", highest+1, record.Type))
	if err := replaceFileAtomically(final, ".emit-*", contents, 0600); err != nil {
		return "", err
	}
	return final, nil
}

// readyEventJob resolves the job and dir an in-job READY emit records its
// event id into: --job when given, else the ARBITER_JOB launch binding, under
// the jobs root of the inbox root emit already resolved — the same
// jobs/<id> the job.* event path uses. It answers "" when the emit is not
// inside a job — no usable id, or no such job dir — and emit then behaves
// exactly as before (hk 7014).
func readyEventJob(inboxRoot, jobFlag string) (string, string) {
	job := jobFlag
	if job == "" {
		job = os.Getenv(jobowner.JobEnv)
	}
	if !hubJobIDPattern.MatchString(job) {
		return "", ""
	}
	dir := filepath.Join(inboxRoot, "jobs", job)
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return "", ""
	}
	return job, dir
}

// writeLaneEmitRecord intentionally uses events-lane rather than jobs/<id>.
// These records have no job lifecycle and must never enter active-job scans,
// late registration, or orphan sweeping. The producer-visible key is the
// direct (owner_lane,event_id) pair, so duplicates are an error rather than
// the silent job.* file reuse contract.
func writeLaneEmitRecord(inboxRoot string, record emitRecord) (string, error) {
	record.Kind = record.Type
	eventsDir := filepath.Join(inboxRoot, "events-lane")
	if err := os.MkdirAll(eventsDir, 0700); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(eventsDir)
	if err != nil {
		return "", err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	var highest uint64
	key := relayLaneEventOutboxKey(record.OwnerLane, record.EventID)
	for _, entry := range entries {
		if seq, ok := hubEventSequence(entry.Name()); ok && seq > highest {
			highest = seq
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if existing, ok := readEmitLaneEventDedupeKey(eventsDir, entry.Name()); ok && existing == key {
			return "", errDuplicateLaneEventID
		}
	}
	contents, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	name, err := writeSyncedTemporaryFile(eventsDir, ".emit-*", contents, 0600)
	if err != nil {
		return "", err
	}
	defer os.Remove(name)
	for {
		highest++
		final := filepath.Join(eventsDir, fmt.Sprintf("%05d-lane.event.json", highest))
		// Link publishes the already-closed temporary file without replacing an
		// existing name. Rename would let two concurrent producers select the
		// same sequence and overwrite one another, which is unacceptable for a
		// durable lane event. A collision is either this key's duplicate or a
		// different producer that won the sequence, in which case try the next.
		if err := os.Link(name, final); err == nil {
			syncDirectoryBestEffort(eventsDir)
			return final, nil
		} else if !errors.Is(err, os.ErrExist) {
			return "", err
		}
		if existing, ok := readEmitLaneEventDedupeKey(eventsDir, filepath.Base(final)); ok && existing == key {
			return "", errDuplicateLaneEventID
		}
	}
}

// ensureLaneEmitRecord is the restart-safe internal form used by idle-wake.
// The public producer contract still reports a duplicate event_id as an
// error; an internal recovery of the exact same first-writer record instead
// reuses the already-written file. Different data under the same R21 key is a
// conflict and is never overwritten.
func ensureLaneEmitRecord(inboxRoot string, record emitRecord) (string, error) {
	path, err := writeLaneEmitRecord(inboxRoot, record)
	if !errors.Is(err, errDuplicateLaneEventID) {
		return path, err
	}
	dir := filepath.Join(inboxRoot, "events-lane")
	entries, readErr := os.ReadDir(dir)
	if readErr != nil {
		return "", readErr
	}
	wantKey := relayLaneEventOutboxKey(record.OwnerLane, record.EventID)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		contents, readErr := os.ReadFile(filepath.Join(dir, entry.Name()))
		if readErr != nil || len(contents) > 16<<10 {
			continue
		}
		var existing emitRecord
		if json.Unmarshal(contents, &existing) != nil || relayLaneEventOutboxKey(existing.OwnerLane, existing.EventID) != wantKey {
			continue
		}
		if existing.Type == record.Type && existing.Epoch == record.Epoch && existing.CreatedAt == record.CreatedAt && existing.OwnerLane == record.OwnerLane && existing.Label == record.Label && existing.Host == record.Host && existing.PaneID == record.PaneID && existing.EventID == record.EventID && existing.Text == record.Text && existing.Truncated == record.Truncated && existing.Sink == record.Sink && existing.DeliveryClass == record.DeliveryClass {
			return filepath.Join(dir, entry.Name()), nil
		}
		return "", errEmitDuplicateOutboxKey
	}
	return "", errDuplicateLaneEventID
}

func readEmitLaneEventDedupeKey(eventsDir, name string) (string, bool) {
	contents, err := os.ReadFile(filepath.Join(eventsDir, name))
	if err != nil || len(contents) > 16<<10 {
		return "", false
	}
	var event emitRecord
	if json.Unmarshal(contents, &event) != nil || event.Type != "lane.event" || !validProducerLaneEventID(event.EventID) || !validLaneReference(event.OwnerLane) {
		return "", false
	}
	return relayLaneEventOutboxKey(event.OwnerLane, event.EventID), true
}

func validLaneEventID(value string) bool { return laneevent.ValidID(value) }

func validProducerLaneEventID(value string) bool {
	return validLaneEventID(value) && !strings.HasPrefix(value, "undeliverable:")
}

func validLaneEventText(value string) bool {
	if value == "" || len(value) > laneEventTextCeiling || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r <= 0x1f || (r >= 0x7f && r <= 0x9f) {
			return false
		}
	}
	return true
}

func validLaneRelayText(value string) bool {
	if value == "" || len(value) > laneEventTextLimitSink || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r <= 0x1f || (r >= 0x7f && r <= 0x9f) {
			return false
		}
	}
	return true
}

type emitDedupeRecord struct {
	deliveryClass  string
	notifyType     string
	cause          string
	key            string
	kind           string
	late           bool
	createdAt      string
	epoch          uint64
	ownerLane      string
	label          string
	host           string
	reportPath     string
	reportLastLine string
	reason         string
	question       string
	pr             string
	head           string
	paneID         string
	resultID       string
}

// matches intentionally omits CreatedAt and AgentLabel. CreatedAt is local
// write time, while older records do not carry AgentLabel; neither changes
// the relay event emit is asked to notify immediately.
func (existing emitDedupeRecord) matches(record emitRecord) bool {
	return existing.late == record.Late && existing.kind == record.Type && existing.deliveryClass == record.DeliveryClass && existing.notifyType == record.NotifyType && existing.cause == record.Cause &&
		existing.epoch == record.Epoch &&
		existing.ownerLane == record.OwnerLane &&
		existing.label == record.Label &&
		existing.host == record.Host &&
		existing.reportPath == record.ReportPath &&
		existing.reportLastLine == record.ReportLastLine &&
		existing.reason == record.Reason &&
		existing.question == record.Question &&
		existing.pr == record.PR &&
		existing.head == record.Head &&
		existing.paneID == record.PaneID &&
		existing.resultID == record.ResultID
}

// readEmitDedupeKey reads one existing event file into the dedupe record it
// holds. The event-path fallback is deliberately not applied here: comparing a
// file written before it was named must use the fields it actually carries.
func readEmitDedupeKey(eventsDir, name, jobID string) (emitDedupeRecord, bool) {
	contents, err := os.ReadFile(filepath.Join(eventsDir, name))
	if err != nil || len(contents) > 16<<10 {
		return emitDedupeRecord{}, false
	}
	var event hubInboxEvent
	if json.Unmarshal(contents, &event) != nil {
		return emitDedupeRecord{}, false
	}
	kind := event.eventKind()
	if kind == "job.completion" {
		kind = "job.completed"
	}
	if !emitRelayKinds[kind] {
		return emitDedupeRecord{}, false
	}
	epoch := event.Epoch
	if epoch == 0 {
		epoch = 1
	}
	reportPath := relaySignalReportPath(kind, event.reportPath())
	return emitDedupeRecord{
		deliveryClass:  event.DeliveryClass,
		late:           event.Late,
		notifyType:     event.notifyType(),
		cause:          event.Cause,
		key:            relayEventOutboxKey(kind, jobID, epoch, reportPath, event.reason()),
		kind:           kind,
		createdAt:      event.CreatedAt,
		epoch:          epoch,
		ownerLane:      event.ownerLane(),
		label:          event.label(),
		host:           event.host(),
		reportPath:     reportPath,
		reportLastLine: event.reportLastLine(),
		reason:         event.reason(),
		question:       event.question(),
		pr:             event.pr(),
		head:           event.head(),
		paneID:         event.paneID(),
		resultID:       event.resultID(),
	}, true
}

// emitJobEventFileID locates the durable event file behind a pushed job.*
// record. The file name is the event's relay identity and its timestamp feeds
// the deployment cutoff, so the daemon derives both from the namespace it
// actually watches rather than trusting the request. The push substitutes the
// event path for an empty escalation/join report, so the file's own empty
// report_path is a second candidate key. No match means an old caller or a
// vanished file; the event keeps the legacy five-field key.
func emitJobEventFileID(inboxRoot string, req localRequest, epoch uint64) (string, time.Time) {
	if inboxRoot == "" {
		return "", time.Time{}
	}
	record := emitRecord{
		Type: req.Kind, DeliveryClass: req.DeliveryClass, Late: req.Late, NotifyType: req.NotifyType, Cause: req.Cause, JobID: req.JobID, Epoch: epoch, OwnerLane: req.OwnerLane,
		Label: req.Label, Host: req.Host, ReportPath: relaySignalReportPath(req.Kind, req.ReportPath),
		ReportLastLine: req.ReportLastLine, Reason: req.Reason, Question: req.Question,
		PR: req.PR, Head: req.Head, PaneID: req.PaneID, ResultID: req.ResultID,
	}
	reportPaths := []string{record.ReportPath}
	if relayEventPathFallbackKinds[req.Kind] && record.ReportPath != "" {
		reportPaths = append(reportPaths, "")
	}
	eventsDir := filepath.Join(inboxRoot, "jobs", req.JobID, "events")
	entries, err := os.ReadDir(eventsDir)
	if err != nil {
		return "", time.Time{}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		existing, ok := readEmitDedupeKey(eventsDir, entry.Name(), record.JobID)
		if !ok {
			continue
		}
		for _, reportPath := range reportPaths {
			if existing.key != relayEventOutboxKey(record.Type, record.JobID, record.Epoch, reportPath, record.Reason) {
				continue
			}
			// The event-path fallback gives distinct questions separate files
			// even though their pre-file key is the same.
			if record.Type == "job.escalate" && reportPath == "" && existing.question != record.Question {
				continue
			}
			probe := record
			probe.ReportPath = reportPath
			if existing.matches(probe) {
				var eventTime time.Time
				if parsed, parseErr := time.Parse(time.RFC3339, existing.createdAt); parseErr == nil {
					eventTime = parsed
				} else if info, statErr := entry.Info(); statErr == nil {
					eventTime = info.ModTime()
				}
				return entry.Name(), eventTime
			}
		}
	}
	return "", time.Time{}
}

type emitPushResult struct {
	reached bool
	ok      bool
	code    int
	err     string
	warning string
}

func reportEmitPushResult(stderr io.Writer, result emitPushResult) int {
	if result.warning != "" {
		fmt.Fprintln(stderr, result.warning)
	}
	if !result.reached {
		fmt.Fprintln(stderr, "emit: panewired unavailable; event recorded to file only")
		return ExitOK
	}
	if result.ok {
		return ExitOK
	}
	if strings.HasPrefix(result.err, "inbox root mismatch (") {
		fmt.Fprintln(stderr, "emit:", result.err)
		return ExitUsage
	}
	fmt.Fprintln(stderr, "emit: daemon rejected the event:", result.err)
	return ExitUsage
}

func pushEmitRecord(socket string, record emitRecord, inboxRoot string, timeout time.Duration) emitPushResult {
	connection, err := net.DialTimeout("unix", socket, timeout)
	if err != nil {
		return emitPushResult{}
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(timeout))
	request := localRequest{
		DeliveryClass: record.DeliveryClass, Late: record.Late, NotifyType: record.NotifyType, Priority: record.Priority, Cause: record.Cause, Notice: record.Notice, Op: "emit", Kind: record.Type, JobID: record.JobID, Epoch: record.Epoch, OwnerLane: record.OwnerLane,
		Label: record.Label, Host: record.Host, PaneID: record.PaneID, ReportPath: record.ReportPath,
		ReportLastLine: record.ReportLastLine, Reason: record.Reason, Question: record.Question,
		PR: record.PR, Head: record.Head, ResultID: record.ResultID, AgentLabel: record.AgentLabel, EventID: record.EventID, Text: record.Text, Truncated: record.Truncated, Ceiling: record.Ceiling, InboxRoot: inboxRoot, TimeoutMS: timeout.Milliseconds(),
	}
	body, _ := json.Marshal(request)
	if _, err := fmt.Fprintf(connection, "%s\n", body); err != nil {
		return emitPushResult{}
	}
	scanner := bufio.NewScanner(connection)
	if !scanner.Scan() {
		return emitPushResult{}
	}
	var response struct {
		OK     bool   `json:"ok"`
		Code   int    `json:"code"`
		Error  string `json:"error,omitempty"`
		Result struct {
			Warning string `json:"warning,omitempty"`
		} `json:"result,omitempty"`
	}
	if json.Unmarshal(scanner.Bytes(), &response) != nil {
		return emitPushResult{}
	}
	return emitPushResult{reached: true, ok: response.OK, code: response.Code, err: response.Error, warning: response.Result.Warning}
}
