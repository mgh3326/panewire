package fleet

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// DefaultDecisionTimeout is how long a recorded question stays open without an
// answer: the watcher's decision timeout (PANEWIRE_DECISION_TIMEOUT_S, six
// hours when unset — watch.go decisionTimeout).
const DefaultDecisionTimeout = 6 * time.Hour

// DecisionTimeout is the watcher's configured decision timeout, so the close
// guard expires a question on the same schedule the watcher does.
func DecisionTimeout() time.Duration {
	if v := os.Getenv("PANEWIRE_DECISION_TIMEOUT_S"); v != "" {
		if d, ok := timeoutValue(v); ok {
			return d
		}
	}
	return DefaultDecisionTimeout
}

// ErrJobPaneChanged reports that the job's newest spawned pane is not the pane
// the caller named, so the job's records say nothing about that pane.
var ErrJobPaneChanged = errors.New("job pane changed")

// LaneEventAsksDecision reports whether a lane event asks a question a person
// must answer. An info event never asks. Decision and blocked events ask by
// type, and the ESC text marker also works for old records with no notify type.
// The watcher and close guard share this predicate.
func LaneEventAsksDecision(notifyType, text string) bool {
	return notifyType != "info" && (notifyType == "decision" || notifyType == "blocked" || laneDecisionMarker.MatchString(text))
}

// LaneEventSentByPane reports whether the pane named by a lane event sent it.
// A node's stall and idle-wake notices name the pane they are about.
func LaneEventSentByPane(notifyType, eventID string) bool {
	return notifyType != "idle-wake" && !strings.HasPrefix(eventID, "stall:") && !strings.HasPrefix(eventID, "stall-info:")
}

func laneEventAnswersDecision(notifyType, eventID string) bool {
	return notifyType != "info" && LaneEventSentByPane(notifyType, eventID)
}

// OpenLaneQuestion reports the question pane is still waiting on, decided from
// the node's own records at call time rather than from a copy another process
// wrote earlier.
//
// The ledger names the pane and starts the question window at the newest
// job.spawned or job.reclaim. A job.reprompted preserves that window. A question
// is open when the newest non-info lane event from the pane in that window asks
// one, it is younger than timeout, and no job.decision_resumed answers it. A
// later non-info lane event from the pane answers it. Info events neither ask
// nor answer. Stall and idle-wake notices are sent by the node.
//
// An unreadable record is an error, never "no question": a caller that closes
// on this answer must fail closed. A job whose newest spawned pane is not pane
// answers ErrJobPaneChanged, so a reused job id cannot vouch for another pane.
func OpenLaneQuestion(inboxRoot, jobID, pane string, now time.Time, timeout time.Duration) (string, bool, error) {
	id, _, open, _, err := OpenLaneQuestionAt(inboxRoot, jobID, pane, now, timeout)
	return id, open, err
}

// OpenLaneQuestionAt is OpenLaneQuestion and also returns the timestamp of
// the newest lane question and whether the ledger is completed without any
// waiting-decision or decision-resumed record. A close guard can use that
// state to limit independently recorded replies to completed jobs.
func OpenLaneQuestionAt(inboxRoot, jobID, pane string, now time.Time, timeout time.Duration) (string, time.Time, bool, bool, error) {
	if !validID(jobID) || pane == "" {
		return "", time.Time{}, false, false, errors.New("invalid job or pane")
	}
	if timeout <= 0 {
		timeout = DefaultDecisionTimeout
	}
	ledger, err := readJobDecisionLedger(filepath.Join(inboxRoot, "jobs", jobID, "events"))
	if err != nil {
		return "", time.Time{}, false, false, err
	}
	// A job whose launch failed before its spawn receipt committed has no
	// job.spawned to compare: the caller's pane is the only identity its records
	// can have, and the hk 3179 no-work path still needs to release it.
	if ledger.spawned != "" && ledger.spawned != pane {
		return "", time.Time{}, false, false, ErrJobPaneChanged
	}
	id, at, open, err := openQuestionSince(inboxRoot, pane, ledger.since, ledger.resumed, now, timeout)
	eligible := ledger.completed && !ledger.waitingDecision && !ledger.decisionResumed
	return id, at, open, eligible, err
}

// noOpenAttemptQuestion is the close guard of an attempt that wrote no
// job.spawned (pane_sweep_failed_spawn.go). A spawned pane in the ledger is
// then an earlier attempt's and says nothing about pane, so it is not compared,
// and the window starts no earlier than claimed. Unreadable records fail closed
// as OpenLaneQuestion's do.
func noOpenAttemptQuestion(a *App, jobID, pane string, claimed, now time.Time) bool {
	inboxRoot := filepath.Dir(a.Jobs)
	ledger, err := readJobDecisionLedger(filepath.Join(inboxRoot, "jobs", jobID, "events"))
	if err != nil {
		return false
	}
	if claimed.After(ledger.since) {
		ledger.since = claimed
	}
	_, _, open, err := openQuestionSince(inboxRoot, pane, ledger.since, ledger.resumed, now, DecisionTimeout())
	return err == nil && !open
}

// openQuestionSince is the question pane is still waiting on among its lane
// events from since on.
func openQuestionSince(inboxRoot, pane string, since time.Time, resumed map[string]bool, now time.Time, timeout time.Duration) (string, time.Time, bool, error) {
	latest, err := newestLaneEventFromPane(filepath.Join(inboxRoot, "events-lane"), pane, since)
	if err != nil {
		return "", time.Time{}, false, err
	}
	if latest.id == "" || !LaneEventAsksDecision(latest.notifyType, latest.text) {
		return "", time.Time{}, false, nil
	}
	if now.Sub(latest.at) >= timeout {
		return "", time.Time{}, false, nil
	}
	// A resume answers only the question whose id it names: the watcher stamps
	// it at write time, which can be after a newer question's mtime, so a time
	// comparison would let an old resume close a new question (hk 4658).
	if resumed[latest.id] {
		return "", time.Time{}, false, nil
	}
	return latest.id, latest.at, true, nil
}

// readJobDecisionLedger reads the job's events in ledger order (file-name
// order) and reports the start of the question window, question resume ids,
// newest spawned pane, completion and decision lifecycle records.
type jobDecisionLedger struct {
	since           time.Time
	resumed         map[string]bool
	spawned         string
	completed       bool
	waitingDecision bool
	decisionResumed bool
}

func readJobDecisionLedger(dir string) (jobDecisionLedger, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		// A job whose launch never wrote an event has no events folder; that
		// is an empty ledger, not an unreadable one, or its pane could never
		// be released (hk 3179).
		if errors.Is(err, fs.ErrNotExist) {
			return jobDecisionLedger{}, nil
		}
		return jobDecisionLedger{}, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	ledger := jobDecisionLedger{resumed: map[string]bool{}}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return jobDecisionLedger{}, err
		}
		var event struct {
			Kind string `json:"kind"`
			// Type is the kind of a hub revocation marker, which has no kind.
			Type      string `json:"type"`
			CreatedAt string `json:"created_at"`
			TS        string `json:"ts"`
			Payload   struct {
				PaneID  string `json:"pane_id"`
				EventID string `json:"event_id"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(body, &event); err != nil || event.Kind == "" && event.Type != "job.revoked" {
			return jobDecisionLedger{}, errors.New("unreadable job event")
		}
		at := eventTime(event.CreatedAt, event.TS)
		if at.IsZero() {
			if info, err := entry.Info(); err == nil {
				at = info.ModTime()
			}
		}
		switch event.Kind {
		case "job.spawned":
			ledger.since, ledger.spawned = at, event.Payload.PaneID
		case "job.reclaim":
			ledger.since = at
		case "job.completed":
			ledger.completed = true
		case "job.waiting_decision":
			ledger.waitingDecision = true
		case "job.decision_resumed":
			ledger.decisionResumed = true
			if event.Payload.EventID != "" {
				ledger.resumed[event.Payload.EventID] = true
			}
		}
	}
	return ledger, nil
}

// laneQuestion holds the newest non-info event the pane sent in the question window.
type laneQuestion struct {
	id, notifyType, text string
	at                   time.Time
}

// newestLaneEventFromPane finds the newest non-info lane event the pane sent
// at or after since. A missing directory is an empty event stream. Other
// unreadable input is an error.
func newestLaneEventFromPane(dir, pane string, since time.Time) (laneQuestion, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return laneQuestion{}, nil
		}
		return laneQuestion{}, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	var newest laneQuestion
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || filepath.Ext(entry.Name()) != ".json" || info.Size() > LaneEventMaxBytes {
			continue
		}
		if !since.IsZero() && info.ModTime().Before(since.Truncate(time.Second)) {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return laneQuestion{}, err
		}
		var event struct {
			Kind       string `json:"kind"`
			PaneID     string `json:"pane_id"`
			Text       string `json:"text"`
			EventID    string `json:"event_id"`
			NotifyType string `json:"notify_type"`
		}
		if err := json.Unmarshal(body, &event); err != nil {
			return laneQuestion{}, errors.New("unreadable lane event")
		}
		if event.Kind != "lane.event" || event.PaneID != pane || event.EventID == "" || !laneEventAnswersDecision(event.NotifyType, event.EventID) {
			continue
		}
		if newest.id != "" && info.ModTime().Before(newest.at) {
			continue
		}
		newest = laneQuestion{id: event.EventID, notifyType: event.NotifyType, text: event.Text, at: info.ModTime()}
	}
	return newest, nil
}

// eventTime is the event's own timestamp, zero when neither field parses.
func eventTime(createdAt, ts string) time.Time {
	for _, value := range []string{createdAt, ts} {
		if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
			return t
		}
	}
	return time.Time{}
}
