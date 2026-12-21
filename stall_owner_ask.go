package panewire

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// stallAskNotifyTypes are the lane events a worker sends its owner when it
// waits on the owner: a question, a block, a finished pass or a READY. The
// owner already holds such a question, so the stall net sends nothing for it.
var stallAskNotifyTypes = map[string]bool{"decision": true, "blocked": true, "ready": true, "findings": true}
var stallCompletionNotifyTypes = map[string]bool{"findings": true}
var stallInfoNotifyTypes = map[string]bool{"info": true}

var stallCompletionMarker = regexp.MustCompile(`^(\[[^\]]*\]\s*)?(READY|DONE)\b`)

// laneOwnerAskAt is the newest lane event pane sent to owner that asks for
// something (see stallAskNotifyTypes), read from the lane emit records under
// inboxRoot/events-lane. Those records carry the emitting pane and its owner
// lane, not a job id, so the pane is what ties one to a job. A record whose
// created_at does not parse is not evidence, so the stall stays a stall.
func laneOwnerAskAt(inboxRoot, pane, owner string) (time.Time, bool, error) {
	return laneOwnerEventAt(inboxRoot, pane, owner, stallAskNotifyTypes, false, false)
}

func laneOwnerWorkerActivityAt(inboxRoot, pane, owner string) (time.Time, bool, error) {
	return laneOwnerEventAt(inboxRoot, pane, owner, nil, false, false)
}

func laneOwnerEventIDExists(inboxRoot, owner, eventID string) (bool, error) {
	dir := filepath.Join(inboxRoot, "events-lane")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() > laneEventFrameMax {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var record emitRecord
		if json.Unmarshal(body, &record) != nil {
			continue
		}
		if record.Type == "lane.event" && record.NotifyType == "blocked" && record.OwnerLane == owner && record.EventID == eventID {
			return true, nil
		}
	}
	return false, nil
}

func laneOwnerCompletionAt(inboxRoot, pane, owner string) (time.Time, bool, error) {
	return laneOwnerEventAt(inboxRoot, pane, owner, stallCompletionNotifyTypes, true, true)
}

// laneOwnerInfoAt is the newest lane event of type info pane sent owner, read
// from the lane emit records with the same whole-second publication fallback
// laneOwnerCompletionAt uses. The stall net's own notices are excluded by
// laneOwnerEventAt.
func laneOwnerInfoAt(inboxRoot, pane, owner string) (time.Time, bool, error) {
	return laneOwnerEventAt(inboxRoot, pane, owner, stallInfoNotifyTypes, true, false)
}

// jobDoneAt is when the job's newest completion record was written: a
// job.completed event in its events directory under jobsRoot, which panewire
// done appends for each report it uploads, whatever the round. Its time is
// created_at, or the file's publication time when the writer set none. A record
// that cannot be read, or whose created_at does not parse, is no completion, so
// the pane stays a stall.
func jobDoneAt(jobsRoot, job string) (time.Time, bool) {
	if !validLegacyJobID(job) {
		return time.Time{}, false
	}
	dir := filepath.Join(jobsRoot, job, "events")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return time.Time{}, false
	}
	var newest time.Time
	found := false
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "-job.completed.json") {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var record struct {
			Kind      string `json:"kind"`
			CreatedAt string `json:"created_at"`
		}
		if json.Unmarshal(body, &record) != nil || record.Kind != "job.completed" {
			continue
		}
		at := info.ModTime()
		if record.CreatedAt != "" {
			parsed, err := time.Parse(time.RFC3339Nano, record.CreatedAt)
			if err != nil {
				continue
			}
			at = parsed
		}
		if !found || at.After(newest) {
			newest, found = at, true
		}
	}
	return newest, found
}

// doneAtOrAfterDelivery reports whether a done record counts as written at or
// after delivered. A whole-second done was stamped with second precision, so a
// delivery inside that same second does not make the done older. Millisecond-
// precise completion sources keep the strict order.
func doneAtOrAfterDelivery(doneAt, delivered time.Time) bool {
	if doneAt.Nanosecond() == 0 {
		return doneAt.After(delivered) || doneAt.Equal(delivered.Truncate(time.Second))
	}
	return doneAt.After(delivered)
}

func laneOwnerEventAt(inboxRoot, pane, owner string, notifyTypes map[string]bool, publicationFallback, markerCompletion bool) (time.Time, bool, error) {
	if pane == "" || owner == "" {
		return time.Time{}, false, nil
	}
	dir := filepath.Join(inboxRoot, "events-lane")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	var newest time.Time
	found := false
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() > laneEventFrameMax {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var record emitRecord
		if json.Unmarshal(body, &record) != nil {
			continue
		}
		if record.Type != "lane.event" || record.PaneID != pane || record.OwnerLane != owner {
			continue
		}
		if (notifyTypes != nil && !notifyTypes[record.NotifyType]) && !(markerCompletion && stallCompletionMarker.MatchString(record.Text)) {
			continue
		}
		// The stall net's own notices carry the pane too, and a design-lane
		// notice is a blocked event to an owner that may be the design lane.
		// They are not the worker's ask.
		if strings.HasPrefix(record.EventID, "stall:") || strings.HasPrefix(record.EventID, "stall-info:") {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, record.CreatedAt)
		if err != nil {
			continue
		}
		// Legacy emitters wrote whole-second timestamps. The file's publication
		// time provides the precision needed to order an emit against a relay
		// first-delivery recorded in the same second.
		if publicationFallback && at.Nanosecond() == 0 {
			at = info.ModTime()
		}
		if !found || at.After(newest) {
			newest, found = at, true
		}
	}
	return newest, found, nil
}
