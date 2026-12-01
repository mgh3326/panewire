package panewire

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// stallAskNotifyTypes are the lane events a worker sends its owner when it
// waits on the owner: a question, a block, a finished pass or a READY. The
// owner already holds such a question, so the stall net sends nothing for it.
var stallAskNotifyTypes = map[string]bool{"decision": true, "blocked": true, "ready": true, "findings": true}

// laneOwnerAskAt is the newest lane event pane sent to owner that asks for
// something (see stallAskNotifyTypes), read from the lane emit records under
// inboxRoot/events-lane. Those records carry the emitting pane and its owner
// lane, not a job id, so the pane is what ties one to a job. A record whose
// created_at does not parse is not evidence, so the stall stays a stall.
func laneOwnerAskAt(inboxRoot, pane, owner string) (time.Time, bool, error) {
	return laneOwnerEventAt(inboxRoot, pane, owner, stallAskNotifyTypes)
}

func laneOwnerReadyAt(inboxRoot, pane, owner string) (time.Time, bool, error) {
	return laneOwnerEventAt(inboxRoot, pane, owner, map[string]bool{"ready": true})
}

func laneOwnerEventAt(inboxRoot, pane, owner string, notifyTypes map[string]bool) (time.Time, bool, error) {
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
		if record.Type != "lane.event" || record.PaneID != pane || record.OwnerLane != owner || !notifyTypes[record.NotifyType] {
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
		if !found || at.After(newest) {
			newest, found = at, true
		}
	}
	return newest, found, nil
}
