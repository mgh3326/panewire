package fleet

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/sentrybound"
)

// Twenty identical node warnings inside one window reach the SentryWarning seam
// once; the next one after the window carries held_back=19 and the App logs one
// line naming the count.
func TestSentryEventBoundNodePerFingerprint(t *testing.T) {
	clock := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	var errOut bytes.Buffer
	a := &App{Err: &errOut, Now: func() time.Time { return clock }}
	var seen []map[string]string
	a.SentryWarning = func(_ []string, _ string, tags map[string]string) {
		seen = append(seen, tags)
	}

	for range 20 {
		a.captureSentryWarning([]string{"job-result-conflict"}, "JOB_RESULT_CONFLICT j1", map[string]string{"job": "j1"})
	}
	if len(seen) != 1 {
		t.Fatalf("seam calls=%d after 20 identical warnings, want 1", len(seen))
	}
	if _, ok := seen[0]["held_back"]; ok {
		t.Fatalf("first warning carries held_back: %v", seen[0])
	}

	clock = clock.Add(sentrybound.Window)
	callerTags := map[string]string{"job": "j2"}
	a.captureSentryWarning([]string{"job-result-conflict"}, "JOB_RESULT_CONFLICT j2", callerTags)
	if len(seen) != 2 {
		t.Fatalf("seam calls=%d after the window, want 2", len(seen))
	}
	if got := seen[1]["held_back"]; got != "19" {
		t.Fatalf("held_back=%q, want 19 (tags=%v)", got, seen[1])
	}
	if seen[1]["job"] != "j2" {
		t.Fatalf("job tag lost: %v", seen[1])
	}
	if _, ok := callerTags["held_back"]; ok {
		t.Fatalf("caller's tag map was changed: %v", callerTags)
	}
	if !strings.Contains(errOut.String(), "19 events held back") {
		t.Fatalf("log=%q, want one line naming the held count", errOut.String())
	}
}
