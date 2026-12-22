package panewire

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// watcherStandInMarker is what the TestMain stand-in prints. A watcher log that
// holds it ran the stand-in; a log without it did not.
const watcherStandInMarker = "panewire-test-stand-in"

// writeWatcherStandIn writes the executable a detached watcher runs during
// tests. It prints the marker and exits 0 at once. It lives in dir, which is
// outside the test HOME.
func writeWatcherStandIn(dir string) (string, error) {
	path := filepath.Join(dir, "watcher-stand-in")
	body := "#!/bin/sh\necho " + watcherStandInMarker + " \"$@\"\nexit 0\n"
	return path, os.WriteFile(path, []byte(body), 0o700)
}

// TestDetachedWatcherRunsTheStandIn starts a watcher through the real quota-stop
// path and checks that it ran the TestMain stand-in, not this test binary (hk 9702).
func TestDetachedWatcherRunsTheStandIn(t *testing.T) {
	jobs := t.TempDir()
	const job = "job-stand-in"
	if err := fleet.KeepQuotaWatcher(jobs, job, ""); err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(jobs, job, "panewire-watch.log")
	if !waitUntil(10*time.Second, func() bool {
		data, _ := os.ReadFile(log)
		return strings.Contains(string(data), watcherStandInMarker)
	}) {
		data, _ := os.ReadFile(log)
		t.Fatalf("no stand-in output in %s; the watcher ran something else: %q", log, data)
	}
}
