package panewire

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// readyCloseOpsInbox is an inbox whose jobs root satisfies every readiness
// input but the startup recovery.
func readyCloseOpsInbox(t *testing.T) (string, *HubClient) {
	t.Helper()
	inbox := t.TempDir()
	jobs := filepath.Join(inbox, "jobs")
	list := func(context.Context) ([]byte, error) { return nil, nil }
	if err := fleet.EnableCloseOps(t.Context(), jobs, list, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := fleet.AdvertiseCloseOps(jobs, time.Now()); err != nil {
		t.Fatal(err)
	}
	return jobs, &HubClient{jobsInboxRoot: inbox, processLister: list}
}

func runCloseSettle(t *testing.T, client *HubClient) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); client.runHubCloseSettle(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

func TestCloseOpsReadinessPastAnEmptyEventsDir_t9762(t *testing.T) {
	jobs, client := readyCloseOpsInbox(t)
	if err := os.MkdirAll(filepath.Join(jobs, "job-empty", "events"), 0o700); err != nil {
		t.Fatal(err)
	}
	runCloseSettle(t, client)
	var reason string
	if !waitUntil(2*time.Second, func() bool {
		var ready bool
		ready, reason = client.closeOpsReadiness(t.Context())
		return ready
	}) {
		t.Fatalf("node not ready with only an empty events directory: %q", reason)
	}
}

func TestCloseOpsReadinessNamesTheBlockingJob_t9762(t *testing.T) {
	jobs, client := readyCloseOpsInbox(t)
	for _, job := range []string{"job-empty", "job-unreadable"} {
		if err := os.MkdirAll(filepath.Join(jobs, job, "events"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(jobs, "job-unreadable", "events", "00001-job.claim.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ready, reason := client.closeOpsReadiness(t.Context()); ready || reason != "not_recovered" {
		t.Fatalf("before the first try: readiness=(%v,%q), want plain not_recovered", ready, reason)
	}
	runCloseSettle(t, client)
	var ready bool
	var reason string
	if !waitUntil(2*time.Second, func() bool {
		ready, reason = client.closeOpsReadiness(t.Context())
		return reason != "not_recovered"
	}) {
		t.Fatalf("readiness never named the job: (%v,%q)", ready, reason)
	}
	if ready || !strings.HasPrefix(reason, "not_recovered job=job-unreadable: ") || !strings.Contains(reason, "unreadable job event 00001-job.claim.json") {
		t.Fatalf("readiness=(%v,%q)", ready, reason)
	}
	attrs := closeOpsReadinessLogAttrs(reason)
	for _, want := range [][]any{{"reason", "not_recovered"}, {"job", "job-unreadable"}, {"err", "unreadable job event 00001-job.claim.json"}} {
		i := slices.Index(attrs, want[0])
		if i < 0 || i+1 >= len(attrs) || attrs[i+1] != want[1] {
			t.Fatalf("log attrs %v, want %v", attrs, want)
		}
	}
	if slices.Contains(client.spawnHelloCapabilities(t.Context()), hubCapabilityCloseOps) {
		t.Fatal("node advertised close ops while a job blocks the recovery")
	}
}
