package panewire

import (
	"context"
	"testing"
)

func TestSpawnExecutionFailureKeepsSuccessorLaunchFault_hk7381(t *testing.T) {
	if rc, reason := spawnExecutionFailure(70, context.DeadlineExceeded, true, ""); rc != 70 || reason != "spawn_failed" {
		t.Fatalf("successor-lost result = %d/%q, want original failure classification", rc, reason)
	}
	if rc, reason := spawnExecutionFailure(70, context.DeadlineExceeded, false, ""); rc != 124 || reason != "timeout" {
		t.Fatalf("ordinary timed-out result = %d/%q, want timeout", rc, reason)
	}
}
