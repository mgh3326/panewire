package fleet

import (
	"testing"
	"time"
)

func TestExecRunnerCommandTimeoutOverridesRunnerDefault(t *testing.T) {
	runner := ExecRunner{Timeout: time.Millisecond}
	result := runner.Run(t.Context(), Command{
		Name:    "sh",
		Args:    []string{"-c", "sleep 0.05"},
		Timeout: time.Second,
	})
	if result.Code != 0 {
		t.Fatalf("command-specific timeout was not honored: %+v", result)
	}
}
