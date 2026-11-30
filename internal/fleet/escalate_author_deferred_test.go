package fleet

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// A deferred answer's rc 124 stdout carries the token code=deferred, byte for
// byte: mergewake matches that literal to drop its own 2 h bound.
func TestEscalateAuthorCLIDeferredPrintsTheCodeToken(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	var out bytes.Buffer
	a.Out = &out
	hub.result = EscalateAuthorResult{Code: "deferred", Reason: "busy", ExpiresAt: "2026-12-01T03:00:00Z"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	const want = "PENDING code=deferred reason=busy expires_at=2026-12-01T03:00:00Z\n"
	if out.String() != want {
		t.Fatalf("stdout = %q, want %q", out.String(), want)
	}
	if exitCode(err) != exitTimeout {
		t.Fatalf("a deferred step is rc 124, got rc %d (%v)", exitCode(err), err)
	}
}

// A pending answer that is not an owed step prints no code=deferred token, so
// mergewake keeps its own bound for it.
func TestEscalateAuthorCLIPendingHasNoDeferredToken(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	var out bytes.Buffer
	a.Out = &out
	hub.result = EscalateAuthorResult{Code: "pending", Reason: "retry"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if strings.Contains(out.String(), "code=deferred") || strings.Contains(err.Error(), "code=deferred") {
		t.Fatalf("a non-deferred pending must not carry code=deferred: stdout %q, err %v", out.String(), err)
	}
	if exitCode(err) != exitTimeout {
		t.Fatalf("pending is still rc 124, got rc %d", exitCode(err))
	}
}

// A final code of an owed step is rc 2, like the other refusals.
func TestEscalateAuthorCLIDeferredExpiredIsExitTwo(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	hub.result = EscalateAuthorResult{Code: "deferred_expired", Reason: "the deferred step lapsed 24 h after its first call"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if exitCode(err) != exitUsage {
		t.Fatalf("deferred_expired is rc 2, got rc %d (%v)", exitCode(err), err)
	}
}
