package fleet

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestCodexLandingWaitSubmitsAfterOldShellReadyLimit(t *testing.T) {
	a := testApp(t)
	if got := landingIdleTimeout("codex", 120*time.Second); got != codexLandingIdleTimeout {
		t.Fatalf("Codex idle timeout = %s, want %s", got, codexLandingIdleTimeout)
	}
	if got := landingIdleTimeout("claude", 120*time.Second); got != 120*time.Second {
		t.Fatalf("Claude idle timeout = %s, want shell-ready timeout", got)
	}
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	a.Now = func() time.Time { return now }
	a.Sleep = func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil }
	submitted := false
	a.Runner = &fakeRunner{Do: func(c Command) Result {
		args := strings.Join(c.Args, " ")
		switch {
		case strings.HasPrefix(args, "agent wait "):
			if c.Timeout <= codexLandingIdleTimeout {
				t.Fatalf("process timeout = %s, want longer than Herdr's wait bound", c.Timeout)
			}
			if len(c.Args) != 9 || strings.Join(c.Args[3:7], " ") != "--until idle --until done" || c.Args[7] != "--timeout" {
				t.Fatalf("wait args = %v", c.Args)
			}
			ms := c.Args[8]
			if ms != fmt.Sprint(codexLandingIdleTimeout.Milliseconds()) {
				t.Fatalf("wait bound = %s ms, want %s", ms, fmt.Sprint(codexLandingIdleTimeout.Milliseconds()))
			}
			// The pane reaches idle five seconds after the previous 120 s limit.
			now = now.Add(125 * time.Second)
			return waitAnswer("idle")
		case args == "agent list":
			return Result{Out: `{"agents":[{"pane_id":"w:p1","agent_status":"idle"}]}`}
		case strings.HasPrefix(args, "pane read "):
			return Result{}
		case strings.HasPrefix(args, "agent prompt "):
			submitted = true
			return Result{}
		default:
			t.Fatalf("unexpected command %q", args)
			return Result{Code: 1}
		}
	}}

	if err := a.waitAgentIdle(t.Context(), "w:p1", landingIdleTimeout("codex", 120*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.sendBrief(t.Context(), "codex", "w:p1", "brief"); err != nil {
		t.Fatal(err)
	}
	if !submitted || now.Sub(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) != 125*time.Second {
		t.Fatalf("submitted=%v elapsed=%s", submitted, now.Sub(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)))
	}
}

func TestBriefTransportErrorIsPossiblySentForCleanup(t *testing.T) {
	a := testApp(t)
	mayHaveSent := false
	promptAttempted := false
	closes := 0
	a.Runner = &fakeRunner{Do: func(c Command) Result {
		switch strings.Join(c.Args, " ") {
		case "agent list":
			status := "idle"
			if promptAttempted {
				status = "working"
			}
			return Result{Out: `{"agents":[{"pane_id":"w:p1","name":"job","agent":"codex","agent_status":"` + status + `","cwd":"/work/project","state_change_seq":1,"agent_session":{"source":"herdr:codex","agent":"codex","kind":"id","value":"session-1"}}]}`}
		case "pane read w:p1 --source visible --lines 80":
			return Result{}
		case "agent prompt w:p1 brief":
			promptAttempted = true
			return Result{Code: 1, Err: "transport closed after write"}
		case "pane close w:p1":
			closes++
			return Result{}
		default:
			t.Fatalf("unexpected command %q", strings.Join(c.Args, " "))
			return Result{Code: 1}
		}
	}}
	if _, err := a.sendBriefTracking(t.Context(), "codex", "w:p1", "brief", func() { mayHaveSent = true }); err == nil {
		t.Fatal("expected transport error")
	}
	if !mayHaveSent {
		t.Fatal("cleanup marker was not set before the mutating prompt call")
	}
	err := a.closeFailedSpawn(t.Context(), Spawn{Label: "job", CWD: "/work/project"}, "w:p1", "codex", HarnessSession{Kind: "codex", ID: "session-1", Source: "herdr:codex"}, mayHaveSent)
	if err == nil || closes != 0 {
		t.Fatalf("ambiguous delivery closed an active pane: closes=%d err=%v", closes, err)
	}
}

func TestCodexLandingTimeoutClosesItsConfirmedPane(t *testing.T) {
	a := testApp(t)
	closed := false
	a.Runner = &fakeRunner{Do: func(c Command) Result {
		args := strings.Join(c.Args, " ")
		switch {
		case strings.HasPrefix(args, "agent wait "):
			return Result{Code: 1, Err: `{"error":{"code":"timeout","message":"timed out"}}`}
		case args == "agent list":
			return Result{Out: `{"agents":[{"pane_id":"w:p1","agent":"codex","name":"job","kind":"codex","agent_status":"working","cwd":"/work/project","focused":false,"state_change_seq":7,"agent_session":{"source":"herdr:codex","agent":"codex","kind":"id","value":"session-1"}}]}`}
		case args == "pane close w:p1":
			closed = true
			return Result{}
		default:
			t.Fatalf("unexpected command %q", args)
			return Result{Code: 1}
		}
	}}
	a.Sleep = func(context.Context, time.Duration) error { return nil }

	if err := a.waitAgentIdle(t.Context(), "w:p1", codexLandingIdleTimeout); err == nil {
		t.Fatal("waitAgentIdle succeeded without an idle transition")
	}
	if err := a.closeFailedSpawn(t.Context(), Spawn{Label: "job", CWD: "/work/project"}, "w:p1", "codex", HarnessSession{Kind: "codex", ID: "session-1", Source: "herdr:codex"}, false); err != nil {
		t.Fatal(err)
	}
	if !closed {
		t.Fatalf("closed=%v", closed)
	}
}
