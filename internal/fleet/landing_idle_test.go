package fleet

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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
	err := a.closeFailedSpawn(t.Context(), Spawn{Label: "job", CWD: "/work/project"}, "w:p1", "codex", HarnessSession{Kind: "codex", ID: "session-1", Source: "herdr:codex"}, mayHaveSent, false)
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
	if err := a.closeFailedSpawn(t.Context(), Spawn{Label: "job", CWD: "/work/project"}, "w:p1", "codex", HarnessSession{Kind: "codex", ID: "session-1", Source: "herdr:codex"}, false, false); err != nil {
		t.Fatal(err)
	}
	if !closed {
		t.Fatalf("closed=%v", closed)
	}
}

func TestCodexLandingReviewer(t *testing.T) {
	for _, tc := range []struct {
		name, status, mismatch     string
		composerDelay, waitTimeout bool
		recovers, closes           bool
		startTimeout               bool
		sessionMode                string
		screenOverride             string
	}{
		{name: "working_then_idle", status: "working", recovers: true},
		{name: "unknown_then_idle", status: "unknown", recovers: true},
		{name: "composer_then_ready", status: "done", recovers: true, composerDelay: true},
		{name: "startup_timeout", status: "unknown", closes: true, waitTimeout: true},
		{name: "startup_timeout_confirmed_session", status: "unknown", closes: true, waitTimeout: true, sessionMode: "confirmed"},
		{name: "startup_timeout_confirmed_session_wrong_cwd", status: "unknown", waitTimeout: true, sessionMode: "confirmed", mismatch: "cwd"},
		{name: "startup_timeout_confirmed_session_wrong_label", status: "unknown", waitTimeout: true, sessionMode: "confirmed", mismatch: "label"},
		{name: "startup_timeout_confirmed_session_changed", status: "unknown", waitTimeout: true, sessionMode: "changed_after_start"},
		{name: "agent_start_timeout", status: "working", closes: true, startTimeout: true},
		{name: "working_session_appears", status: "working", closes: true, sessionMode: "during_gate"},
		{name: "unknown_session_appears", status: "unknown", closes: true, sessionMode: "during_gate"},
		{name: "idle_session_replaced", status: "working", sessionMode: "replace_at_gate"},
		{name: "session_appears_during_cleanup", status: "working", closes: true, sessionMode: "during_cleanup"},
		{name: "compact_model_footer", status: "idle", recovers: true, screenOverride: "• finished the last step\n\n› Ask Codex to do anything\n  example-model high · ~/tree"},
		{name: "compact_composer_footer", status: "idle", recovers: true, screenOverride: codexScreenEmpty()},
		{name: "queued_follow_up_inputs", status: "idle", closes: true, screenOverride: codexQueuedFollowUpScreen},
		{name: "occupied_composer", status: "idle", closes: true, screenOverride: "› finish my draft\n"},
		{name: "transcript_without_composer", status: "idle", closes: true, screenOverride: "› Ask Codex to do anything\n\n• An earlier response.\n"},
		{name: "working", status: "working", closes: true},
		{name: "blocked", status: "blocked", closes: true},
		{name: "wrong_label", status: "idle", mismatch: "label"},
		{name: "wrong_cwd", status: "idle", mismatch: "cwd"},
		{name: "wrong_pane", status: "idle", mismatch: "pane"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testApp(t)
			cwd := filepath.Join(a.Home, "tree")
			if err := os.MkdirAll(cwd, 0700); err != nil {
				t.Fatal(err)
			}
			prompt := filepath.Join(a.Home, "brief")
			if err := os.WriteFile(prompt, []byte(strings.Repeat("Please review the submitted change.\n", 20)), 0600); err != nil {
				t.Fatal(err)
			}
			s := Spawn{CWD: cwd, Profile: "codex-sol", Prompt: prompt, Workspace: "workspace", Label: "review-a", Job: "review-a", Task: "42", T: "T1", Role: "reviewer", Host: "local", OverrideReason: "fixture", Containment: "hk:12"}
			a.Quota = &fakeQuota{LaunchValue: Launch{Profile: "codex-sol", ModelID: "example-model", Effort: "high", Grade: "A+", Gate: "default"}, GateDo: func(QuotaRequest) (string, error) { return "pool=example profile=codex-sol\n", nil }}
			useFakeHK(t).SetTask("42", `{"id":42,"title":"review (grade B, T1)","state":"ready","refs":{}}`).Handle(hkClaimAnswer)
			launched, waited, closed := false, false, false
			token, pointer := "", ""
			var waitedAt time.Time
			statusReads := 0
			a.Runner = &fakeRunner{Do: func(c Command) Result {
				args := strings.Join(c.Args, " ")
				switch {
				case strings.HasPrefix(args, "tab create"):
					return Result{Out: `{"result":{"tab":{"tab_id":"w:t1"},"root_pane":{"pane_id":"w:p1"}}}`}
				case strings.HasPrefix(args, "pane process-info"):
					exe := "zsh"
					if launched {
						exe = "codex"
					}
					return Result{Out: fmt.Sprintf(`{"result":{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":1,"argv0":%q}]}}}`, exe)}
				case strings.HasPrefix(args, "pane run"):
					token = c.Args[len(c.Args)-1]
				case strings.HasPrefix(args, "agent start"):
					launched = true
					if tc.startTimeout {
						waitedAt = a.Now()
						if err := a.Sleep(t.Context(), codexLandingIdleTimeout); err != nil {
							t.Fatal(err)
						}
						return Result{Code: 1, Err: `{"id":"cli:agent:start","error":{"code":"timeout","message":"timed out waiting for agent startup"}}`}
					}
				case strings.HasPrefix(args, "agent wait"):
					if pointer != "" {
						return waitAnswer("working")
					}
					waited, waitedAt = true, a.Now()
					if tc.waitTimeout {
						if err := a.Sleep(t.Context(), codexLandingIdleTimeout); err != nil {
							t.Fatal(err)
						}
						return Result{Code: 1, Err: "timed out"}
					}
					return waitAnswer("idle")
				case args == "agent list":
					pane, label, liveCWD := "w:p1", s.Label, cwd
					status := tc.status
					if waited {
						statusReads++
						if tc.recovers && !tc.composerDelay && statusReads > 1 {
							status = "idle"
						}
						switch tc.mismatch {
						case "pane":
							pane = "w:p2"
						case "label":
							label = "other"
						case "cwd":
							liveCWD = a.Home
						}
					}
					if pointer != "" {
						status = "working"
					}
					session := "null"
					sessionID := ""
					switch tc.sessionMode {
					case "confirmed":
						sessionID = "session-1"
					case "changed_after_start":
						sessionID = "session-1"
						if waited {
							sessionID = "session-2"
						}
					case "during_gate":
						if statusReads > 1 {
							sessionID = "session-1"
						}
					case "replace_at_gate":
						if statusReads == 1 {
							sessionID = "session-1"
						}
						if statusReads > 1 {
							sessionID, status = "session-2", "idle"
						}
					case "during_cleanup":
						if a.Now().Sub(waitedAt) > codexLandingIdleTimeout && waited {
							sessionID = "session-1"
						}
					}
					if sessionID != "" {
						session = fmt.Sprintf(`{"source":"herdr:codex","agent":"codex","kind":"id","value":%q}`, sessionID)
					}
					return Result{Out: fmt.Sprintf(`{"agents":[{"pane_id":%q,"name":%q,"cwd":%q,"agent":"codex","agent_status":%q,"state_change_seq":1,"agent_session":%s}]}`, pane, label, liveCWD, status, session)}
				case strings.HasPrefix(args, "pane read"), strings.HasPrefix(args, "agent read"):
					if !launched {
						return Result{Out: token + "\n"}
					}
					if pointer != "" {
						return Result{Out: "› " + pointer + "\n\n• Reading the brief.\n\n› Ask Codex to do anything\n"}
					}
					if tc.screenOverride != "" && waited {
						return Result{Out: tc.screenOverride}
					}
					if tc.composerDelay && waited && statusReads == 0 {
						return Result{Out: "example-model high · " + cwd + "\n"}
					}
					return Result{Out: "› Ask Codex to do anything\n\nexample-model high · " + cwd + "\n"}
				case strings.HasPrefix(args, "agent prompt"):
					if tc.composerDelay && statusReads < 2 {
						t.Fatal("submitted before the composer appeared")
					}
					pointer = c.Args[len(c.Args)-1]
				case args == "pane close w:p1":
					closed = true
				}
				return Result{}
			}}
			err := a.Spawn(t.Context(), s)
			if waited == tc.startTimeout {
				t.Fatalf("startup idle wait did not run: %v", err)
			}
			if tc.recovers {
				if err != nil || pointer == "" || closed {
					t.Fatalf("ready reviewer: rc=%d submitted=%v closed=%v err=%v", code(err), pointer != "", closed, err)
				}
				return
			}
			if pointer != "" || err == nil || closed != tc.closes {
				t.Fatalf("failed landing: submitted=%v closed=%v want closed=%v err=%v", pointer != "", closed, tc.closes, err)
			}
			// A startup timeout keeps its own error; cleanup refuses by closing nothing.
			if (tc.mismatch != "" && !tc.waitTimeout || tc.sessionMode == "replace_at_gate") && SpawnRefusalCode(err.Error(), code(err)) != "state_conflict" {
				t.Fatalf("identity mismatch classified incorrectly: rc=%d err=%v", code(err), err)
			}
			if tc.closes && !tc.waitTimeout && !tc.startTimeout && SpawnRefusalCode(err.Error(), code(err)) != "submit_unconfirmed" {
				t.Fatalf("readiness timeout classified incorrectly: rc=%d err=%v", code(err), err)
			}
			if tc.sessionMode == "during_cleanup" && a.Now().Sub(waitedAt) < codexLandingIdleTimeout+2*FailedSpawnCloseSettle {
				t.Fatal("closed without a fresh settle after the session was confirmed")
			}
			if tc.closes && a.Now().Sub(waitedAt) < codexLandingIdleTimeout {
				t.Fatalf("landing stopped before the readiness bound: %s", a.Now().Sub(waitedAt))
			}
		})
	}
}

// codexQueuedFollowUpScreen is Codex's pending input preview over an empty
// composer that still shows the placeholder (node_reap_composer_test.go).
const codexQueuedFollowUpScreen = "• Queued follow-up inputs\n" +
	"  ↳ a message the agent has not read\n" +
	"    ⇧← edit last queued message\n" +
	"\n" +
	"› Ask Codex to do anything\n\n" +
	"example-model high · ~/tree"

func TestCodexComposerReadyHoldsBehindQueuedInputs(t *testing.T) {
	a := testApp(t)
	cwd := filepath.Join(a.Home, "tree")
	launch := Launch{ModelID: "example-model", Effort: "high"}
	composer := "› Ask Codex to do anything\n\nexample-model high · ~/tree"
	for _, tc := range []struct {
		name, screen string
		ready        bool
	}{
		{"empty composer", composer, true},
		{"queued follow-ups", codexQueuedFollowUpScreen, false},
		{"queued after next tool call", "• Messages to be submitted after next tool call\n  ↳ one\n\n" + composer, false},
		{"queued at end of turn", "• Messages to be submitted at end of turn\n  ↳ one\n  ↳ two\n\n" + composer, false},
		{"old heading far above", "• Queued follow-up inputs\n  ↳ one\n\nplain row\n\n" + composer, true},
	} {
		if got := a.codexComposerReady(tc.screen, cwd, launch); got != tc.ready {
			t.Errorf("%s: ready = %v, want %v", tc.name, got, tc.ready)
		}
	}
}
