package fleet

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mgh3326/panewire/internal/loginscreen"
)

func loginScreenWithURL(url string) string {
	return "  Open the URL below in your browser:\n  " + url + "\n  After authenticating, copy the code displayed in the browser and paste it below:\n  > "
}

func savedFailureCaptures(t *testing.T, a *App, job string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(a.Jobs, job, "spawn-failure-*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

func TestAgyLoginScreenClosesPaneAndStaysRetryable(t *testing.T) {
	for _, tc := range []struct {
		name           string
		initialSession json.RawMessage
		cleanupStatus  string
		cleanupScreen  string
		secondRead     string
	}{
		{
			name:          "no session id",
			cleanupStatus: "idle",
			cleanupScreen: briefLoginScreenFixture,
		},
		{
			name:           "matching recorded session id",
			initialSession: json.RawMessage(`{"source":"herdr:agy","agent":"agy","kind":"id","value":"session-1"}`),
			cleanupStatus:  "idle",
			cleanupScreen:  briefLoginScreenFixture,
		},
		{
			name:          "blocked status on login screen",
			cleanupStatus: "blocked",
			cleanupScreen: briefLoginScreenFixture,
		},
		{
			name:          "url changes between reads",
			cleanupStatus: "idle",
			cleanupScreen: loginScreenWithURL("https://example.invalid/auth?state=one"),
			secondRead:    loginScreenWithURL("https://example.invalid/auth?state=two"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, fr := agySpawnFixture(t)
			retrySafe := false
			retryObserved := false
			a.ObserveRetryable = func(safe bool) {
				retrySafe = safe
				retryObserved = true
			}
			base := fr.Do
			started, sent, closed := false, false, false
			captureSavedBeforeClose := false
			postSendReads := 0
			returns := 0
			fr.Do = func(c Command) Result {
				args := strings.Join(c.Args, " ")
				switch {
				case strings.HasPrefix(args, "agent start"):
					started = true
				case strings.HasPrefix(args, "agent prompt"):
					sent = true
					return Result{}
				case strings.Contains(args, "send-keys"):
					returns++
					return Result{}
				case started && strings.HasPrefix(args, "agent list"):
					row := Agent{Pane: "w:p1", Name: s.Label, Kind: "agy", Status: "idle", CWD: s.CWD, Session: tc.initialSession}
					if postSendReads > 0 && tc.cleanupStatus != "" {
						row.Status = tc.cleanupStatus
					}
					raw, _ := json.Marshal(map[string]any{"agents": []Agent{row}})
					return Result{Out: string(raw)}
				case strings.HasPrefix(args, "agent read w:p1 "):
					return Result{Out: tc.cleanupScreen}
				case sent && strings.HasPrefix(args, "pane read w:p1 "):
					postSendReads++
					// read 1: confirmBrief poll; read 2: captureFailure; read 3: settle read 1; read 4: settle read 2.
					if tc.secondRead != "" && postSendReads >= 4 {
						return Result{Out: tc.secondRead}
					}
					return Result{Out: tc.cleanupScreen}
				case args == "pane close w:p1":
					if captures := savedFailureCaptures(t, a, s.Job); len(captures) > 0 {
						data, err := os.ReadFile(captures[0])
						if err == nil && loginscreen.Matches("agy", string(data)) {
							captureSavedBeforeClose = true
						}
					}
					closed = true
					return Result{}
				}
				return base(c)
			}
			err := a.Spawn(t.Context(), s)
			if code(err) != exitSubmitUnconfirmed || !strings.Contains(err.Error(), "login screen") {
				t.Fatalf("err=%v (code=%d), want rc %d login screen refusal", err, code(err), exitSubmitUnconfirmed)
			}
			if !sent || returns != 0 {
				t.Fatalf("sent=%v returns=%d, want brief sent and no Return pressed", sent, returns)
			}
			if !closed {
				t.Fatalf("pane was not closed; events=%v", eventKindsOf(t, a, s.Job))
			}
			if !captureSavedBeforeClose {
				t.Fatal("spawn-failure capture was not saved with the login screen before pane close")
			}
			if !retryObserved || !retrySafe {
				t.Fatalf("retryObserved=%v retrySafe=%v, want true/true", retryObserved, retrySafe)
			}
			kinds := eventKindsOf(t, a, s.Job)
			if !slices.Contains(kinds, "job.brief_sent") || !slices.Contains(kinds, "job.spawn_retryable") {
				t.Fatalf("events=%v, want job.brief_sent and job.spawn_retryable", kinds)
			}
			if slices.Contains(kinds, "job.cleanup_refused") || slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.spawned") {
				t.Fatalf("unexpected events=%v", kinds)
			}
		})
	}
}

func TestAgyLoginScreenKeepsPaneOnUnconfirmedCleanup(t *testing.T) {
	for _, tc := range []struct {
		name           string
		initialSession json.RawMessage
		change         func(*Agent)
		duplicate      bool
		captureScreen  string
		secondRead     string
		closeFails     bool
	}{
		{
			name:   "another label",
			change: func(r *Agent) { r.Name = "other-label" },
		},
		{
			name:   "another cwd",
			change: func(r *Agent) { r.CWD = "/work/other" },
		},
		{
			name:   "status working",
			change: func(r *Agent) { r.Status = "working" },
		},
		{
			name: "session id not recorded",
			change: func(r *Agent) {
				r.Session = json.RawMessage(`{"source":"herdr:agy","agent":"agy","kind":"id","value":"unexpected"}`)
			},
		},
		{
			name:           "different session id",
			initialSession: json.RawMessage(`{"source":"herdr:agy","agent":"agy","kind":"id","value":"session-1"}`),
			change: func(r *Agent) {
				r.Session = json.RawMessage(`{"source":"herdr:agy","agent":"agy","kind":"id","value":"session-2"}`)
			},
		},
		{
			name:           "recorded session disappeared",
			initialSession: json.RawMessage(`{"source":"herdr:agy","agent":"agy","kind":"id","value":"session-1"}`),
			change:         func(r *Agent) { r.Session = nil },
		},
		{
			name:       "screen no longer matches on second read",
			secondRead: briefIdleAgyScreenFixture,
		},
		{
			name:          "capture no longer matches",
			captureScreen: briefIdleAgyScreenFixture,
		},
		{
			name:   "focused pane",
			change: func(r *Agent) { r.Focused = true },
		},
		{
			name:      "duplicate pane row",
			duplicate: true,
		},
		{
			name:       "close fails",
			closeFails: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, fr := agySpawnFixture(t)
			retrySafe := true
			a.ObserveRetryable = func(safe bool) { retrySafe = safe }
			base := fr.Do
			started, sent, closed := false, false, false
			postSendReads := 0
			fr.Do = func(c Command) Result {
				args := strings.Join(c.Args, " ")
				switch {
				case strings.HasPrefix(args, "agent start"):
					started = true
				case strings.HasPrefix(args, "agent prompt"):
					sent = true
					return Result{}
				case started && strings.HasPrefix(args, "agent list"):
					row := Agent{Pane: "w:p1", Name: s.Label, Kind: "agy", Status: "idle", CWD: s.CWD, Session: tc.initialSession}
					if postSendReads > 0 && tc.change != nil {
						tc.change(&row)
					}
					rows := []Agent{row}
					if postSendReads > 0 && tc.duplicate {
						rows = append(rows, row)
					}
					raw, _ := json.Marshal(map[string]any{"agents": rows})
					return Result{Out: string(raw)}
				case strings.HasPrefix(args, "agent read w:p1 "):
					return Result{Out: briefLoginScreenFixture}
				case sent && strings.HasPrefix(args, "pane read w:p1 "):
					postSendReads++
					if postSendReads == 2 && tc.captureScreen != "" {
						return Result{Out: tc.captureScreen}
					}
					if postSendReads >= 4 && tc.secondRead != "" {
						return Result{Out: tc.secondRead}
					}
					return Result{Out: briefLoginScreenFixture}
				case args == "pane close w:p1":
					if tc.closeFails {
						return Result{Code: 1, Err: "close failed"}
					}
					closed = true
					return Result{}
				}
				return base(c)
			}
			err := a.Spawn(t.Context(), s)
			if code(err) != exitSubmitUnconfirmed {
				t.Fatalf("code=%d err=%v, want %d", code(err), err, exitSubmitUnconfirmed)
			}
			if !strings.Contains(err.Error(), "pane w:p1 was kept open") {
				t.Fatalf("err=%v, want kept-open notice", err)
			}
			if closed || retrySafe {
				t.Fatalf("closed=%v retrySafe=%v, want false/false", closed, retrySafe)
			}
			if captures := savedFailureCaptures(t, a, s.Job); len(captures) != 1 {
				t.Fatalf("saved captures=%d, want 1", len(captures))
			}
			kinds := eventKindsOf(t, a, s.Job)
			if !slices.Contains(kinds, "job.cleanup_refused") || !slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.spawn_retryable") {
				t.Fatalf("events=%v, want cleanup_refused and cleanup_pending without spawn_retryable", kinds)
			}
		})
	}
}
