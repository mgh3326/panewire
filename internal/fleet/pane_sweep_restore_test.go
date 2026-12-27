package fleet

import (
	"strings"
	"testing"
	"time"
)

func TestFailedSpawnRestore(t *testing.T) {
	const missing = `{"error":{"code":"pane_not_found","message":"pane p-j not found"}}`
	const restored = `{"result":{"pane":{"pane_id":"p-j","restore_error":"Saved directory is unavailable. /work/j","agent_status":"unknown"}}}`
	for _, tc := range []struct{ name, read, get, reason string }{
		{"missing screen", missing, restored, ""},
		{"no error", missing, `{"result":{"pane":{"pane_id":"p-j","agent_status":"unknown"}}}`, "screen_save_failed"},
		{"other error", `{"error":{"code":"session_not_found"}}`, restored, "screen_save_failed"},
		{"wrong pane", missing, strings.ReplaceAll(restored, "p-j", "p-other"), "screen_save_failed"},
		{"agent present", missing, restored, "screen_save_failed"},
		{"close refused", missing, restored, "close_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.failedSpawn("j", "cleanup_pending")
			if tc.name == "agent present" {
				f.agentOn(pane, "agent-j", "idle")
			} else {
				f.shellOn(pane, "agent-j")
			}
			base := f.runner.Do
			f.runner.Do = func(c Command) Result {
				if c.Name == "herdr" {
					switch strings.Join(c.Args, " ") {
					case "pane read p-j":
						return Result{Code: 1, Err: tc.read}
					case "pane get p-j":
						return Result{Out: tc.get}
					case "pane close p-j":
						if tc.reason == "close_failed" {
							return Result{Code: 1, Err: missing}
						}
					}
				}
				return base(c)
			}
			f.passAt("j", 25*time.Hour)
			if tc.reason == "" {
				f.wantEnded("j", pane, true)
				if !f.infoHas("failed spawn closed", "screen=unavailable", "reason=restore_error") {
					t.Fatalf("info=%v", f.info)
				}
				return
			}
			if tc.reason == "screen_save_failed" {
				f.wantKept("j")
			}
			if !f.infoHas("reason="+tc.reason) || len(f.lost("j")) != 0 {
				t.Fatalf("info=%v", f.info)
			}
		})
	}
}
