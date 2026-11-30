package quotastop

import (
	"testing"
	"time"
)

// hk 4542's rule, pinned by hk 7458: a whole old-format log whose only turn
// records are prompt starts never failed a turn, so the session is running and
// a banner on its screen is quoted text. An unknown record here would let the
// screen classifier end the pane.
func TestDevinSessionLogPromptOnlyStaysRunningT7458(t *testing.T) {
	body := []byte(`2026-11-16T10:00:00.000000Z  INFO run_acp_server:acp_bridge_dispatch{method="session/prompt" queue_wait_ms=0}:prompt:session_db_call:session_db_job: chisel_agent::session_db: close time.busy=138ms time.idle=1.02ms
2026-11-16T10:00:00.500000Z  INFO run_acp_server:session_db_call:session_db_job: chisel_agent::session_db: Saved 1 message nodes for session rich-noodle
2026-11-16T10:04:00.000000Z  INFO run_acp_server:acp_bridge_dispatch{method="session/prompt" queue_wait_ms=0}:prompt:await_turn_completion: chisel_agent::acp_server::agent_impl: close time.busy=33.3µs time.idle=2.64s
2026-11-16T10:04:01.000000Z  INFO run_acp_server:session_db_call:session_db_job: chisel_agent::session_db: Saved 2 message nodes for session rich-noodle
`)
	got := parseDevinSessionLog(body, "rich-noodle", false, time.UTC)
	if got.State != DevinSessionRunning {
		t.Fatalf("evidence = %+v, want a prompt-only log to stay running", got)
	}
}
