package panewire

// hk 9402: a held lane event to a post-READY author is delivered, not dropped
// job_ended. A worker's READY or panewire done writes job.completed while its
// lane still runs the PR author's agent (the author stays the PR's owner until
// merge), so an order from the owner lane keeps the existing cmd/omp hold and
// is typed when the pane turns idle. A job ended without completing (job.lost,
// job.revoked, ...) drops the row as job_ended, and a reused pane drops it by
// the lease gate.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// postReadyWriteJobEvents writes the node's own record of the worker lane's
// job: a claim event followed by each end event kind in order, so the last one
// is the last end event.
func postReadyWriteJobEvents(t *testing.T, inboxRoot string, kinds ...string) {
	t.Helper()
	events := filepath.Join(inboxRoot, "jobs", t3276Worker, "events")
	if err := os.MkdirAll(events, 0o700); err != nil {
		t.Fatal(err)
	}
	write := func(index int, kind string) {
		t.Helper()
		payload := map[string]any{"job_id": t3276Worker, "agent_label": t3276Worker}
		if kind == "quota_pool.release" || kind == "quota_pool.release.force" {
			// The payload internal/arbiter/lease.go records for a release.
			payload = map[string]any{
				"job_id":     t3276Worker,
				"pool":       "pool-a",
				"profile":    "profile-a",
				"started_at": "2026-12-20T00:00:00Z",
				"forced":     kind == "quota_pool.release.force",
			}
		}
		body, _ := json.Marshal(map[string]any{"kind": kind, "job_id": t3276Worker, "payload": payload})
		name := fmt.Sprintf("%05d-%s.json", index, kind)
		if err := os.WriteFile(filepath.Join(events, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(1, "job.claim")
	for offset, kind := range kinds {
		write(2+offset, kind)
	}
}

// postReadyOmpPane is a shell herdr for one omp pane. The status and the
// occupant name are files the test changes. Reads serve the pre screens until
// an agent prompt, then the post screens; the post screens carry the captured
// submitted transcript with the typed text at the marker.
type postReadyOmpPane struct {
	dir string
	t   *testing.T
}

func postReadyOmpInstall(t *testing.T, status string) *postReadyOmpPane {
	t.Helper()
	dir := t.TempDir()
	pane := &postReadyOmpPane{dir: dir, t: t}
	pane.write("status", status+"\n")
	pane.write("name", t3276Worker+"\n")
	pane.write("terminal", "term-a\n")
	idle := ompFixture(t, "idle-empty-visible.txt")
	for _, key := range []string{"visible", "recent-unwrapped"} {
		pane.write("pre."+key, idle)
		pane.write("post."+key, idle)
	}
	script := `#!/bin/sh
d='` + dir + `'
echo "$1 $2" >> "$d/calls"
case "$1 $2" in
"agent get")
  if [ -f "$d/gone" ]; then printf '{"error":{"code":"agent_not_found","message":"no agent on pane"}}\n'; exit 0; fi
  printf '{"result":{"type":"agent_info","agent":{"agent":"omp","agent_status":"%s","name":"%s","pane_id":"w1:pW","terminal_id":"%s"}}}\n' "$(cat "$d/status")" "$(cat "$d/name")" "$(cat "$d/terminal")" ;;
"agent read"|"pane read") src=visible; lines=60; prev=
  for a in "$@"; do [ "$prev" = "--source" ] && src=$a; [ "$prev" = "--lines" ] && lines=$a; prev=$a; done
  case "$src" in recent-unwrapped) key=recent-unwrapped ;; *) key=visible ;; esac
  phase=pre; [ -f "$d/prompted" ] && phase=post
  tail -n "$lines" "$d/$phase.$key" ;;
"agent prompt") printf '%s\n' "$4" >> "$d/typed"; touch "$d/prompted" ;;
esac
`
	installFakeHerdr(t, dir, script)
	return pane
}

func (pane *postReadyOmpPane) write(name, body string) {
	pane.t.Helper()
	if err := os.WriteFile(filepath.Join(pane.dir, name), []byte(body), 0o600); err != nil {
		pane.t.Fatal(err)
	}
}

func (pane *postReadyOmpPane) setStatus(status string) {
	pane.t.Helper()
	pane.write("status", status+"\n")
}

func (pane *postReadyOmpPane) setName(name string) {
	pane.t.Helper()
	pane.write("name", name+"\n")
}

// setEcho makes the post-prompt screens the captured submitted screen with
// typed in place of the marker.
func (pane *postReadyOmpPane) setEcho(typed string) {
	pane.t.Helper()
	echo := ompScreen("submitted-visible.txt", typed)
	for _, key := range []string{"visible", "recent-unwrapped"} {
		pane.write("post."+key, echo)
	}
}

func (pane *postReadyOmpPane) calls(t *testing.T, pair string) int {
	t.Helper()
	return (&t3330CmdPane{dir: pane.dir}).calls(t, pair)
}

func (pane *postReadyOmpPane) typed() []string {
	return (&t3384Pane{dir: pane.dir}).typed(pane.t)
}

// Table row 1: a job.completed lane whose pane still hosts the lane's agent
// keeps the held row past the old working wait and types it when the pane
// turns idle.
func TestPostReadyHoldOmpCompletedStaysHeldTypedOnIdle(t *testing.T) {
	rig, clock := t3411Start(t)
	root := t.TempDir()
	rig.node.jobsInboxRoot = root
	postReadyWriteJobEvents(t, root, "job.completed")
	pane := postReadyOmpInstall(t, "working")
	held := t3384Hold(t, rig, relayDeliverDirective)
	want := t3276TypedFor(held[0])
	pane.setEcho(want)

	t3411ExpireWorking(t, rig, clock, defaultRelayMaxWait+time.Minute)

	if got := pane.calls(t, "agent prompt"); got != 0 {
		t.Fatalf("agent prompt called %d times while the completed job's pane was working, want 0", got)
	}
	if kinds, _ := rig.drainEvents(); len(kinds) != 0 {
		t.Fatalf("events=%v after the old max_wait, want none: a completed job keeps its held row", kinds)
	}
	rows := t3384HeldRows(t, rig)
	if len(rows) != 1 || rows[0].EventID != held[0].EventID {
		t.Fatalf("held rows=%+v, want row %d still held", rows, held[0].EventID)
	}

	pane.setStatus("idle")
	rig.node.relayBusyManager().release(t.Context(), "w1:pW", false)

	if got := pane.calls(t, "agent prompt"); got != 1 {
		t.Fatalf("agent prompt called %d times after idle, want 1 (typed=%q)", got, pane.typed())
	}
	if typed := pane.typed(); len(typed) != 1 || typed[0] != want {
		t.Fatalf("typed=%q, want the row text %q", typed, want)
	}
	kinds, payloads := rig.drainEvents()
	if t3276Count(kinds, "relay.delivered") != 1 || t3276Count(kinds, "relay.dropped") != 0 || t3276Count(kinds, "relay.unconfirmed") != 0 {
		t.Fatalf("events=%v, want one proven relay.delivered (reason=%q)", kinds, payloads["relay.delivered"].Reason)
	}
	if rows := t3384HeldRows(t, rig); len(rows) != 0 {
		t.Fatalf("held rows=%+v after the idle delivery, want none", rows)
	}
	if row := rig.row(held[0].EventID); row.DeliveredAt == "" {
		t.Fatalf("the delivered row stayed undelivered: %+v", row)
	}
}

// A normal quota-backed completion writes job.completed and then
// quota_pool.release for the same attempt (internal/fleet/lifecycle_done.go
// calls releaseQuota after the event). The ordinary cleanup must leave the
// completion standing: the held row stays through the working wait and is
// typed when the pane turns idle.
func TestPostReadyHoldCompletedQuotaReleaseKeepsHold(t *testing.T) {
	rig, clock := t3411Start(t)
	root := t.TempDir()
	rig.node.jobsInboxRoot = root
	postReadyWriteJobEvents(t, root, "job.completed", "quota_pool.release")
	pane := postReadyOmpInstall(t, "working")
	held := t3384Hold(t, rig, relayDeliverDirective)
	want := t3276TypedFor(held[0])
	pane.setEcho(want)

	t3411ExpireWorking(t, rig, clock, defaultRelayMaxWait+time.Minute)

	if got := pane.calls(t, "agent prompt"); got != 0 {
		t.Fatalf("agent prompt called %d times while the completed job's pane was working, want 0", got)
	}
	if kinds, payloads := rig.drainEvents(); len(kinds) != 0 {
		t.Fatalf("events=%v dropped=%+v after the old max_wait, want none: quota cleanup after a completion keeps the held row", kinds, payloads["relay.dropped"])
	}
	rows := t3384HeldRows(t, rig)
	if len(rows) != 1 || rows[0].EventID != held[0].EventID {
		t.Fatalf("held rows=%+v, want row %d still held", rows, held[0].EventID)
	}

	pane.setStatus("idle")
	rig.node.relayBusyManager().release(t.Context(), "w1:pW", false)

	if got := pane.calls(t, "agent prompt"); got != 1 {
		t.Fatalf("agent prompt called %d times after idle, want 1 (typed=%q)", got, pane.typed())
	}
	if typed := pane.typed(); len(typed) != 1 || typed[0] != want {
		t.Fatalf("typed=%q, want the row text %q", typed, want)
	}
	kinds, payloads := rig.drainEvents()
	if t3276Count(kinds, "relay.delivered") != 1 || t3276Count(kinds, "relay.dropped") != 0 || t3276Count(kinds, "relay.unconfirmed") != 0 {
		t.Fatalf("events=%v, want one proven relay.delivered (reason=%q)", kinds, payloads["relay.delivered"].Reason)
	}
	if rows := t3384HeldRows(t, rig); len(rows) != 0 {
		t.Fatalf("held rows=%+v after the idle delivery, want none", rows)
	}
	if row := rig.row(held[0].EventID); row.DeliveredAt == "" {
		t.Fatalf("the delivered row stayed undelivered: %+v", row)
	}
}

// Table row 2: the same job.completed held row, but the pane is reused by
// another occupant: the lease gate drops it, nothing is typed.
func TestPostReadyHoldCompletedPaneReusedDroppedByLease(t *testing.T) {
	rig, clock := t3411Start(t)
	root := t.TempDir()
	rig.node.jobsInboxRoot = root
	postReadyWriteJobEvents(t, root, "job.completed")
	pane := postReadyOmpInstall(t, "working")
	held := t3384Hold(t, rig, relayDeliverDirective)

	t3411ExpireWorking(t, rig, clock, defaultRelayMaxWait+time.Minute)
	if rows := t3384HeldRows(t, rig); len(rows) != 1 {
		t.Fatalf("held rows=%+v, want the row kept while the pane still hosts the agent", rows)
	}

	pane.setName("wk-reused")
	clock.advance(relayCmdHoldRecheck + time.Minute)
	rig.node.relayBusyManager().releaseWorking(t.Context(), "w1:pW", true)

	if got := pane.calls(t, "agent prompt"); got != 0 {
		t.Fatalf("agent prompt called %d times on a reused pane, want 0", got)
	}
	kinds, payloads := rig.drainEvents()
	if t3276Count(kinds, "relay.dropped") != 1 || payloads["relay.dropped"].Reason != "pane_occupant_changed" || t3276Count(kinds, "relay.unconfirmed") != 0 {
		t.Fatalf("events=%v dropped=%+v, want one relay.dropped pane_occupant_changed", kinds, payloads["relay.dropped"])
	}
	if rows := t3384HeldRows(t, rig); len(rows) != 0 {
		t.Fatalf("held rows=%+v after the pane was reused, want none", rows)
	}
	if row := rig.row(held[0].EventID); row.DeliveredAt != "" {
		t.Fatalf("a dropped row was marked delivered: %+v", row)
	}
}

// Table row 3: any other end kind drops the held row as job_ended, and the
// last end event decides (a later job.lost after job.completed still ends it).
func TestPostReadyHoldLostAndRevokedDropJobEnded(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kinds []string
	}{
		{"lost", []string{"job.lost"}},
		{"revoked", []string{"job.revoked"}},
		{"quota-release-standalone", []string{"quota_pool.release"}},
		{"quota-release-force", []string{"job.completed", "quota_pool.release.force"}},
		{"completed-then-lost", []string{"job.completed", "job.lost"}},
		{"completed-quota-release-then-lost", []string{"job.completed", "quota_pool.release", "job.lost"}},
		{"completed-quota-release-then-revoked", []string{"job.completed", "quota_pool.release", "job.revoked"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig, clock := t3411Start(t)
			root := t.TempDir()
			rig.node.jobsInboxRoot = root
			postReadyWriteJobEvents(t, root, tc.kinds...)
			pane := postReadyOmpInstall(t, "working")
			held := t3384Hold(t, rig, relayDeliverDirective)

			clock.advance(defaultRelayMaxWait + time.Minute)
			rig.node.relayBusyManager().releaseWorking(t.Context(), "w1:pW", true)

			if got := pane.calls(t, "agent prompt"); got != 0 {
				t.Fatalf("agent prompt called %d times for an ended job, want 0", got)
			}
			kinds, payloads := rig.drainEvents()
			if t3276Count(kinds, "relay.dropped") != 1 || payloads["relay.dropped"].Reason != relayDroppedJobEnded || t3276Count(kinds, "relay.unconfirmed") != 0 {
				t.Fatalf("events=%v dropped=%+v, want one relay.dropped %s", kinds, payloads["relay.dropped"], relayDroppedJobEnded)
			}
			if rows := t3384HeldRows(t, rig); len(rows) != 0 {
				t.Fatalf("held rows=%+v after the job ended, want none", rows)
			}
			if row := rig.row(held[0].EventID); row.DeliveredAt != "" {
				t.Fatalf("a dropped row was marked delivered: %+v", row)
			}
		})
	}
}

// Table row 4: a cmd-harness row behaves like the omp row. The lane's job is
// job.completed and the pane still hosts its agent, so the held row stays past
// the old max_wait and is typed once through pane transport when the pane
// turns idle.
func TestPostReadyHoldCmdCompletedStaysHeldTypedOnIdle(t *testing.T) {
	rig, clock := t3411Start(t)
	root := t.TempDir()
	rig.node.jobsInboxRoot = root
	postReadyWriteJobEvents(t, root, "job.completed")
	pane := t3384Install(t, "cmd", "working")
	held := t3384Hold(t, rig, relayDeliverDirective)

	t3411ExpireWorking(t, rig, clock, defaultRelayMaxWait+time.Minute)

	t3411AssertNothingTyped(t, pane)
	if kinds, _ := rig.drainEvents(); len(kinds) != 0 {
		t.Fatalf("events=%v after the old max_wait, want none: a completed job keeps its held row", kinds)
	}
	rows := t3384HeldRows(t, rig)
	if len(rows) != 1 || rows[0].EventID != held[0].EventID {
		t.Fatalf("held rows=%+v, want row %d still held", rows, held[0].EventID)
	}

	pane.setStatus(t, "idle")
	rig.node.relayBusyManager().release(t.Context(), "w1:pW", false)

	if got := pane.calls(t, "pane send-text"); got != 1 {
		t.Fatalf("pane send-text called %d times after idle, want 1 (typed=%q)", got, pane.typed(t))
	}
	if got := pane.calls(t, "pane send-keys"); got != 1 {
		t.Fatalf("pane send-keys return called %d times after idle, want 1", got)
	}
	kinds, payloads := rig.drainEvents()
	if t3276Count(kinds, "relay.delivered") != 1 || t3276Count(kinds, "relay.dropped") != 0 || t3276Count(kinds, "relay.unconfirmed") != 0 {
		t.Fatalf("events=%v, want one proven relay.delivered", kinds)
	}
	if reason := payloads["relay.delivered"].Reason; !strings.Contains(reason, "nonce_echo+status_working") {
		t.Fatalf("relay.delivered reason=%q, want the echo-and-working proof", reason)
	}
	if rows := t3384HeldRows(t, rig); len(rows) != 0 {
		t.Fatalf("held rows=%+v after the idle delivery, want none", rows)
	}
	if row := rig.row(held[0].EventID); row.DeliveredAt == "" {
		t.Fatalf("the delivered row stayed undelivered: %+v", row)
	}
}
