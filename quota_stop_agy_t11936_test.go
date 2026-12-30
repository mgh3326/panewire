package panewire

// hk 11936: a pane stopped at agy's plan limit is a quota stop that goes the
// way a codex stop goes, and nothing presses a key in its dialog. Fake herdr
// only.

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func t11936Screen(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("internal", "quotastop", "testdata", "agy_limit_dialog_login_retry.txt"))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// t11936Closed is the captured screen with the dialog closed: everything from
// the dialog's head row through its "Keyboard:" row is gone.
func t11936Closed(t *testing.T) string {
	t.Helper()
	screen := t11936Screen(t)
	start := strings.Index(screen, "\nQuota limit reached")
	key := strings.Index(screen, "\nKeyboard:")
	if start < 0 || key < start {
		t.Fatal("the captured screen has no dialog")
	}
	return screen[:start] + screen[key+1+strings.Index(screen[key+1:], "\n"):]
}

// t11936FakeHerdr answers for a pane of agent showing screen and records every
// call's arguments, one call per line.
func t11936FakeHerdr(t *testing.T, agent, screen string) (calls func() []string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "screen"), []byte(screen), 0600); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\nd=" + shellQuote(dir) + "\n" +
		"printf '%s\\n' \"$*\" >> \"$d/calls\"\n" +
		"case \"$1 $2\" in\n" +
		"'agent explain') echo '{\"agent\":\"" + agent + "\"}' ;;\n" +
		"'agent get') echo '{\"result\":{\"agent\":{\"agent\":\"" + agent + "\"}}}' ;;\n" +
		"'agent read'|'pane read') cat \"$d/screen\" ;;\n" +
		"esac\n"
	installFakeHerdr(t, dir, script)
	return func() []string {
		b, err := os.ReadFile(filepath.Join(dir, "calls"))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return strings.Split(strings.TrimSpace(string(b)), "\n")
	}
}

// t11936Typed returns the calls that type or press: any of them could answer a
// dialog.
func t11936Typed(calls []string) []string {
	var typed []string
	for _, call := range calls {
		for _, verb := range []string{"agent prompt ", "agent send", "pane send-", "pane run "} {
			if strings.HasPrefix(call, verb) {
				typed = append(typed, call)
			}
		}
	}
	return typed
}

// The stop is recorded and then waits or is handed over by the rules a codex
// stop follows. The open dialog is a choice and is handed over at once; a
// closed one waits, and at the reset the resume is refused and handed over
// (neither agy nor codex has a composer the resume guard can prove empty).
// The job is spawned by the real herdr read and send calls, so the record of
// calls is everything the pane received.
func TestQuotaStopAgyGoesTheCodexWay_t11936(t *testing.T) {
	codex, err := os.ReadFile("testdata/quota-stop/codex.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, agent, screen     string
		decision, reason        string
		finalDecision, finalWhy string
		pool, reset             string
	}{
		{name: "agy dialog", agent: "agy", screen: t11936Screen(t), pool: "agy", decision: "handover", reason: "choice_dialog", finalDecision: "handover", finalWhy: "choice_dialog"},
		{name: "agy dialog closed", agent: "agy", screen: t11936Closed(t), pool: "agy", decision: "wait", reason: "reset_within_default_expected", finalDecision: "handover", finalWhy: "submission_unproven"},
		{name: "codex", agent: "codex", screen: string(codex), pool: "codex", decision: "wait", reason: "reset_within_default_expected", finalDecision: "handover", finalWhy: "submission_unproven"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := t11936FakeHerdr(t, tc.agent, tc.screen)
			rig := newIdleWakeTestRig(t, time.Second)
			// An hour before the captured screen's reset, on the host's clock.
			rig.now = time.Date(2027, 1, 6, 11, 0, 0, 0, time.Local)
			root := rig.manager.inboxRoot
			events := filepath.Join(root, "jobs", "job-active", "events")
			if err := os.MkdirAll(events, 0700); err != nil {
				t.Fatal(err)
			}
			stamp := time.Now().UTC().Format(time.RFC3339)
			for name, body := range map[string]string{
				"00001-job.claimed.json": `{"kind":"job.claimed","type":"job.claimed","created_at":"` + stamp + `","agent_label":"worker-synthetic","owner_lane":"owner","role":"implementer","epoch":1}`,
				"00002-job.spawned.json": `{"kind":"job.spawned","type":"job.spawned","created_at":"` + stamp + `","pane_id":"workspace:pane-1"}`,
			} {
				if err := os.WriteFile(filepath.Join(events, name), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			q, err := newQuotaStopManager(rig.store, root, true, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			rig.manager.quota = q
			notes := 0
			policy := "## Values\n- default_expected: 1d\n- urgent_priorities: [1, 2]\n- max_waits: 1\n- resume_text: \"continue\"\n"
			q.hk = quotaStopHKFixture(quotaPolicyAnswer(policy), `{"tasks":[{"priority":3,"refs":{"job_id":"job-active"}}]}`, &notes)
			stubDetachedWatcher(t)

			recorded := func() (pool, reset, decision, reason string) {
				t.Helper()
				if err := rig.store.db.QueryRow(`SELECT pool,reset,decision,reason FROM quota_stop_decisions WHERE job='job-active'`).Scan(&pool, &reset, &decision, &reason); err != nil {
					t.Fatal(err)
				}
				return
			}
			rig.observe("working", 1, rig.now)
			rig.observe("idle", 2, rig.now.Add(time.Second))
			rig.manager.Tick(context.Background(), rig.now.Add(5*time.Second))
			if len(rig.requests) != 1 {
				t.Fatalf("settled candidates = %d, want 1", len(rig.requests))
			}
			rig.route(0, "owner")
			rig.manager.Tick(context.Background(), rig.now.Add(6*time.Second))
			pool, reset, decision, reason := recorded()
			if pool != tc.pool || decision != tc.decision || reason != tc.reason {
				t.Fatalf("pool=%s decision=%s reason=%s, want %s %s %s", pool, decision, reason, tc.pool, tc.decision, tc.reason)
			}
			if want := time.Date(2027, 1, 6, 12, 7, 0, 0, time.Local).UTC().Format(time.RFC3339); tc.agent == "agy" && reset != want {
				t.Fatalf("reset=%s, want %s", reset, want)
			}
			// Past either reset: a wait is due.
			rig.manager.Tick(context.Background(), rig.now.Add(2*time.Hour))
			rig.manager.Tick(context.Background(), rig.now.Add(2*time.Hour+time.Minute))
			if _, _, decision, reason = recorded(); decision != tc.finalDecision || reason != tc.finalWhy {
				t.Fatalf("after the reset decision=%s reason=%s, want %s %s", decision, reason, tc.finalDecision, tc.finalWhy)
			}
			if notes == 0 {
				t.Fatal("no hk quota-stop note was written")
			}
			got := calls()
			if len(t11936Typed(got)) != 0 {
				t.Fatalf("the pane received input: %q", t11936Typed(got))
			}
			if !strings.Contains(strings.Join(got, "\n"), "agent read workspace:pane-1") {
				t.Fatalf("the pane was never read: %q", got)
			}
		})
	}
}

// Nothing is sent to the open dialog by a relay or a resume, and nothing
// retries at once.
func TestRelayRefusesAgyQuotaDialog_t11936(t *testing.T) {
	calls := t11936FakeHerdr(t, "agy", t11936Screen(t))
	result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", task687Text(1193601, task626Text), nil)
	if result.Outcome != relayInjectMaybeInPane || result.Evidence != "presend:agy_quota_dialog" {
		t.Fatalf("result=%+v, want presend:agy_quota_dialog", result)
	}
	if relayRetriesOnce(result) || !relayProvesUntyped(result) {
		t.Fatalf("retries=%t untyped=%t", relayRetriesOnce(result), relayProvesUntyped(result))
	}
	if got := calls(); len(t11936Typed(got)) != 0 {
		t.Fatalf("the pane received input: %q", t11936Typed(got))
	}
}

// The same screen in another harness's pane, and an agy pane whose dialog is
// closed, take the send as before.
func TestRelayAgyDialogGuardIsAgyOnly_t11936(t *testing.T) {
	for _, tc := range []struct{ name, agent, screen string }{
		{"codex", "codex", t11936Screen(t)},
		{"agy closed", "agy", t11936Closed(t)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := t11936FakeHerdr(t, tc.agent, tc.screen)
			result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", task687Text(1193602, task626Text), nil)
			if result.Evidence == "presend:agy_quota_dialog" {
				t.Fatalf("result=%+v", result)
			}
			if got := calls(); !strings.Contains(strings.Join(got, "\n"), "agent prompt w1:p1") {
				t.Fatalf("nothing was sent: %q", got)
			}
		})
	}
}
