package fleet

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// newCodexHooksFixture is a Spawn of a Codex seat that proves its launch by
// footer. The pane shows a bare banner on the first read after `agent start`
// (the trust check before the footer loop) and screen on every read after it, so
// the footer loop is what meets the screen. It returns the count of those reads.
func newCodexHooksFixture(t *testing.T, screen string) (*App, Spawn, *fakeRunner, *int) {
	t.Helper()
	t.Setenv("PANEWIRE_E6_ARM", "codex-terra61@high")
	a, s, f, _ := cmdFixture(t)
	s.Profile = "builder-terra61-high"
	q := a.Quota.(*fakeQuota)
	q.LaunchValue = Launch{Profile: "codex-terra61", ModelID: "gpt-6.1-example", Effort: "high", Grade: "A+", Gate: "default"}
	q.GateDo = func(QuotaRequest) (string, error) { return "pool=example profile=codex-terra61\n", nil }
	started, reads := false, 0
	original := f.Do
	f.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		switch {
		case strings.HasPrefix(args, "agent start"):
			started = true
			return Result{}
		case started && strings.HasPrefix(args, "pane process-info"):
			return Result{Out: `{"result":{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":2,"argv0":"codex"}]}}}`}
		case started && strings.HasPrefix(args, "agent list"):
			seq := int64(1)
			raw, _ := json.Marshal(map[string]any{"agents": []Agent{{Pane: "w:p1", Name: s.Label, Kind: "codex", Status: "idle", CWD: s.CWD, StateChangeSeq: &seq, Session: json.RawMessage(`{"source":"herdr:codex","agent":"codex","kind":"id","value":"session-1"}`)}}})
			return Result{Out: string(raw)}
		case started && strings.HasPrefix(args, "pane read"):
			reads++
			if reads == 1 {
				return Result{Out: "  >_ OpenAI Codex (v0.166.0)\n"}
			}
			return Result{Out: screen}
		}
		return original(c)
	}
	return a, s, f, &reads
}

func readFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// jobInput lists the job input the pane received and, as "task claim", a
// task claim hk received.
func jobInput(t *testing.T, f *fakeRunner) []string {
	var got []string
	for _, c := range f.Calls {
		args := strings.Join(c.Args, " ")
		if strings.HasPrefix(args, "agent prompt") || strings.Contains(args, "send-keys") || strings.Contains(args, "send-text") {
			got = append(got, args)
		}
	}
	if hkClaimed(t) {
		got = append(got, "task claim")
	}
	return got
}

func TestCodexHooksReviewScreenRefusesBeforeTheFooterDeadline(t *testing.T) {
	for _, name := range []string{"codex-hooks-review-40col.txt", "codex-hooks-review-62col-trust-error.txt"} {
		t.Run(name, func(t *testing.T) {
			a, s, f, reads := newCodexHooksFixture(t, readFixture(t, name))
			err := a.Spawn(context.Background(), s)
			if code(err) != exitTrustPrompt || err == nil || !strings.HasPrefix(err.Error(), "HOOKS_REVIEW_REQUIRED:") || !strings.Contains(err.Error(), "executing CODEX_HOME") {
				t.Fatalf("hooks review not refused: code=%d err=%v", code(err), err)
			}
			if *reads < 2 {
				t.Fatalf("pane reads after start = %d: the footer loop never polled", *reads)
			}
			if input := jobInput(t, f); len(input) > 0 {
				t.Fatalf("hooks review screen received job input: %v", input)
			}
			if got := SpawnRefusalCode(err.Error(), code(err)); got != "hooks_review" {
				t.Fatalf("refusal code %q", got)
			}
		})
	}
}

func TestCodexTrustPromptStillRefusedInFooterLoop(t *testing.T) {
	a, s, f, _ := newCodexHooksFixture(t, readFixture(t, "codex-trust-current.txt"))
	err := a.Spawn(context.Background(), s)
	if code(err) != exitTrustPrompt || err == nil || !strings.HasPrefix(err.Error(), "WORKSPACE_TRUST_REQUIRED:") {
		t.Fatalf("trust prompt not refused: code=%d err=%v", code(err), err)
	}
	if input := jobInput(t, f); len(input) > 0 {
		t.Fatalf("trust prompt received job input: %v", input)
	}
}

func TestCodexFooterStillProvesLaunchBesideHooksCheck(t *testing.T) {
	footer := "  >_ OpenAI Codex (v0.166.0)\n  directory: ~/tree\n  model: gpt-6.1-example high\n› Ask Codex to do anything\n\n  GPT-6.1 Example high · ~/tree\n  ? for shortcuts\n"
	// The second screen is the footer under agent output that talks about hooks.
	mention := "• Hooks need review? I will list the hooks that changed.\n  Trust all and continue only after the tests pass.\n" + footer
	for name, screen := range map[string]string{"footer": footer, "footer under hooks talk": mention} {
		t.Run(name, func(t *testing.T) {
			a, s, f, reads := newCodexHooksFixture(t, screen)
			err := a.Spawn(context.Background(), s)
			if err != nil && (strings.Contains(err.Error(), "HOOKS_REVIEW_REQUIRED") || strings.Contains(err.Error(), "footer not proven")) {
				t.Fatalf("launch not proven: %v", err)
			}
			if *reads < 2 {
				t.Fatalf("footer loop never read the pane (%d reads): err=%v", *reads, err)
			}
			// The scripted pane never shows the submitted turn, so delivery ends
			// the spawn; reaching it means the footer proved the launch.
			if err != nil && code(err) != exitSubmitUnconfirmed {
				t.Fatalf("spawn failed before delivery: %v", err)
			}
			if len(jobInput(t, f)) == 0 {
				t.Fatal("brief never sent after the footer proof")
			}
		})
	}
}

func TestCodexHooksMentionedInAgentOutputIsNotTheReviewScreen(t *testing.T) {
	for _, screen := range []string{
		"› fix the hooks\n• Hooks need review? I will list the hooks that changed.\n  Trust all and continue only after the tests pass.\n› Ask Codex to do anything\n",
		"  Hooks can run outside the sandbox after you trust them.\n› Ask Codex to do anything\n",
		"› Ask Codex to do anything\nContext 0%",
	} {
		if codexHooksReviewPrompt(screen) {
			t.Fatalf("agent output mistaken for the hooks review screen:\n%s", screen)
		}
	}
	if !codexHooksReviewPrompt(readFixture(t, "codex-hooks-review-40col.txt")) {
		t.Fatal("upstream hooks review snapshot missed")
	}
}

func TestCodexHooksAndTrustBeforeTyping(t *testing.T) {
	for _, name := range []string{"codex-hooks-review-40col.txt", "codex-trust-current.txt", "codex-trust-legacy.txt"} {
		t.Run(name, func(t *testing.T) {
			screen := readFixture(t, name)
			a, s, f, reads := newCodexHooksFixture(t, codexScreenEmpty()+"  GPT-6.1 Example high · ~/tree\n")
			original := f.Do
			f.Do = func(c Command) Result {
				r := original(c)
				if strings.HasPrefix(strings.Join(c.Args, " "), "pane read") && *reads >= 3 {
					return Result{Out: screen}
				}
				return r
			}
			if err := a.Spawn(t.Context(), s); code(err) != exitTrustPrompt {
				t.Fatalf("spawn: %v", err)
			}
			if kinds := eventKindsOf(t, a, s.Job); slices.Contains(kinds, "job.brief_sent") || !slices.Contains(kinds, "job.spawn_retryable") {
				t.Fatalf("events %v", kinds)
			}
			sent := false
			if _, err := a.sendBriefTracking(t.Context(), "codex", "w:p1", "brief", func() { sent = true }); code(err) != exitTrustPrompt || sent {
				t.Fatalf("send: %v, marked sent=%t", err, sent)
			}
			if input := jobInput(t, f); len(input) != 0 {
				t.Fatalf("input %v", input)
			}
		})
	}
}

func TestCodexLateHooksAndTrust(t *testing.T) {
	hooks := readFixture(t, "codex-hooks-review-40col.txt")
	trust := readFixture(t, "codex-trust-current.txt")
	for _, tc := range []struct {
		name, screen, note string
		change             func(*Agent)
		gone, closeFails   bool
	}{
		{name: "hooks", screen: hooks, note: "hooks_review"},
		{name: "trust", screen: trust, note: "trust_prompt"},
		{name: "legacy", screen: readFixture(t, "codex-trust-legacy.txt"), note: "trust_prompt"},
		{name: "label", change: func(row *Agent) { row.Name = "other" }},
		{name: "kind", change: func(row *Agent) { row.Kind = "cmd" }},
		{name: "cwd", change: func(row *Agent) { row.CWD = "/other" }},
		{name: "working first poll"},
		{name: "working at settle"},
		{name: "session first poll"},
		{name: "working", change: func(row *Agent) { row.Status = "working" }},
		{name: "session", change: func(row *Agent) { row.Session = json.RawMessage(`"live"`) }},
		{name: "duplicate"},
		{name: "trust session", screen: trust, change: func(row *Agent) { row.Session = json.RawMessage(`{"value":"new"}`) }},
		{name: "gone", gone: true},
		{name: "close failed", closeFails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, f, _ := newCodexHooksFixture(t, codexScreenEmpty()+"  GPT-6.1 Example high · ~/tree\n")
			original := f.Do
			started, sent, closed := false, false, false
			reads := 0
			f.Do = func(c Command) Result {
				args := strings.Join(c.Args, " ")
				switch {
				case strings.HasPrefix(args, "agent start"):
					started = true
				case strings.HasPrefix(args, "agent prompt"):
					sent = true
					return Result{}
				case started && strings.HasPrefix(args, "agent list"):
					row := Agent{Pane: "w:p1", Name: s.Label, CWD: s.CWD, Kind: "codex", Status: "idle"}
					if sent && reads == 0 {
						switch tc.name {
						case "working first poll", "working at settle":
							row.Status = "working"
						case "session first poll":
							row.Session = json.RawMessage(`{"value":"live"}`)
						}
					}
					if reads > 0 && tc.change != nil {
						tc.change(&row)
					}
					rows := []Agent{row}
					if sent && tc.name == "duplicate" {
						rows = append(rows, row)
					}
					raw, _ := json.Marshal(map[string]any{"agents": rows})
					return Result{Out: string(raw)}
				case sent && strings.HasPrefix(args, "pane read"):
					reads++
					if tc.name == "working at settle" && reads == 1 {
						return Result{Out: codexScreenEmpty()}
					}
					if tc.gone && reads >= 3 {
						return Result{Out: codexScreenEmpty()}
					}
					if tc.screen != "" {
						return Result{Out: tc.screen}
					}
					return Result{Out: hooks}
				case args == "pane close w:p1":
					if tc.closeFails {
						return Result{Code: 1, Err: "close failed"}
					}
					closed = true
					return Result{}
				}
				return original(c)
			}
			err := a.Spawn(t.Context(), s)
			kinds := eventKindsOf(t, a, s.Job)
			if !sent || len(jobInput(t, f)) != 1 || !slices.Contains(kinds, "job.brief_sent") || slices.Contains(kinds, "job.spawned") {
				t.Fatalf("sent=%v inputs=%d events=%v err=%v", sent, len(jobInput(t, f)), kinds, err)
			}
			if tc.note != "" {
				if !strings.Contains(err.Error(), "brief typed and not taken") || strings.Contains(SpawnRefusalFix(err), "withheld") {
					t.Fatalf("late refusal described a withheld brief: %v, %v", err, SpawnRefusalFix(err))
				}
				if code(err) != exitTrustPrompt || SpawnRefusalCode(err.Error(), code(err)) != tc.note || !closed || !slices.Contains(kinds, "job.spawn_retryable") || slices.Contains(kinds, "job.cleanup_pending") {
					t.Fatalf("refusal=%v closed=%v events=%v", err, closed, kinds)
				}
				return
			}
			note := "hooks_review"
			if tc.screen == trust {
				note = "trust_prompt"
				if code(err) != exitSubmitUnconfirmed || SpawnRefusalCode(err.Error(), code(err)) != "submit_unconfirmed" || !strings.Contains(SpawnRefusalFix(err), "capture") {
					t.Fatalf("retained trust pane classified as %s, hint %s", SpawnRefusalCode(err.Error(), code(err)), SpawnRefusalFix(err))
				}
			}
			if code(err) != exitSubmitUnconfirmed || !strings.Contains(err.Error(), note) || closed || !slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.spawn_retryable") {
				t.Fatalf("ambiguous spawn=%v closed=%v events=%v", err, closed, kinds)
			}
		})
	}
}

// The first poll finds the brief still in the composer and the second finds a
// chooser on an idle, sessionless row. Work or a session id that only the first
// poll saw must still keep the pane.
func TestCodexLateChooserRemembersEarlierPolls(t *testing.T) {
	hooks := readFixture(t, "codex-hooks-review-40col.txt")
	trust := readFixture(t, "codex-trust-current.txt")
	for _, tc := range []struct {
		name, screen                                   string
		listStatus, listSession, waitStatus, waitReply string
		closed                                         bool
	}{
		{name: "working from agent list", screen: hooks, listStatus: "working"},
		{name: "working from agent wait", screen: hooks, waitStatus: "working"},
		{name: "session from agent list", screen: trust, listSession: "live"},
		{name: "session from agent wait", screen: hooks, waitStatus: "blocked", waitReply: "live"},
		{name: "session from an idle agent wait reply", screen: trust, waitStatus: "idle", waitReply: "live"},
		{name: "no evidence", screen: hooks, waitStatus: "blocked", closed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, f, _ := newCodexHooksFixture(t, codexScreenEmpty()+"  GPT-6.1 Example high · ~/tree\n")
			original := f.Do
			brief, closed := "", false
			reads, waits := 0, 0
			f.Do = func(c Command) Result {
				args := strings.Join(c.Args, " ")
				switch {
				case strings.HasPrefix(args, "agent prompt"):
					brief = c.Args[len(c.Args)-1]
					return Result{}
				case brief != "" && strings.HasPrefix(args, "agent wait") && strings.Contains(args, "--until working"):
					waits++
					if waits > 1 || tc.waitStatus == "" {
						return Result{Code: 1, Err: `{"error":{"code":"timeout"}}`}
					}
					row := Agent{Pane: "w:p1", Status: tc.waitStatus}
					if tc.waitReply != "" {
						row.Session = json.RawMessage(`{"value":"` + tc.waitReply + `"}`)
					}
					raw, _ := json.Marshal(map[string]any{"result": map[string]any{"type": "agent_info", "agent": row}})
					return Result{Out: string(raw)}
				// Sessionless before the brief too, or no case could close.
				case strings.HasPrefix(args, "agent list"):
					row := Agent{Pane: "w:p1", Name: s.Label, CWD: s.CWD, Kind: "codex", Status: "idle"}
					// Only the confirmation's first poll, which follows its
					// first agent wait, reports the evidence.
					if waits == 1 {
						row.Status = firstNonempty(tc.listStatus, row.Status)
						if tc.listSession != "" {
							row.Session = json.RawMessage(`{"value":"` + tc.listSession + `"}`)
						}
					}
					raw, _ := json.Marshal(map[string]any{"agents": []Agent{row}})
					return Result{Out: string(raw)}
				case brief != "" && strings.HasPrefix(args, "pane read"):
					if reads++; reads == 1 {
						return Result{Out: "› " + brief + "\nContext 0%\n"}
					}
					return Result{Out: tc.screen}
				case args == "pane close w:p1":
					closed = true
					return Result{}
				}
				return original(c)
			}
			err := a.Spawn(t.Context(), s)
			kinds := eventKindsOf(t, a, s.Job)
			if tc.closed {
				if code(err) != exitTrustPrompt || !closed || !slices.Contains(kinds, "job.spawn_retryable") || slices.Contains(kinds, "job.cleanup_pending") {
					t.Fatalf("spawn=%v closed=%v events=%v", err, closed, kinds)
				}
				return
			}
			if code(err) != exitSubmitUnconfirmed || closed || !slices.Contains(kinds, "job.cleanup_pending") || slices.Contains(kinds, "job.spawn_retryable") {
				t.Fatalf("spawn=%v closed=%v events=%v", err, closed, kinds)
			}
			// The refusal is the evidence one: the guarded close was not tried.
			events, err := a.events(s.Job)
			if err != nil {
				t.Fatal(err)
			}
			var refused []string
			for _, ev := range events {
				if ev.Kind == "job.cleanup_refused" {
					reason, _ := ev.Payload["reason"].(string)
					refused = append(refused, reason)
				}
			}
			if len(refused) != 1 || !strings.Contains(refused[0], "Codex reported work or a session during submission") {
				t.Fatalf("cleanup refusals %q", refused)
			}
		})
	}
}

func TestCodexHooksQuotedInBrief(t *testing.T) {
	menu := readFixture(t, "codex-hooks-review-40col.txt")
	if lateCodexPrompt(menu+codexScreenEmpty()) != "" {
		t.Fatal("live composer mistaken for dialog")
	}
	brief := "Explain this screen:\n" + menu
	if !briefInComposer("codex", "› "+brief, brief) || !briefReadyToReturn("codex", "› "+brief, brief) {
		t.Fatal("the menu selection marker split the composed brief")
	}
	if !submittedBrief("codex", "› "+brief+"\n• Reading\n"+codexScreenEmpty(), brief) {
		t.Fatal("the menu selection marker split the submitted brief")
	}
	for _, composer := range []bool{true, false} {
		a, f := lateComposerApp(t, "codex", func(f *lateComposerFixture) string {
			if composer && f.returns == 0 {
				return "› " + brief
			}
			return "› " + brief + "\n• Reading\n" + codexScreenEmpty()
		}, func(f *lateComposerFixture) string {
			if composer && f.returns == 0 {
				return "working"
			}
			return "idle"
		})
		wantReturns := 0
		if composer {
			wantReturns = 1
		}
		if _, err := a.confirmBrief(t.Context(), "codex", "w:p1", brief, ""); err != nil || f.returns != wantReturns {
			t.Fatalf("composer=%t returns=%d err=%v", composer, f.returns, err)
		}
	}
}

// The idle retry sleeps after reading the composer. A chooser drawn during
// that sleep must never receive the retry key.
func TestBriefHooksReplaceComposerBeforeReturn(t *testing.T) {
	menu := readFixture(t, "codex-hooks-review-40col.txt")
	a, f := lateComposerApp(t, "codex", func(f *lateComposerFixture) string {
		if f.reads == 1 {
			return codexScreenBriefInComposer()
		}
		return menu
	}, func(*lateComposerFixture) string { return "idle" })
	a.Config.Local["brief_submit_retry_ms"] = int64(1000)
	confirm, err := a.confirmBrief(t.Context(), "codex", "w:p1", claudeTestBrief, "")
	if code(err) != exitSubmitUnconfirmed || confirm.StartupScreen != menu || f.returns != 0 {
		t.Fatalf("returns=%d err=%v", f.returns, err)
	}
}
