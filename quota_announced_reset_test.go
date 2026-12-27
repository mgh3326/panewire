package panewire

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quota/shared"
)

// announcedStatusRun is `quota status` on a claude reading with a 5h and a 7d
// window, where the announced-reset document is body ("" is hk's not_found)
// and endpoint false leaves this host with no handoffkeep endpoint.
func announcedStatusRun(t *testing.T, endpoint bool, body string, args ...string) (string, string) {
	t.Helper()
	t.Setenv("PATH", t.TempDir())
	hosts := filepath.Join(t.TempDir(), "hosts.toml")
	if err := os.WriteFile(hosts, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FLEET_HOSTS_CONFIG", hosts)
	doc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if body == "" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"not_found"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"key": "ops/quota-announced-resets", "kind": "note", "body": body})
	}))
	t.Cleanup(doc.Close)
	url := ""
	if endpoint {
		url = doc.URL
	}
	t.Setenv("HANDOFFKEEP_URL", url)
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	hk := newClaudeHK(t)
	short, long := claudeTestNow.Add(3*time.Hour), claudeTestNow.Add(156*time.Hour)
	stored, _ := json.Marshal(shared.Observation{Kind: shared.KindAuto, MeasuredAt: claudeTestNow.Add(-time.Minute), Buckets: []shared.Bucket{
		{Window: "5h", UsedPct: 42, ResetsAt: &short, Scope: "account"},
		{Window: "7d", UsedPct: 60, ResetsAt: &long, Scope: "account"},
	}})
	hk.latest = stored
	spawn := claudeStore(t, hk.server.URL)
	previous := quotaCLISource
	t.Cleanup(func() { quotaCLISource = previous })
	quotaCLISource = func(pool string) *nativeQuotaSource {
		if pool == "claude" {
			return claudeTestSource(spawn, claudeLoginFiles(claudeSecret, claudeTestNow.Add(time.Hour)), claudeAPIReply(500, ""))
		}
		return &nativeQuotaSource{Pool: pool, Now: func() time.Time { return claudeTestNow }}
	}
	var out, errOut bytes.Buffer
	if code := runQuotaCLI(append([]string{"status"}, args...), &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	return out.String(), errOut.String()
}

func TestQuotaStatusAnnouncedReset(t *testing.T) {
	entry := func(pool string, at time.Time) string {
		b, _ := json.Marshal(map[string]any{"schema": "panewire.quota-announced-resets.v1", "entries": []any{map[string]any{
			"id": "ar-1", "pool": pool, "at": at, "source": "provider post", "operator_message": "A589", "set_by": "operator-desk", "set_at": claudeTestNow.Add(-time.Hour),
			"baselines": map[string]any{pool + ":" + claudeFPForTest: map[string]any{"window": "7d", "resets_at": claudeTestNow.Add(156 * time.Hour), "used_pct": 60}},
		}}})
		return string(b)
	}
	at := claudeTestNow.Add(12 * time.Hour)
	for _, args := range [][]string{nil, {"--json"}} {
		base, baseErr := announcedStatusRun(t, false, "", args...)
		for name, body := range map[string]string{"no document": "", "another pool's entry": entry("codex", at)} {
			got, errText := announcedStatusRun(t, true, body, args...)
			if got != base || errText != baseErr {
				t.Fatalf("%s %v changed the output:\n%s\n%s\n%s", name, args, base, got, errText)
			}
		}
		got, errText := announcedStatusRun(t, true, "{not json", args...)
		if got != base || !strings.Contains(errText, "announced_reset_unread") {
			t.Fatalf("malformed %v: %q\n%s", args, errText, got)
		}
	}

	text, _ := announcedStatusRun(t, true, entry("claude", at))
	var week string
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, " 7d ") {
			week = strings.Join(strings.Fields(line), " ")
		}
	}
	// The measured reset stays; the announced time is named beside it, and the
	// band ranks by it (60% used with 12h left is waste).
	want := "7d 60.0% 6d 12h (announced reset " + at.UTC().Format("2006-01-02T15:04Z") + ", in 12h 0m, line 63.0% pace under) fresh waste"
	if !strings.HasSuffix(week, want) {
		t.Fatalf("7d row = %q, want suffix %q", week, want)
	}

	out, _ := announcedStatusRun(t, true, entry("claude", at), "--json")
	var doc struct {
		Hosts []struct {
			Readings []struct {
				Pool           string         `json:"pool"`
				AnnouncedReset map[string]any `json:"announced_reset"`
			} `json:"readings"`
		} `json:"hosts"`
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatal(err)
	}
	for _, r := range doc.Hosts[0].Readings {
		if r.Pool != "claude" {
			if r.AnnouncedReset != nil {
				t.Fatalf("%s: %v", r.Pool, r.AnnouncedReset)
			}
			continue
		}
		a := r.AnnouncedReset
		if a["line_pct"] != 63.0 || a["pace"] != "under" || a["state"] != "stands" || a["at"] != at.UTC().Format(time.RFC3339) || a["source"] != "provider post" || a["operator_message"] != "A589" || a["set_by"] != "operator-desk" || a["set_at"] == nil || a["why"] == "" {
			t.Fatalf("announced_reset = %v", a)
		}
	}

	over := strings.Replace(entry("claude", at), `"used_pct":60`, `"used_pct":0`, 1)
	table, _ := announcedStatusRun(t, true, over)
	data, _ := announcedStatusRun(t, true, over, "--json")
	if !strings.Contains(strings.Join(strings.Fields(table), " "), "line 7.6% pace over) fresh ranked") || !strings.Contains(data, `"pace":"over"`) || !strings.Contains(data, `"line_pct":7.6`) {
		t.Fatalf("over line: %s\n%s", table, data)
	}

	past := claudeTestNow.Add(-3 * time.Hour)
	passed, _ := announcedStatusRun(t, true, entry("claude", past))
	if !strings.Contains(passed, "(announced reset "+past.UTC().Format("2006-01-02T15:04Z")+" passed 3h 0m ago, not seen yet, line 99.0% pace under)") {
		t.Fatalf("passed entry:\n%s", passed)
	}
	if out, _ := announcedStatusRun(t, true, entry("claude", past), "--json"); !strings.Contains(out, "the announced time has passed") {
		t.Fatalf("passed entry JSON:\n%s", out)
	}
	ended, _ := announcedStatusRun(t, true, entry("claude", claudeTestNow.Add(-4*time.Hour)))
	if !strings.Contains(ended, "ended: the announced time passed 4h ago or more)") {
		t.Fatalf("ended entry:\n%s", ended)
	}
}

func TestQuotaAnnouncedResetCommandDispatch(t *testing.T) {
	hosts := filepath.Join(t.TempDir(), "hosts.toml")
	if err := os.WriteFile(hosts, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FLEET_HOSTS_CONFIG", hosts)
	var out, errOut bytes.Buffer
	if code := runQuotaCLI([]string{"announced-reset"}, &out, &errOut); code != ExitUsage || !strings.Contains(errOut.String(), "announced-reset set|list|clear") {
		t.Fatalf("usage: %d %s", code, errOut.String())
	}
	errOut.Reset()
	// With no handoffkeep endpoint the command refuses rather than reading an
	// empty list.
	if code := runQuotaCLI([]string{"announced-reset", "list"}, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), "no handoffkeep endpoint") {
		t.Fatalf("list: %d %s", code, errOut.String())
	}
}
