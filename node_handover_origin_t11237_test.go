package panewire

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
)

// hk 11237: the hand-over checks accept the same repository written with and
// without .git — the rule worktree.prepare's clone-identity check uses —
// where they once compared the two origin strings exactly.

// handoverSameRepo answers what prepare's clone-identity check answers for
// the same pair, except an exactly equal pair that does not parse, which the
// checks keep accepting as they always did.
func TestHandoverSameRepoAgreesWithPrepare(t *testing.T) {
	for _, tc := range []struct {
		name     string
		remote   string
		origin   string
		want     bool
		unparsed bool // exactly equal but unparsable: accepted here, refused by prepare
	}{
		{"request adds .git", "https://example.invalid/o/r", "https://example.invalid/o/r.git", true, false},
		{"remote adds .git", "https://example.invalid/o/r.git", "https://example.invalid/o/r", true, false},
		{"owner case differs", "https://example.invalid/Owner/r", "https://example.invalid/owner/r", true, false},
		{"repo case differs", "https://example.invalid/o/Repo", "https://example.invalid/o/repo", true, false},
		{"scp remote, https request", "git@example.invalid:o/r.git", "https://example.invalid/o/r", true, false},
		{"remote carries a user part", "ssh://git@example.invalid/o/r.git", "https://example.invalid/o/r", true, false},
		{"remote keeps git's newline", "https://example.invalid/o/r\n", "https://example.invalid/o/r", true, false},
		{"another owner", "https://example.invalid/o2/r", "https://example.invalid/o/r", false, false},
		{"another repo", "https://example.invalid/o/r2", "https://example.invalid/o/r", false, false},
		// The identity is owner/repo: the host is not part of it, so prepare
		// accepts this pair and the check must agree.
		{"another host", "https://other.invalid/o/r", "https://example.invalid/o/r", true, false},
		{"unparsable equal pair", "fleet/repo", "fleet/repo", true, true},
		{"unparsable differing pair", "fleet/repo", "fleet/other", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := handoverSameRepo(tc.remote, tc.origin)
			prepare := nodeCloneRepoMatch(tc.remote, tc.origin)
			if got != tc.want {
				t.Fatalf("handoverSameRepo(%q, %q) = %v, want %v", tc.remote, tc.origin, got, tc.want)
			}
			if tc.unparsed {
				if prepare {
					t.Fatalf("prepare accepts the unparsable pair")
				}
				return
			}
			if got != prepare {
				t.Fatalf("handoverSameRepo = %v but prepare's rule answers %v", got, prepare)
			}
		})
	}
}

// A worktree whose origin remote has no .git suffix serves a request that
// carries it: prepare accepted the pair, so the hand-over check answers ok on
// the clean pushed branch and the snapshot path works on a dirty one.
func TestHandoverOriginGitSuffix(t *testing.T) {
	work, origin, commit := handoverRepoNamed(t, "origin")
	requested := origin + ".git"
	client := snapshotClient(t, work)

	t.Run("check", func(t *testing.T) {
		result, code := nodeRun(t, client, nodeCommandHandoverCheck, map[string]any{"job": "job-a", "cwd": work, "origin": requested, "branch": "wk/task"})
		if code != "" || result["outcome"] != handoverCheckOK || result["pushed"] != commit {
			t.Fatalf("check=%v code=%q", result, code)
		}
	})
	t.Run("snapshot", func(t *testing.T) {
		dirtySnapshotWorktree(t, work)
		args := snapshotArgs(t, work)
		args["origin"] = requested
		result, code := nodeRun(t, client, nodeCommandHandoverSnapshot, args)
		if code != "" || result["outcome"] != handoverSnapshotOK {
			t.Fatalf("snapshot=%v code=%q", result, code)
		}
	})
}

// handoverMismatchLog captures the node's log for one refusal and requires
// exactly one "hand-over origin mismatch" WARN holding the job and the half,
// and no URL.
func handoverMismatchLog(t *testing.T, buf *bytes.Buffer, half string, urls ...string) {
	t.Helper()
	var warns []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if raw == "" {
			continue
		}
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatal(err)
		}
		if line["level"] == "WARN" && line["msg"] == "hand-over origin mismatch" {
			warns = append(warns, line)
		}
	}
	if len(warns) != 1 {
		t.Fatalf("origin mismatch warnings=%d, want 1: %s", len(warns), buf)
	}
	var keys []string
	for key := range warns[0] {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if want := []string{"half", "job", "level", "msg", "time"}; !slices.Equal(keys, want) {
		t.Fatalf("warn fields=%v want %v", keys, want)
	}
	if warns[0]["job"] != "job-a" || warns[0]["half"] != half {
		t.Fatalf("warn=%v want job=job-a half=%s", warns[0], half)
	}
	for _, url := range urls {
		if strings.Contains(buf.String(), url) {
			t.Fatalf("log holds %q: %s", url, buf)
		}
	}
}

func captureHandoverLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return buf
}

// A worktree of another repository is refused git_failed at each of the
// three origin comparisons, and each refusal logs one WARN that holds no URL.
func TestHandoverOriginMismatchRefusesAndWarns(t *testing.T) {
	work, origin, _ := handoverRepo(t)
	_, other, _ := handoverRepo(t)
	client := snapshotClient(t, work)
	check := nodeHandoverCheckArgs{Job: "job-a", Cwd: work, Origin: origin, Branch: "wk/task"}

	prepared, reason, failed := client.handoverPrepare(t.Context(), check, nil)
	if reason != "" || failed != nil {
		t.Fatalf("prepare: reason=%q failed=%v", reason, failed)
	}
	local := prepared
	local.args.Origin = other
	head := handoverGit(t, work, "rev-parse", "HEAD")
	guard := &nodeHandoverCloseGuard{Origin: origin, Branch: "wk/task", Commit: head,
		Snapshot: &nodeHandoverSnapshotBound{Tree: strings.Repeat("d", 40), Parent: head}}

	t.Run("prepare half", func(t *testing.T) {
		buf := captureHandoverLog(t)
		result, code := nodeRun(t, client, nodeCommandHandoverCheck, map[string]any{"job": "job-a", "cwd": work, "origin": other, "branch": "wk/task"})
		if code != "" || result["outcome"] != handoverGitFailed {
			t.Fatalf("check=%v code=%q", result, code)
		}
		handoverMismatchLog(t, buf, handoverHalfPrepare, origin, other)
	})
	t.Run("local half", func(t *testing.T) {
		buf := captureHandoverLog(t)
		check, failed := client.handoverCheckLocal(t.Context(), local)
		if failed != nil || check.Outcome != handoverGitFailed {
			t.Fatalf("local=%+v failed=%v", check, failed)
		}
		handoverMismatchLog(t, buf, handoverHalfLocal, origin, other)
	})
	t.Run("snapshot bound local", func(t *testing.T) {
		buf := captureHandoverLog(t)
		check, failed := client.handoverSnapshotBoundLocal(t.Context(), local, guard)
		if failed != nil || check.Outcome != handoverGitFailed {
			t.Fatalf("bound=%+v failed=%v", check, failed)
		}
		handoverMismatchLog(t, buf, handoverHalfLocal, origin, other)
	})
	// A requested origin that does not parse — here one whose userinfo could
	// hold a credential — is refused the same way, and the WARN still names
	// no URL.
	t.Run("unparsable credentialed origin", func(t *testing.T) {
		buf := captureHandoverLog(t)
		credentialed := "https://user:secret-token@example.invalid/o/r.git"
		result, code := nodeRun(t, client, nodeCommandHandoverCheck, map[string]any{"job": "job-a", "cwd": work, "origin": credentialed, "branch": "wk/task"})
		if code != "" || result["outcome"] != handoverGitFailed {
			t.Fatalf("check=%v code=%q", result, code)
		}
		handoverMismatchLog(t, buf, handoverHalfPrepare, credentialed, "secret-token", "example.invalid")
	})
}
