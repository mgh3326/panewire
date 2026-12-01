package panewire

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReleasePreflightRunsOnlyVerifiedCandidate(t *testing.T) {
	const fresh = `{"source":{"source":"server","stale":false}}`
	const admitted = `{"outcome_code":"ADMITTED"}`
	for _, tc := range []struct {
		name, catalog, plan string
		exitCode            int
		want                string
	}{
		{"admitted", fresh, admitted, 0, ""},
		{"cached", `{"source":{"source":"cache","stale":false}}`, admitted, 0, "deferred"},
		{"stale", `{"source":{"source":"server","stale":true}}`, admitted, 0, "deferred"},
		{"quota exhausted", fresh, `{"outcome_code":"QUOTA_EXHAUSTED"}`, 3, "deferred"},
		{"no eligible host", fresh, `{"outcome_code":"NO_ELIGIBLE_HOST"}`, 3, "deferred"},
		{"missing explicit admission", fresh, `{"mode":"plan"}`, 0, "refused"},
		{"failed exit", fresh, admitted, 1, "refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, root := releaseArtifactTestStore(t)
			incumbent := filepath.Join(root, "incumbent")
			old := releaseArtifactTestScript("v1.2.2")
			if err := os.WriteFile(incumbent, old, 0700); err != nil {
				t.Fatal(err)
			}
			body := []byte(fmt.Sprintf(`#!/bin/sh
case "$*" in
  version) printf '%%s\n' '%s';;
  "catalog list --json") case "$XDG_CACHE_HOME" in */release/tmp/preflight-*) ;; *) exit 11;; esac; printf '%%s\n' '%s';;
  "plan --grade B --t T2 --role implementer --json") printf '%%s\n' '%s'; exit %d;;
  *) exit 2;;
esac
`, releaseArtifactTestTag, tc.catalog, tc.plan, tc.exitCode))
			fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, body)
			req := fixture.request()
			if _, err := store.stageReleaseCandidate(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			var got string
			switch err := store.preflightReleaseCandidate(t.Context(), req); {
			case err == nil:
			case errors.As(err, new(*releaseArtifactRefusal)):
				got = "refused"
			case errors.As(err, new(*releaseArtifactDeferral)):
				got = "deferred"
			default:
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("preflight = %q, want %q", got, tc.want)
			}
			current, err := os.ReadFile(incumbent)
			if err != nil || string(current) != string(old) {
				t.Fatalf("incumbent changed during preflight: %v", err)
			}
		})
	}
}

func TestReleaseQuietGateBounds(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clear := releaseQuietEvidence{
		SnapshotAt: now.Add(-releaseSnapshotAgeMin), JournalReadable: true,
		ReviewReadable: true, CloseOpsSettled: true,
	}
	for _, tc := range []struct {
		name string
		edit func(*releaseQuietEvidence)
		want string
		cap  bool
	}{
		{"minimum inclusive", func(*releaseQuietEvidence) {}, "", false},
		{"below minimum", func(e *releaseQuietEvidence) { e.SnapshotAt = now.Add(-660*time.Second + time.Second) }, "snapshot age outside activation bounds", false},
		{"maximum inclusive", func(e *releaseQuietEvidence) { e.SnapshotAt = now.Add(-4 * time.Hour) }, "", false},
		{"above maximum", func(e *releaseQuietEvidence) { e.SnapshotAt = now.Add(-4*time.Hour - time.Second) }, "snapshot age outside activation bounds", false},
		{"missing journal", func(e *releaseQuietEvidence) { e.JournalReadable = false }, "spawn journal unavailable", false},
		{"spawns executing", func(e *releaseQuietEvidence) { e.SpawnsExecuting = true }, "spawns still executing", false},
		{"unreadable census", func(e *releaseQuietEvidence) { e.ReviewReadable = false }, "reviewer census unavailable", false},
		{"close proof unresolved", func(e *releaseQuietEvidence) { e.CloseOpsSettled = false }, "close-ops settlement unproved", false},
		{"review wait not elapsed", func(e *releaseQuietEvidence) {
			e.ReviewersLive, e.ReviewerWaitFrom = true, now.Add(-15*time.Minute+time.Second)
		}, "reviewers still active", false},
		{"review wait elapsed", func(e *releaseQuietEvidence) {
			e.ReviewersLive, e.ReviewerWaitFrom = true, now.Add(-15*time.Minute)
		}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evidence := clear
			tc.edit(&evidence)
			reason, kind := evidence.gate(now)
			wantKind := ""
			if tc.want != "" {
				wantKind = "node.release.deferred"
			} else if tc.cap {
				wantKind = "node.release.reviewer_wait_elapsed"
			}
			if reason != tc.want || kind != wantKind {
				t.Fatalf("quiet gate = %q, %q, want %q, %q", reason, kind, tc.want, wantKind)
			}
		})
	}
}

func TestReleaseSpawnWaitEndsAtElevenMinutes(t *testing.T) {
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	if !releaseSpawnWaitRemaining(start, start.Add(11*time.Minute-time.Second)) ||
		releaseSpawnWaitRemaining(start, start.Add(11*time.Minute)) {
		t.Fatal("executing spawn wait must stop at exactly 11 minutes")
	}
}
