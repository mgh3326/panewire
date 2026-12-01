package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	releasePreflightTimeout   = 30 * time.Second
	releasePreflightOutputMax = 32 << 20

	releaseSnapshotAgeMin = 660 * time.Second
	releaseSnapshotAgeMax = 4 * time.Hour
	releaseSpawnWaitMax   = 11 * time.Minute
	releaseReviewWaitMax  = 15 * time.Minute
)

// preflightReleaseCandidate takes a staging request, not an executable path.
// Only the exact candidate published by slice 1 can run the hk checks.
func (s *releaseArtifactStore) preflightReleaseCandidate(ctx context.Context, req releaseStageRequest) error {
	if err := validateReleaseStageRequest(req); err != nil {
		return err
	}
	asset, err := ReleaseAssetName(req.Tag, req.Platform)
	if err != nil {
		return refuseReleaseArtifact("candidate preflight has an invalid asset")
	}
	if _, ok := s.verifiedCandidate(req, asset); !ok {
		return refuseReleaseArtifact("candidate preflight requires a verified staged executable")
	}
	candidate := filepath.Join(s.candidateDir(req.Digest), asset)
	// The candidate's catalog CLI normally prefers the host's one-hour
	// cache. A private empty cache forces the server read while preserving
	// the daemon's existing hk identity, home and configuration.
	cache, err := os.MkdirTemp(s.tmpDir(), "preflight-")
	if err != nil {
		return deferReleaseArtifact("candidate preflight cache unavailable", err)
	}
	defer os.RemoveAll(cache)
	catalogJSON, err := runReleasePreflight(ctx, candidate, cache, "catalog", "list", "--json")
	if err != nil {
		return deferReleaseArtifact("candidate catalog unavailable", err)
	}
	var catalog struct {
		Source *struct {
			Name  string `json:"source"`
			Stale *bool  `json:"stale"`
		} `json:"source"`
	}
	if json.Unmarshal(catalogJSON, &catalog) != nil || catalog.Source == nil || catalog.Source.Stale == nil {
		return refuseReleaseArtifact("candidate catalog provenance is malformed")
	}
	source := fleet.CatalogInfo{Source: catalog.Source.Name, Stale: *catalog.Source.Stale}
	if !source.FreshServer() {
		return deferReleaseArtifact("candidate catalog lacks fresh server provenance", nil)
	}

	planJSON, err := runReleasePreflight(ctx, candidate, cache, "plan", "--grade", "B", "--t", "T2", "--role", "implementer", "--json")
	var plan struct {
		OutcomeCode string `json:"outcome_code"`
	}
	if json.Unmarshal(planJSON, &plan) != nil || plan.OutcomeCode == "" {
		if err != nil {
			return deferReleaseArtifact("candidate plan outcome unavailable", err)
		}
		return refuseReleaseArtifact("candidate plan lacks an explicit outcome")
	}
	switch plan.OutcomeCode {
	case "QUOTA_EXHAUSTED", "QUOTA_UNKNOWN", "AUTH_UNAVAILABLE", "NO_ELIGIBLE_HOST", "POLICY_UNAVAILABLE", "NO_ROLE_CANDIDATE":
		return deferReleaseArtifact("candidate plan cannot admit under current fleet conditions", err)
	}
	if err != nil || plan.OutcomeCode != "ADMITTED" {
		return refuseReleaseArtifact("candidate plan did not admit")
	}
	return nil
}

func runReleasePreflight(ctx context.Context, candidate, cache string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, releasePreflightTimeout)
	defer cancel()
	out := &releaseLimitedBuffer{limit: releasePreflightOutputMax}
	cmd := exec.CommandContext(ctx, candidate, args...)
	cmd.Dir = filepath.Dir(candidate)
	cmd.Env = append(cmd.Environ(), "XDG_CACHE_HOME="+cache)
	cmd.Stdout = out
	cmd.Stderr = io.Discard
	cmd.WaitDelay = time.Second
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if errors.Is(err, errReleaseArtifactStampOutput) {
		return nil, errors.New("release preflight output exceeds bound")
	}
	return out.buf, err
}

// releaseQuietEvidence is one census under a caller-owned admission hold.
// Every boolean records affirmative evidence rather than a read default.
type releaseQuietEvidence struct {
	SnapshotAt       time.Time
	JournalReadable  bool
	SpawnsExecuting  bool
	ReviewReadable   bool
	ReviewersLive    bool
	CloseOpsSettled  bool
	ReviewerWaitFrom time.Time
}

func (e releaseQuietEvidence) gate(now time.Time) (deferReason, event string) {
	age := now.Sub(e.SnapshotAt)
	switch {
	case e.SnapshotAt.IsZero() || age < releaseSnapshotAgeMin || age > releaseSnapshotAgeMax:
		return "snapshot age outside activation bounds", "node.release.deferred"
	case !e.JournalReadable:
		return "spawn journal unavailable", "node.release.deferred"
	case e.SpawnsExecuting:
		return "spawns still executing", "node.release.deferred"
	case !e.ReviewReadable:
		return "reviewer census unavailable", "node.release.deferred"
	case !e.CloseOpsSettled:
		return "close-ops settlement unproved", "node.release.deferred"
	case !e.ReviewersLive:
		return "", ""
	case e.ReviewerWaitFrom.IsZero() || now.Sub(e.ReviewerWaitFrom) < releaseReviewWaitMax:
		return "reviewers still active", "node.release.deferred"
	default:
		return "", "node.release.reviewer_wait_elapsed"
	}
}
