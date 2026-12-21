package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	releasePrepareLock       = "prepare.lock"
	releasePreparationBudget = releaseSpawnWaitMax + releaseReviewWaitMax + 2*time.Minute
)

// releaseHostPlatform is the only platform pair this host can stage and
// activate.
func releaseHostPlatform() string {
	return runtime.GOOS + "/" + runtime.GOARCH
}

func releasePlatformMatchesHost(platform string) bool {
	return platform == releaseHostPlatform()
}

func releaseEventID(attempt string, sequence int) string {
	return fmt.Sprintf("%x-%d", sha256.Sum256([]byte(attempt)), sequence)
}

func (client *HubClient) handleNewRelease(ctx context.Context, config nodeReleaseEnrollment, args releaseCommandArgs) releaseCommandResult {
	p := args.Permit
	store := &releaseArtifactStore{root: config.Store, now: client.nowUTC}
	if args.Action != releaseCommandPrepare {
		return releaseWireResult(p, "preparing", "", "", 0, false)
	}
	if current, err := store.hostIntent(); err != nil {
		return releaseWireResult(p, "recovery_blocked", "node.release.recovery_blocked", "", 0, false)
	} else if current != nil && current.Phase != releaseTerminal {
		return releaseWireResult(p, "deferred", "node.release.deferred", "", 0, false)
	}
	roster := make([]string, 0, len(config.Services))
	for _, service := range config.Services {
		roster = append(roster, service.Machine)
	}
	slices.Sort(roster)
	_, release, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releasePrepareLock))
	if err != nil {
		return releaseWireResult(p, "preparing", "", "", 0, false)
	}
	if saved, err := replayReleaseOutcome(store, p); saved != nil || err != nil {
		release()
		if saved != nil {
			return *saved
		}
		return releaseWireResult(p, "recovery_blocked", "node.release.recovery_blocked", "", 0, false)
	}
	if ctx.Err() != nil {
		release()
		return releaseWireResult(p, "preparing", "", "", 0, false)
	}
	if !releasePlatformMatchesHost(p.Order.Platform) || client.version != p.Incumbent ||
		p.Machines != strings.Join(roster, ",") ||
		!slices.Contains(config.CompatibleTags, p.Incumbent) ||
		!slices.ContainsFunc(config.Services, func(service releaseServiceTarget) bool { return service.Machine == client.machineID }) {
		defer release()
		return client.sealReleaseOutcome(store, p, "node.release.refused", "")
	}
	// Staging is private and cannot switch the selector.
	go func() {
		defer release()
		staging, cancel := context.WithTimeout(context.Background(), releasePreparationBudget)
		defer cancel()
		client.prepareRelease(staging, config, p)
	}()
	return releaseWireResult(p, "preparing", "", "", 0, false)
}

func (client *HubClient) closeUnstartedRelease(ctx context.Context, store *releaseArtifactStore, permit ActivationPermit) releaseCommandResult {
	pending := releaseWireResult(permit, "preparing", "", "", 0, false)
	_, release, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releasePrepareLock))
	if err != nil {
		return pending
	}
	_, releaseHost, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releaseHostLockFile))
	if err != nil {
		release()
		return pending
	}
	unlock := func() {
		releaseHost()
		release()
	}
	// The staged verifier takes over both locks until publication finishes.
	verifying := false
	defer func() {
		if !verifying {
			unlock()
		}
	}()
	if saved, err := replayReleaseOutcome(store, permit); saved != nil || err != nil {
		if saved != nil {
			return *saved
		}
		return releaseWireResult(permit, "recovery_blocked", "node.release.recovery_blocked", "", 0, false)
	}
	intent, err := store.hostIntent()
	if err != nil {
		return releaseWireResult(permit, "recovery_blocked", "node.release.recovery_blocked", "", 0, false)
	}
	if intent == nil || intent.Grant != permit {
		previous, err := activeReleaseExecutable(store.root)
		if err != nil || client.version != permit.Incumbent {
			return releaseWireResult(permit, "recovery_blocked", "node.release.recovery_blocked", "", 0, false)
		}
		match, err := runningReleaseExecutable(ctx, filepath.Join(store.root, previous))
		if err != nil || !match {
			return releaseWireResult(permit, "recovery_blocked", "node.release.recovery_blocked", "", 0, false)
		}
		return client.sealReleaseOutcome(store, permit, "node.release.deferred", "")
	}
	if intent.Phase != releaseStaged {
		if intent.Phase == releaseTerminal && syncArtifactDirectory(store.releaseDir()) != nil {
			return pending
		}
		return client.releaseIntentResult(*intent)
	}
	verifying = true
	var result releaseCommandResult
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer unlock()
		verifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releasePreparationBudget)
		defer cancel()
		result = client.verifyStagedRelease(verifyCtx, store, *intent)
	}()
	select {
	case <-ctx.Done():
		return pending
	case <-done:
		return result
	}
}

func (client *HubClient) verifyStagedRelease(ctx context.Context, store *releaseArtifactStore, intent releaseHostIntent) releaseCommandResult {
	if !store.selectorMatchesIncumbent(ctx, intent) {
		// Leave the staged intent available for GRANT or STATUS to recheck.
		return releaseWireResult(intent.Grant, "recovery_blocked", "node.release.recovery_blocked", "", 0, false)
	}
	const event = "node.release.deferred"
	intent.Phase = releaseTerminal
	intent.Events = append(intent.Events, releaseActivationEvent{Kind: event, At: store.now().UTC()})
	if err := store.writeHostIntent(intent); err != nil {
		return releaseWireResult(intent.Grant, "preparing", "", "", 0, false)
	}
	slog.Info(event, "machine", intent.Grant.Order.Machine, "attempt", intent.Grant.Order.Attempt,
		"release", intent.Grant.Order.Release, "event_id", releaseEventID(intent.Grant.Order.Attempt, len(intent.Events)),
		"reason", releaseEventReason(event))
	return client.releaseIntentResult(intent)
}

func loadReleaseOutcome(store *releaseArtifactStore, permit ActivationPermit) (*releaseCommandResult, error) {
	dir, err := os.OpenRoot(store.root)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	name := filepath.Join("release", "outcomes", permit.Order.Attempt+".json")
	var result releaseCommandResult
	ok, err := readPrivateReleaseRecord(dir, name, releaseConfigLimit, &result)
	if !ok || err != nil {
		return nil, err
	}
	if result.State != "terminal" || !result.Receipt.binds(permit) {
		return nil, errors.New("invalid release outcome binding")
	}
	return &result, nil
}

// Call with the preparation lock held. A previous rename may have made the
// outcome readable without successfully syncing its directory.
func replayReleaseOutcome(store *releaseArtifactStore, permit ActivationPermit) (*releaseCommandResult, error) {
	result, err := loadReleaseOutcome(store, permit)
	if err != nil || result == nil {
		return nil, err
	}
	if err := syncArtifactDirectory(filepath.Dir(releaseAttemptRecordPath(store, permit.Order.Attempt))); err != nil {
		return nil, err
	}
	return result, nil
}

func (client *HubClient) sealReleaseOutcome(store *releaseArtifactStore, permit ActivationPermit, kind, version string) releaseCommandResult {
	result := releaseWireResult(permit, "terminal", kind, version, 0, true)
	if err := writeArtifactRecord(releaseAttemptRecordPath(store, permit.Order.Attempt), result); err != nil {
		return releaseWireResult(permit, "deferred", "node.release.deferred", "", 0, false)
	}
	slog.Info(kind, "machine", permit.Order.Machine, "attempt", permit.Order.Attempt, "release", permit.Order.Release,
		"event_id", result.Receipt.EventID, "actual_version", version)
	return result
}

func (client *HubClient) prepareRelease(ctx context.Context, config nodeReleaseEnrollment, p ActivationPermit) {
	store, err := openReleaseArtifactStore(config.Store, client.nowUTC)
	if err != nil {
		return
	}
	deferRelease := func() { client.sealReleaseOutcome(store, p, "node.release.deferred", "") }
	refuse := func() { client.sealReleaseOutcome(store, p, "node.release.refused", "") }
	if rejected, err := store.releaseDigestRejected(p.Order); err != nil {
		return
	} else if rejected {
		refuse()
		return
	}
	current, err := store.hostIntent()
	if err != nil || current != nil && current.Phase != releaseTerminal {
		return
	}
	if current != nil {
		if current.Grant.Order.Generation > p.Order.Generation {
			refuse()
			return
		}
		result := client.releaseIntentResult(*current)
		if err := writeArtifactRecord(releaseAttemptRecordPath(store, current.Grant.Order.Attempt), result); err != nil {
			return
		}
	}
	old, err := activeReleaseExecutable(store.root)
	if err != nil {
		if errors.Is(err, errReleaseUnknownSelector) {
			refuse()
		} else {
			deferRelease()
		}
		return
	}
	oldPath := filepath.Join(store.root, old)
	match, err := runningReleaseExecutable(ctx, oldPath)
	if err != nil {
		deferRelease()
		return
	}
	if !match {
		refuse()
		return
	}
	if p.Order.Release == p.Incumbent {
		digest, _, err := releaseExecutableDigest(ctx, oldPath)
		if err != nil {
			deferRelease()
		} else if digest == p.Order.Digest {
			client.sealReleaseOutcome(store, p, "node.release.current", p.Incumbent)
		} else {
			refuse()
		}
		return
	}
	req := releaseStageRequest{Tag: p.Order.Release, Platform: p.Order.Platform, Digest: p.Order.Digest, Origin: config.Origin}
	candidate, err := store.stageReleaseCandidate(ctx, req)
	if err == nil {
		err = store.preflightReleaseCandidate(ctx, req)
	}
	if err != nil {
		var definitive *releaseArtifactRefusal
		if errors.As(err, &definitive) {
			if store.rejectReleaseDigest(p.Order) == nil {
				refuse()
			}
		} else {
			deferRelease()
		}
		return
	}
	predecessor, err := store.prepareActivationPredecessor(ctx, oldPath)
	if err != nil {
		deferRelease()
		return
	}
	evidence, err := client.waitReleaseQuiescence(ctx, config)
	if err != nil {
		deferRelease()
		return
	}
	intent := releaseHostIntent{
		Grant: p, Phase: releaseStaged, PreviousLink: old, PreviousTag: p.Incumbent,
		Predecessor: predecessor, Candidate: candidate, Services: config.Services,
		ReviewWaitFrom: evidence.ReviewerWaitFrom,
	}
	client.completeReleasePreparation(ctx, store, intent, releaseServiceBaseline)
}

func (client *HubClient) completeReleasePreparation(ctx context.Context, store *releaseArtifactStore, intent releaseHostIntent,
	baseline func(context.Context, []releaseServiceTarget, string) ([]releaseServiceProcess, error),
) {
	var err error
	intent.Baseline, err = baseline(ctx, intent.Services, filepath.Join(store.root, releaseHostSelector))
	if err != nil {
		kind := "node.release.deferred"
		if errors.Is(err, errReleaseServiceProfile) {
			kind = "node.release.refused"
		}
		client.sealReleaseOutcome(store, intent.Grant, kind, "")
		return
	}
	if err := store.writeHostIntent(intent); err != nil {
		slog.Warn("release preparation checkpoint unavailable", "machine", intent.Grant.Order.Machine, "attempt", intent.Grant.Order.Attempt)
	}
}

func (s *releaseArtifactStore) prepareActivationPredecessor(ctx context.Context, source string) (releaseArtifactRecord, error) {
	dir := filepath.Dir(source)
	if filepath.Dir(dir) != s.predecessorDir() || filepath.Base(source) != releaseArtifactPredecessorName {
		return s.stageReleasePredecessor(ctx, source)
	}
	// Recovery can select the durable copy itself. Keep that immutable
	// current path in place instead of staging a copy over its directory.
	var record releaseArtifactRecord
	if !readReleaseArtifactRecord(dir, &record) || record.Kind != releaseArtifactPredecessorKind ||
		record.Digest != filepath.Base(dir) || verifyReleaseArtifactFile(source, record) != nil {
		return releaseArtifactRecord{}, errors.New("selected predecessor copy no longer verifies")
	}
	return record, nil
}

func activeReleaseExecutable(path string) (string, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return "", err
	}
	defer root.Close()
	link, err := root.Readlink(releaseHostSelector)
	if err != nil {
		return "", err
	}
	if !fs.ValidPath(link) || link == "." || link == releaseHostSelector {
		return "", errReleaseUnknownSelector
	}
	info, err := root.Lstat(link)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0100 == 0 {
		return "", errReleaseUnknownSelector
	}
	return link, nil
}

func (client *HubClient) waitReleaseQuiescence(ctx context.Context, cfg nodeReleaseEnrollment) (releaseQuietEvidence, error) {
	spawnWaitStarted := time.Now()
	var reviewerFrom time.Time
	for {
		e := client.releaseCensus(ctx, cfg, reviewerFrom)
		if reviewerFrom.IsZero() && e.ReviewReadable && e.ReviewersLive {
			reviewerFrom = client.nowUTC()
			e.ReviewerWaitFrom = reviewerFrom
		}
		reason, _ := e.gate(client.nowUTC())
		if reason == "" {
			return e, nil
		}
		switch {
		case !e.JournalReadable || !e.ReviewReadable || !e.CloseOpsSettled:
			return e, errors.New(reason)
		case reason == "spawns still executing" && releaseSpawnWaitRemaining(spawnWaitStarted, time.Now()):
		case reason == "reviewers still active":
		default:
			return e, errors.New(reason)
		}
		if err := sleepReleaseArtifact(ctx, time.Second); err != nil {
			return e, err
		}
	}
}

func releaseSpawnWaitRemaining(started, now time.Time) bool {
	return now.Sub(started) < releaseSpawnWaitMax
}

type releaseSnapshotProof struct {
	Machine string    `json:"machine"`
	At      time.Time `json:"at"`
}

type releaseCloseProof struct {
	Machine  string    `json:"machine"`
	Machines string    `json:"machines"`
	At       time.Time `json:"at"`
	Settled  bool      `json:"settled"`
}

func (client *HubClient) releaseCensus(ctx context.Context, cfg nodeReleaseEnrollment, reviewerFrom time.Time) releaseQuietEvidence {
	e := releaseQuietEvidence{ReviewerWaitFrom: reviewerFrom}
	var snapshot releaseSnapshotProof
	if ok, err := loadReleaseConfig(cfg.Snapshot, &snapshot); ok && err == nil && snapshot.Machine == client.machineID {
		e.SnapshotAt = snapshot.At
	}
	var closeProof releaseCloseProof
	machines := make([]string, 0, len(cfg.Services))
	for _, service := range cfg.Services {
		machines = append(machines, service.Machine)
	}
	slices.Sort(machines)
	if ok, err := loadReleaseConfig(cfg.CloseOpsProof, &closeProof); ok && err == nil && closeProof.Machine == client.machineID &&
		closeProof.Settled && closeProof.Machines == strings.Join(machines, ",") &&
		!closeProof.At.Before(e.SnapshotAt) && !closeProof.At.After(client.nowUTC()) && client.jobsInboxRoot != "" {
		unlock, err := lockReleaseCloseScopes(ctx, cfg.Services)
		if err == nil {
			e.CloseOpsSettled = true
			unlock()
		}
	}
	e.JournalReadable, e.ReviewReadable = len(cfg.Services) > 0, len(cfg.Services) > 0
	for _, s := range cfg.Services {
		if s.Machine == client.machineID && (s.Jobs != filepath.Join(client.jobsInboxRoot, "jobs") || s.Journal != client.releaseSpawnJournalPath()) {
			e.JournalReadable, e.ReviewReadable = false, false
			return e
		}
		readable, executing := releaseSpawnCensus(ctx, s.Journal)
		e.JournalReadable, e.SpawnsExecuting = e.JournalReadable && readable, e.SpawnsExecuting || executing
		live, err := releaseReviewerCensus(s.Jobs)
		e.ReviewReadable, e.ReviewersLive = e.ReviewReadable && err == nil, e.ReviewersLive || live
	}
	return e
}

func (client *HubClient) releaseSpawnJournalPath() string {
	dir := client.spawnJournalDir
	if dir == "" {
		dir = filepath.Join(panewireStateDir(), "spawn")
	}
	return filepath.Join(dir, "spawn-inbox.sqlite3")
}

func releaseSpawnCensus(ctx context.Context, path string) (readable, executing bool) {
	info, err := os.Lstat(path)
	if !filepath.IsAbs(path) || filepath.Base(path) != "spawn-inbox.sqlite3" || err != nil || !info.Mode().IsRegular() {
		return false, false
	}
	address := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", address.String())
	if err != nil {
		return false, false
	}
	defer db.Close()
	journal := nodeSpawnJournal{db: db}
	rows, readErr := journal.executing(ctx)
	after, err := os.Lstat(path)
	if err != nil || !os.SameFile(info, after) {
		return false, false
	}
	return readErr == nil, len(rows) != 0
}

func lockReleaseCloseScopes(ctx context.Context, services []releaseServiceTarget) (func(), error) {
	roots := make([]string, 0, len(services))
	for _, service := range services {
		roots = append(roots, service.Jobs)
	}
	slices.Sort(roots)
	var locks []func()
	unlock := func() {
		for _, release := range slices.Backward(locks) {
			release()
		}
	}
	for _, root := range slices.Compact(roots) {
		release, err := fleet.LockReleaseCloseOps(ctx, root)
		if err != nil {
			unlock()
			return nil, err
		}
		locks = append(locks, release)
	}
	return unlock, nil
}

func releaseReviewerCensus(path string) (bool, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return false, err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return false, err
	}
	live := false
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), daemonReviewerJobPrefix) {
			continue
		}
		job, err := root.OpenRoot(entry.Name())
		if err != nil {
			return false, err
		}
		events, err := readNodeJobLedgerEvents(job)
		job.Close()
		if err != nil {
			return false, err
		}
		active := false
		for _, event := range events {
			if event.kind == "job.spawned" {
				active = true
			} else if nodeJobTerminalEvent(event.kind) {
				active = false
			}
		}
		live = live || active
	}
	return live, nil
}
