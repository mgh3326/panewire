package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/mgh3326/panewire/internal/durable"
)

type artifactInstallPhase string

type artifactSwitchDeferral struct {
	retryAt time.Time
	cause   error
}

func (e *artifactSwitchDeferral) Error() string {
	if e.cause != nil {
		return e.cause.Error()
	}
	return "artifact displaced link retained until " + e.retryAt.Format(time.RFC3339Nano)
}

func (e *artifactSwitchDeferral) Unwrap() error { return e.cause }

const (
	artifactAdopting         artifactInstallPhase = "adopting"
	artifactPrepared         artifactInstallPhase = "prepared"
	artifactTargetStarted    artifactInstallPhase = "target_started"
	artifactTargetRecorded   artifactInstallPhase = "target_recorded"
	artifactRollbackStarted  artifactInstallPhase = "rollback_started"
	artifactRollbackRecorded artifactInstallPhase = "rollback_recorded"
	artifactCompleted        artifactInstallPhase = "completed"
)

type artifactInstallIntent struct {
	Attempt      string               `json:"attempt"`
	Checkout     string               `json:"checkout"`
	Legacy       string               `json:"legacy,omitempty"`
	Ref          string               `json:"ref"`
	Artifact     string               `json:"artifact"`
	Previous     string               `json:"previous"`
	Target       string               `json:"target"`
	Phase        artifactInstallPhase `json:"phase,omitempty"`
	InstallRC    *int                 `json:"install_rc,omitempty"`
	RollbackRC   *int                 `json:"rollback_rc,omitempty"`
	InstallState string               `json:"install_state,omitempty"`
	Outcome      *artifactReport      `json:"outcome,omitempty"`
}

type completedArtifactInstall struct {
	Attempt      string `json:"attempt"`
	Checkout     string `json:"checkout"`
	Ref          string `json:"ref"`
	GoodPrevious string `json:"good_previous,omitempty"`
	artifactReport
}

func artifactIntentPath(dir, name string) string {
	return filepath.Join(dir, "artifact-intents", name+".json")
}

// Sync each parent that acquires a new directory entry before publishing
// an intent whose durability the checkout update depends on.
func makeArtifactRecordDir(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	// Sync the chain even on retry, when a previously created directory may
	// still exist after an interrupted or failed parent sync.
	for parent := filepath.Dir(dir); ; parent = filepath.Dir(parent) {
		directory, err := os.Open(parent)
		if err != nil {
			return err
		}
		err = directory.Sync()
		_ = directory.Close()
		if err != nil || parent == filepath.Dir(parent) {
			return err
		}
	}
}

func (a *nodeArtifact) hasArtifactIntent() bool {
	if a.intentPath == "" {
		return false
	}
	_, err := os.Lstat(a.intentPath)
	return !errors.Is(err, os.ErrNotExist)
}

func writeArtifactRecord(path string, record any) error {
	if err := makeArtifactRecordDir(filepath.Dir(path)); err != nil {
		return err
	}
	return writeArtifactRecordInExistingDir(path, record)
}

// The install checkpoint has already made the exchange journal's parent
// chain durable. Sync the record and its directory without repeating that walk.
func writeArtifactRecordInExistingDir(path string, record any) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return durable.ReplaceFileAtomicallyInRootSynced(root, filepath.Base(path), data, 0600)
}

func clearArtifactIntent(path string) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("artifact install intent could not be cleared", "error", err)
		return
	}
	durable.SyncDirectoryBestEffort(filepath.Dir(path))
}

func (client *HubClient) recoverArtifactInstalls(ctx context.Context) {
	for name, artifact := range client.artifacts {
		if ctx.Err() != nil {
			return
		}
		artifact.mu.Lock()
		artifact.recoverPending(ctx, name, client.nowUTC())
		artifact.reconcileArtifactExportsAtStartup(name)
		artifact.mu.Unlock()
	}
}

// The caller holds the artifact mutex.
func (a *nodeArtifact) recoverPending(ctx context.Context, name string, now time.Time) bool {
	report := a.recoverInstall(ctx, name, now)
	a.recoveryPending = report.State == "refused:busy" || a.hasArtifactIntent()
	if report.State != "" && report.State != "refused:busy" {
		a.reportMu.Lock()
		a.report = report
		a.reportMu.Unlock()
	}
	return a.recoveryPending
}

func (a *nodeArtifact) recoverInstall(ctx context.Context, name string, now time.Time) artifactReport {
	if a.intentPath == "" {
		return artifactReport{}
	}
	data, err := os.ReadFile(a.intentPath)
	if errors.Is(err, os.ErrNotExist) {
		return a.completedArtifactReport(name, a.installedHead()).artifactReport
	}
	r := artifactReport{Artifact: name, State: "failed", At: now}
	if err != nil {
		return r
	}
	release, err := a.artifactLock()
	if errors.Is(err, errNodeGitOpBusy) {
		r.State = "refused:busy"
		return r
	}
	if err != nil {
		return r
	}
	defer release()
	// Another process may have settled this journal before we got the lock.
	data, err = os.ReadFile(a.intentPath)
	if errors.Is(err, os.ErrNotExist) {
		return a.completedArtifactReport(name, a.installedHead()).artifactReport
	}
	var intent artifactInstallIntent
	if err != nil || json.Unmarshal(data, &intent) != nil || intent.Artifact != name ||
		!validNodeJobName(intent.Attempt) || !artifactHeadPattern.MatchString(intent.Previous) ||
		!artifactHeadPattern.MatchString(intent.Target) || intent.Previous == intent.Target {
		slog.Warn("artifact install intent could not be read", "artifact", name)
		return r
	}
	if intent.Checkout != a.directory() {
		r.State = "refused:unexpected_head"
		return r
	}
	a.cleanArtifactSwitch(intent)
	r.InstalledHead = a.installedHead()
	if err := a.recoverArtifactLinkExchange(r.InstalledHead); err != nil {
		return r
	}
	if intent.Phase == artifactAdopting {
		return a.recoverArtifactAdoption(intent, r)
	}
	r.AttemptedHead, r.Previous = intent.Target, intent.Previous
	if r.InstalledHead != intent.Previous && r.InstalledHead != intent.Target {
		r.State = "refused:unexpected_head"
		return r
	}
	if pending := a.pendingCheckpoint; pending != nil && pending.Attempt == intent.Attempt {
		if !a.checkpoint(*pending) {
			r.State = "rollback_failed"
			r.InstallRC = pending.InstallRC
			return r
		}
		intent = *pending
		a.pendingCheckpoint = nil
	}
	completed := a.completedArtifactReport(name, r.InstalledHead)
	if completed.Attempt == intent.Attempt && completed.AttemptedHead == intent.Target && completed.Previous == intent.Previous {
		return a.finalizeArtifactRecord(completed)
	}
	switch intent.Phase {
	case artifactPrepared, artifactTargetStarted:
		if r.InstalledHead == intent.Previous && intent.Phase == artifactPrepared {
			if err := a.removeEmptyArtifactAttempt(intent); err != nil {
				slog.Warn("unswitched artifact output cleanup failed", "artifact", name, "error", err)
				return r
			}
			if err := a.retainArtifactVersions(r.InstalledHead, completed.retainedPredecessor()); err != nil {
				slog.Warn("unswitched artifact export retention failed", "artifact", name, "error", err)
				return r
			}
			clearArtifactIntent(a.intentPath)
			return artifactReport{}
		}
		if r.InstalledHead != intent.Target {
			r.State = "refused:unexpected_head"
			return r
		}
		return a.finishInstall(ctx, intent, r, "recovered")
	case artifactTargetRecorded:
		if intent.InstallRC != nil && r.InstalledHead == intent.Target {
			return a.finishTargetResult(ctx, intent, r, "recovered")
		}
	case artifactRollbackStarted:
		if intent.InstallRC != nil && *intent.InstallRC != 0 {
			return a.rollbackInstall(ctx, intent, r)
		}
	case artifactRollbackRecorded:
		if intent.InstallRC != nil && intent.RollbackRC != nil {
			return a.finishRollbackResult(intent, r)
		}
	case artifactCompleted:
		if intent.Outcome != nil && intent.Outcome.Artifact == name &&
			intent.Outcome.InstalledHead == r.InstalledHead && intent.Outcome.AttemptedHead == intent.Target &&
			intent.Outcome.Previous == intent.Previous && validArtifactReport(*intent.Outcome) {
			return a.persistCompletedArtifact(intent)
		}
	}
	return r
}

func (a *nodeArtifact) recoverArtifactAdoption(intent artifactInstallIntent, r artifactReport) artifactReport {
	dir := a.directory()
	if intent.Legacy != dir+".legacy-"+intent.Attempt {
		return r
	}
	live, liveErr := os.Lstat(dir)
	legacy, legacyErr := os.Lstat(intent.Legacy)
	switch {
	case liveErr == nil && live.IsDir() && errors.Is(legacyErr, os.ErrNotExist):
	case errors.Is(liveErr, os.ErrNotExist) && legacyErr == nil && legacy.IsDir():
		if err := a.switchArtifactVersion(intent, "", intent.Previous); err != nil {
			return r
		}
	case r.InstalledHead == intent.Previous && legacyErr == nil && legacy.IsDir():
	default:
		r.State = "refused:unexpected_head"
		return r
	}
	clearArtifactIntent(a.intentPath)
	return artifactReport{}
}

func (a *nodeArtifact) completedArtifactReport(name, head string) completedArtifactInstall {
	if head == "" {
		return completedArtifactInstall{}
	}
	data, err := os.ReadFile(a.intentPath + ".report")
	var r completedArtifactInstall
	if err == nil && json.Unmarshal(data, &r) == nil && r.Artifact == name && r.InstalledHead == head &&
		r.Attempt != "" && r.Checkout == a.directory() &&
		(r.State == "installed" || r.State == "recovered" || r.State == "rolled_back") && validArtifactReport(r.artifactReport) {
		r.RemoteHead = ""
		return r
	}
	return completedArtifactInstall{}
}

func (a *nodeArtifact) checkpoint(intent artifactInstallIntent) bool {
	if err := writeArtifactRecord(a.intentPath, intent); err != nil {
		slog.Warn("artifact install phase could not be saved", "artifact", intent.Artifact, "phase", intent.Phase, "error", err)
		return false
	}
	return true
}

func (a *nodeArtifact) publishCompletedArtifact(intent artifactInstallIntent, r artifactReport) artifactReport {
	r.At = a.now()
	intent.Phase, intent.Outcome = artifactCompleted, &r
	if !a.checkpoint(intent) {
		a.pendingCheckpoint = &intent
		return r
	}
	return a.persistCompletedArtifact(intent)
}

func (a *nodeArtifact) persistCompletedArtifact(intent artifactInstallIntent) artifactReport {
	r := *intent.Outcome
	previous := intent.Previous
	if r.State == "rolled_back" {
		previous = a.completedArtifactReport(r.Artifact, intent.Previous).retainedPredecessor()
	}
	completed := completedArtifactInstall{
		Attempt: intent.Attempt, Checkout: intent.Checkout, Ref: intent.Ref, GoodPrevious: previous, artifactReport: r,
	}
	if err := writeArtifactRecord(a.intentPath+".report", completed); err != nil {
		slog.Warn("artifact install report could not be saved", "artifact", completed.Artifact, "error", err)
		return r
	}
	return a.finalizeArtifactRecord(completed)
}

func (r completedArtifactInstall) retainedPredecessor() string {
	if artifactHeadPattern.MatchString(r.GoodPrevious) {
		return r.GoodPrevious
	}
	if r.State == "installed" || r.State == "recovered" {
		return r.Previous
	}
	return ""
}

func (a *nodeArtifact) finalizeArtifactRecord(completed completedArtifactInstall) artifactReport {
	if err := a.retainArtifactVersions(completed.InstalledHead, completed.retainedPredecessor()); err != nil {
		slog.Warn("artifact version retention failed", "artifact", completed.Artifact, "error", err)
		return completed.artifactReport
	}
	clearArtifactIntent(a.intentPath)
	return completed.artifactReport
}

func (a *nodeArtifact) makeArtifactOutputDir(intent artifactInstallIntent, phase string) (string, error) {
	if !validNodeJobName(intent.Attempt) {
		return "", errors.New("invalid artifact output namespace")
	}
	parent := filepath.Join(a.store, "attempts")
	attempt := filepath.Join(parent, intent.Attempt)
	dir := filepath.Join(attempt, phase)
	for _, path := range []string{parent, attempt, dir} {
		if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
		info, err := os.Lstat(path)
		if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
			return "", errors.New("unsafe artifact output directory")
		}
	}
	return dir, nil
}

func (a *nodeArtifact) finishInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport, success string) artifactReport {
	output, err := a.makeArtifactOutputDir(intent, "target")
	if err != nil {
		r.State = "failed"
		return r
	}
	intent.Phase = artifactTargetStarted
	if !a.checkpoint(intent) {
		return r
	}
	rc := a.postInstall(ctx, output)
	r.InstallRC = &rc
	if ctx.Err() != nil {
		return r
	}
	intent.Phase, intent.InstallRC, intent.InstallState = artifactTargetRecorded, &rc, success
	if !a.checkpoint(intent) {
		a.pendingCheckpoint = &intent
		if rc != 0 {
			r.State = "rollback_failed"
		}
		return r
	}
	return a.finishTargetResult(ctx, intent, r, success)
}

func (a *nodeArtifact) finishTargetResult(ctx context.Context, intent artifactInstallIntent, r artifactReport, success string) artifactReport {
	r.InstallRC = intent.InstallRC
	if *intent.InstallRC != 0 {
		return a.rollbackInstall(ctx, intent, r)
	}
	if head := a.installedHead(); head != intent.Target {
		r.InstalledHead = head
		r.State = "refused:unexpected_head"
		return r
	}
	repo := filepath.Join(a.store, "repo.git")
	r.Ancestors = artifactAncestors(ctx, repo, intent.Target)
	noticeCtx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
	defer cancel()
	r.Notice = artifactNotice(noticeCtx, repo, r.Artifact, intent.Previous, intent.Target)
	if ctx.Err() != nil {
		return r
	}
	if intent.InstallState == "installed" || intent.InstallState == "recovered" {
		success = intent.InstallState
	}
	r.State = success
	return a.publishCompletedArtifact(intent, r)
}

func (a *nodeArtifact) rollbackInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport) artifactReport {
	r.InstallRC = intent.InstallRC
	r.State = "rollback_failed"
	output, err := a.makeArtifactOutputDir(intent, "rollback")
	if err != nil {
		return r
	}
	intent.Phase = artifactRollbackStarted
	if !a.checkpoint(intent) {
		return r
	}
	if r.InstalledHead != intent.Previous {
		if err := a.switchArtifactVersion(intent, intent.Target, intent.Previous); err != nil {
			r.InstalledHead = a.installedHead()
			var deferred *artifactSwitchDeferral
			if errors.As(err, &deferred) {
				r.State = "refused:busy"
			}
			return r
		}
	}
	r.InstalledHead = intent.Previous
	rc := a.postInstall(ctx, output)
	r.RollbackRC = &rc
	if ctx.Err() != nil {
		return r
	}
	intent.Phase, intent.RollbackRC = artifactRollbackRecorded, &rc
	if !a.checkpoint(intent) {
		a.pendingCheckpoint = &intent
		return r
	}
	return a.finishRollbackResult(intent, r)
}

func (a *nodeArtifact) finishRollbackResult(intent artifactInstallIntent, r artifactReport) artifactReport {
	r.InstallRC, r.RollbackRC = intent.InstallRC, intent.RollbackRC
	r.State = "rollback_failed"
	if head := a.installedHead(); head != intent.Previous {
		r.InstalledHead = head
		return r
	}
	r.State = "rolled_back"
	return a.publishCompletedArtifact(intent, r)
}
