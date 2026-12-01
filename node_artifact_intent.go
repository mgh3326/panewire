package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/panewire/internal/durable"
)

// InstallRC is set before resetting the checkout. It distinguishes a rollback
// interrupted at the previous head from an install that never fast-forwarded.
type artifactInstallIntent struct {
	Attempt   string `json:"attempt"`
	Checkout  string `json:"checkout"`
	Ref       string `json:"ref"`
	Artifact  string `json:"artifact"`
	Previous  string `json:"previous"`
	Target    string `json:"target"`
	InstallRC *int   `json:"install_rc,omitempty"`
}

type completedArtifactInstall struct {
	Attempt  string `json:"attempt"`
	Checkout string `json:"checkout"`
	Ref      string `json:"ref"`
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
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := makeArtifactRecordDir(dir); err != nil {
		return err
	}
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
	_, intentErr := os.Lstat(a.intentPath)
	_, reportErr := os.Lstat(a.intentPath + ".report")
	if errors.Is(intentErr, os.ErrNotExist) && errors.Is(reportErr, os.ErrNotExist) {
		return artifactReport{}
	}
	r := artifactReport{Artifact: name, State: "failed", At: now}
	if !a.isCheckout(ctx) {
		return r
	}
	lockPath, err := nodeGitOpLockPath(a.spec.Dir)
	if err != nil {
		return r
	}
	release, err := tryNodeGitOpLock(lockPath)
	if errors.Is(err, errNodeGitOpBusy) {
		r.State = "refused:busy"
		return r
	}
	if err != nil {
		slog.Warn("artifact recovery could not lock checkout", "artifact", name, "error", err)
		return r
	}
	defer release()
	r.InstalledHead = a.head(ctx)
	branch, branchErr := artifactGit(ctx, a.spec.Dir, "symbolic-ref", "-q", "HEAD")
	completed := a.completedArtifactReport(name, r.InstalledHead, branch)
	data, err := os.ReadFile(a.intentPath)
	if errors.Is(err, os.ErrNotExist) {
		return completed.artifactReport
	}
	var intent artifactInstallIntent
	if err != nil || json.Unmarshal(data, &intent) != nil || intent.Artifact != name ||
		!artifactHeadPattern.MatchString(intent.Previous) || !artifactHeadPattern.MatchString(intent.Target) || intent.Previous == intent.Target {
		slog.Warn("artifact install intent could not be read", "artifact", name)
		return r
	}
	r.AttemptedHead, r.Previous = intent.Target, intent.Previous
	if r.InstalledHead != intent.Previous && r.InstalledHead != intent.Target {
		r.State = "refused:unexpected_head"
		return r
	}
	if branchErr != nil || branch != a.spec.Ref || intent.Ref != branch || intent.Checkout != nodeResolvedPath(a.spec.Dir) {
		r.State = "refused:branch"
		return r
	}
	if pending := a.pendingCompletion; pending != nil && pending.Attempt == intent.Attempt && pending.InstalledHead == r.InstalledHead {
		return a.persistCompletedArtifact(*pending)
	}
	if pending := a.pendingRollback; pending != nil && pending.Attempt == intent.Attempt && r.InstalledHead == intent.Target {
		if err := writeArtifactRecord(a.intentPath, *pending); err != nil {
			r.State = "rollback_failed"
			r.InstallRC = pending.InstallRC
			return r
		}
		intent = *pending
		a.pendingRollback = nil
	}
	if intent.Attempt != "" && completed.Attempt == intent.Attempt && completed.AttemptedHead == intent.Target && completed.Previous == intent.Previous {
		clearArtifactIntent(a.intentPath)
		return completed.artifactReport
	}
	if r.InstalledHead == intent.Previous && intent.InstallRC == nil {
		clearArtifactIntent(a.intentPath)
		return artifactReport{}
	}
	if intent.InstallRC == nil && !a.recoveryCheckoutClean(ctx) {
		r.State = "refused:dirty"
		return r
	}
	if intent.Attempt == "" {
		intent.Attempt = uuid.NewString()
		if err := writeArtifactRecord(a.intentPath, intent); err != nil {
			return r
		}
	}
	switch r.InstalledHead {
	case intent.Previous:
		status, err := artifactGit(ctx, a.spec.Dir, "status", "--porcelain", "--untracked-files=no")
		if err != nil || status != "" {
			r.State = "refused:dirty"
			return r
		}
		return a.rollbackInstall(ctx, intent, r, true)
	case intent.Target:
		if intent.InstallRC != nil {
			return a.rollbackInstall(ctx, intent, r, true)
		}
		return a.finishInstall(ctx, intent, r, "recovered")
	}
	return r
}

func (a *nodeArtifact) recoveryCheckoutClean(ctx context.Context) bool {
	status, err := artifactGit(ctx, a.spec.Dir, "status", "--porcelain", "--untracked-files=all")
	return err == nil && status == ""
}

func (a *nodeArtifact) completedArtifactReport(name, head, branch string) completedArtifactInstall {
	data, err := os.ReadFile(a.intentPath + ".report")
	var r completedArtifactInstall
	if err == nil && json.Unmarshal(data, &r) == nil && r.Artifact == name && r.InstalledHead == head &&
		r.Attempt != "" && r.Checkout == nodeResolvedPath(a.spec.Dir) && r.Ref == a.spec.Ref && r.Ref == branch &&
		(r.State == "installed" || r.State == "recovered" || r.State == "rolled_back") && validArtifactReport(r.artifactReport) {
		r.RemoteHead = ""
		return r
	}
	return completedArtifactInstall{}
}

func (a *nodeArtifact) publishCompletedArtifact(intent artifactInstallIntent, r artifactReport) artifactReport {
	r.At = a.now()
	return a.persistCompletedArtifact(completedArtifactInstall{Attempt: intent.Attempt, Checkout: intent.Checkout, Ref: intent.Ref, artifactReport: r})
}

func (a *nodeArtifact) persistCompletedArtifact(completed completedArtifactInstall) artifactReport {
	if err := writeArtifactRecord(a.intentPath+".report", completed); err != nil {
		a.pendingCompletion = &completed
		slog.Warn("artifact install report could not be saved", "artifact", completed.Artifact, "error", err)
		return completed.artifactReport
	}
	a.pendingCompletion = nil
	clearArtifactIntent(a.intentPath)
	return completed.artifactReport
}

func (a *nodeArtifact) finishInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport, success string) artifactReport {
	rc := a.postInstall(ctx)
	r.InstallRC = &rc
	if ctx.Err() != nil {
		// The durable intent remains armed for the next startup.
		return r
	}
	if rc == 0 {
		r.State = success
		r.Ancestors = artifactAncestors(ctx, a.spec.Dir, intent.Target)
		noticeCtx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
		defer cancel()
		r.Notice = artifactNotice(noticeCtx, a.spec.Dir, r.Artifact, intent.Previous, intent.Target)
		return a.publishCompletedArtifact(intent, r)
	}
	intent.InstallRC = &rc
	if err := writeArtifactRecord(a.intentPath, intent); err != nil {
		a.pendingRollback = &intent
		slog.Warn("artifact rollback intent could not be saved", "artifact", r.Artifact, "error", err)
		r.State = "rollback_failed"
		return r
	}
	return a.rollbackInstall(ctx, intent, r, success == "recovered")
}

func (a *nodeArtifact) rollbackInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport, recovering bool) artifactReport {
	r.InstallRC = intent.InstallRC
	r.State = "rollback_failed"
	if r.InstalledHead != intent.Previous {
		resetMode := "--hard"
		if recovering {
			ref, err := artifactGit(ctx, a.spec.Dir, "symbolic-ref", "-q", "HEAD")
			if err != nil || ref != intent.Ref || a.head(ctx) != intent.Target {
				return r
			}
			if collision, err := a.ignoredCheckoutCollision(ctx, intent.Target, intent.Previous); err != nil || collision {
				return r
			}
			resetMode = "--keep"
		}
		if _, err := artifactGit(ctx, a.spec.Dir, "reset", resetMode, intent.Previous); err != nil {
			r.InstalledHead = a.head(ctx)
			return r
		}
	}
	r.InstalledHead = intent.Previous
	rc := a.postInstall(ctx)
	r.RollbackRC = &rc
	if ctx.Err() != nil {
		return r
	}
	r.State = "rolled_back"
	if rc == 0 {
		return a.publishCompletedArtifact(intent, r)
	}
	return r
}
