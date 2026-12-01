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

// InstallRC is set before resetting the checkout. It distinguishes a rollback
// interrupted at the previous head from an install that never fast-forwarded.
type artifactInstallIntent struct {
	Checkout  string `json:"checkout"`
	Ref       string `json:"ref"`
	Artifact  string `json:"artifact"`
	Previous  string `json:"previous"`
	Target    string `json:"target"`
	InstallRC *int   `json:"install_rc,omitempty"`
}

func artifactIntentPath(dir, name string) string {
	return filepath.Join(dir, "artifact-intents", name+".json")
}

func writeArtifactRecord(path string, record any) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	durable.SyncDirectoryBestEffort(filepath.Dir(dir))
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
		artifact.recoverPending(context.WithoutCancel(ctx), name, client.nowUTC())
		artifact.mu.Unlock()
	}
}

// The caller holds the artifact mutex.
func (a *nodeArtifact) recoverPending(ctx context.Context, name string, now time.Time) bool {
	report := a.recoverInstall(ctx, name, now)
	a.recoveryPending = report.State == "refused:busy"
	if report.State != "" && !a.recoveryPending {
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
	completed := a.completedArtifactReport(name, r.InstalledHead)
	data, err := os.ReadFile(a.intentPath)
	if errors.Is(err, os.ErrNotExist) {
		return completed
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
	branch, err := artifactGit(ctx, a.spec.Dir, "symbolic-ref", "-q", "HEAD")
	if err != nil || branch != a.spec.Ref || intent.Ref != branch || intent.Checkout != nodeResolvedPath(a.spec.Dir) {
		r.State = "refused:branch"
		return r
	}
	if completed.AttemptedHead == intent.Target && completed.Previous == intent.Previous {
		clearArtifactIntent(a.intentPath)
		return completed
	}
	if r.InstalledHead == intent.Previous && intent.InstallRC == nil {
		clearArtifactIntent(a.intentPath)
		return artifactReport{}
	}
	if !a.recoveryCheckoutClean(ctx) {
		r.State = "refused:dirty"
		return r
	}
	switch r.InstalledHead {
	case intent.Previous:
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

func (a *nodeArtifact) completedArtifactReport(name, head string) artifactReport {
	data, err := os.ReadFile(a.intentPath + ".report")
	var r artifactReport
	if err == nil && json.Unmarshal(data, &r) == nil && r.Artifact == name && r.InstalledHead == head &&
		(r.State == "installed" || r.State == "recovered" || r.State == "rolled_back") && validArtifactReport(r) {
		r.RemoteHead = ""
		return r
	}
	return artifactReport{}
}

func (a *nodeArtifact) publishCompletedArtifact(r artifactReport) artifactReport {
	r.At = a.now()
	if err := writeArtifactRecord(a.intentPath+".report", r); err != nil {
		slog.Warn("artifact install report could not be saved", "artifact", r.Artifact, "error", err)
		return r
	}
	clearArtifactIntent(a.intentPath)
	return r
}

func (a *nodeArtifact) finishInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport, success string) artifactReport {
	rc := a.postInstall(ctx)
	r.InstallRC = &rc
	if rc == 0 {
		r.State = success
		noticeCtx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
		defer cancel()
		r.Notice = artifactNotice(noticeCtx, a.spec.Dir, r.Artifact, intent.Previous, intent.Target)
		return a.publishCompletedArtifact(r)
	}
	intent.InstallRC = &rc
	if err := writeArtifactRecord(a.intentPath, intent); err != nil {
		slog.Warn("artifact rollback intent could not be saved", "artifact", r.Artifact, "error", err)
	}
	return a.rollbackInstall(ctx, intent, r, success == "recovered")
}

func (a *nodeArtifact) rollbackInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport, recovering bool) artifactReport {
	r.InstallRC = intent.InstallRC
	r.State = "rollback_failed"
	if r.InstalledHead != intent.Previous {
		if recovering {
			ref, err := artifactGit(ctx, a.spec.Dir, "symbolic-ref", "-q", "HEAD")
			if err != nil || ref != intent.Ref || a.head(ctx) != intent.Target || !a.recoveryCheckoutClean(ctx) {
				return r
			}
			if collision, err := a.ignoredCheckoutCollision(ctx, intent.Target, intent.Previous); err != nil || collision {
				return r
			}
		}
		if _, err := artifactGit(ctx, a.spec.Dir, "reset", "--hard", intent.Previous); err != nil {
			r.InstalledHead = a.head(ctx)
			return r
		}
	}
	r.InstalledHead = intent.Previous
	rc := a.postInstall(ctx)
	r.RollbackRC = &rc
	r.State = "rolled_back"
	if rc == 0 {
		return a.publishCompletedArtifact(r)
	}
	return r
}
