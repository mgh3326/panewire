package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/mgh3326/panewire/internal/durable"
)

// InstallRC is set before resetting the checkout. It distinguishes a rollback
// interrupted at the previous head from an install that never fast-forwarded.
type artifactInstallIntent struct {
	Artifact  string `json:"artifact"`
	Previous  string `json:"previous"`
	Target    string `json:"target"`
	InstallRC *int   `json:"install_rc,omitempty"`
}

func artifactIntentPath(dir, name string) string {
	return filepath.Join(dir, "artifact-intents", name+".json")
}

func writeArtifactIntent(path string, intent artifactInstallIntent) error {
	data, err := json.Marshal(intent)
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
		report := artifact.recoverInstall(context.WithoutCancel(ctx), name)
		if report.State != "" {
			report.At = client.nowUTC()
			artifact.reportMu.Lock()
			artifact.report = report
			artifact.reportMu.Unlock()
		}
		artifact.mu.Unlock()
	}
}

func (a *nodeArtifact) recoverInstall(ctx context.Context, name string) artifactReport {
	if a.intentPath == "" {
		return artifactReport{}
	}
	if _, err := os.Lstat(a.intentPath); errors.Is(err, os.ErrNotExist) {
		return artifactReport{}
	}
	r := artifactReport{Artifact: name, State: "failed"}
	if !a.isCheckout(ctx) {
		return r
	}
	lockPath, err := nodeGitOpLockPath(a.spec.Dir)
	if err != nil {
		return r
	}
	release, err := tryNodeGitOpLock(lockPath)
	if err != nil {
		slog.Warn("artifact recovery could not lock checkout", "artifact", name, "error", err)
		return r
	}
	defer release()
	data, err := os.ReadFile(a.intentPath)
	if errors.Is(err, os.ErrNotExist) {
		return artifactReport{}
	}
	var intent artifactInstallIntent
	if err != nil || json.Unmarshal(data, &intent) != nil || intent.Artifact != name ||
		!artifactHeadPattern.MatchString(intent.Previous) || !artifactHeadPattern.MatchString(intent.Target) || intent.Previous == intent.Target {
		slog.Warn("artifact install intent could not be read", "artifact", name)
		return r
	}
	r.AttemptedHead, r.Previous = intent.Target, intent.Previous
	r.InstalledHead = a.head(ctx)
	switch r.InstalledHead {
	case intent.Previous:
		if intent.InstallRC == nil {
			clearArtifactIntent(a.intentPath)
			return artifactReport{}
		}
		return a.rollbackInstall(ctx, intent, r)
	case intent.Target:
		if intent.InstallRC != nil {
			return a.rollbackInstall(ctx, intent, r)
		}
		return a.finishInstall(ctx, intent, r, "recovered")
	default:
		r.State = "refused:unexpected_head"
		return r
	}
}

func (a *nodeArtifact) finishInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport, success string) artifactReport {
	rc := a.postInstall(ctx)
	r.InstallRC = &rc
	if rc == 0 {
		clearArtifactIntent(a.intentPath)
		r.State = success
		noticeCtx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
		defer cancel()
		r.Notice = artifactNotice(noticeCtx, a.spec.Dir, r.Artifact, intent.Previous, intent.Target)
		return r
	}
	intent.InstallRC = &rc
	if err := writeArtifactIntent(a.intentPath, intent); err != nil {
		slog.Warn("artifact rollback intent could not be saved", "artifact", r.Artifact, "error", err)
	}
	return a.rollbackInstall(ctx, intent, r)
}

func (a *nodeArtifact) rollbackInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport) artifactReport {
	r.InstallRC = intent.InstallRC
	r.State = "rollback_failed"
	if r.InstalledHead != intent.Previous {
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
		clearArtifactIntent(a.intentPath)
	}
	return r
}
