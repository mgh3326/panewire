package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/panewire/internal/durable"
)

type artifactInstallPhase string

const (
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
	if pending := a.pendingCheckpoint; pending != nil && pending.Attempt == intent.Attempt {
		if err := writeArtifactRecord(a.intentPath, *pending); err != nil {
			r.State = "rollback_failed"
			r.InstallRC = pending.InstallRC
			return r
		}
		intent = *pending
		a.pendingCheckpoint = nil
	}
	if intent.Attempt != "" && completed.Attempt == intent.Attempt && completed.AttemptedHead == intent.Target && completed.Previous == intent.Previous {
		clearArtifactIntent(a.intentPath)
		return completed.artifactReport
	}
	// Older records carry the rollback result but no phase.
	if intent.Phase == "" {
		intent.Phase = artifactPrepared
		if intent.InstallRC != nil {
			intent.Phase = artifactTargetRecorded
		}
	}
	if intent.Attempt == "" {
		intent.Attempt = uuid.NewString()
	}
	switch intent.Phase {
	case artifactPrepared, artifactTargetStarted:
		if r.InstalledHead == intent.Previous && intent.Phase == artifactPrepared {
			clearArtifactIntent(a.intentPath)
			return artifactReport{}
		}
		if r.InstalledHead != intent.Target {
			r.State = "refused:unexpected_head"
			return r
		}
		if !a.recoveryCheckoutClean(ctx) {
			r.State = "refused:dirty"
			return r
		}
		return a.finishInstall(ctx, intent, r, "recovered")
	case artifactTargetRecorded:
		if intent.InstallRC == nil {
			return r
		}
		return a.finishTargetResult(ctx, intent, r, "recovered")
	case artifactRollbackStarted:
		if intent.InstallRC == nil || *intent.InstallRC == 0 {
			return r
		}
		return a.rollbackInstall(ctx, intent, r)
	case artifactRollbackRecorded:
		if intent.InstallRC == nil || intent.RollbackRC == nil {
			return r
		}
		return a.finishRollbackResult(ctx, intent, r)
	case artifactCompleted:
		if intent.Outcome != nil && intent.Outcome.Artifact == name &&
			intent.Outcome.InstalledHead == r.InstalledHead && intent.Outcome.AttemptedHead == intent.Target &&
			intent.Outcome.Previous == intent.Previous && validArtifactReport(*intent.Outcome) {
			return a.persistCompletedArtifact(intent)
		}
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
	completed := completedArtifactInstall{Attempt: intent.Attempt, Checkout: intent.Checkout, Ref: intent.Ref, artifactReport: r}
	if err := writeArtifactRecord(a.intentPath+".report", completed); err != nil {
		slog.Warn("artifact install report could not be saved", "artifact", completed.Artifact, "error", err)
		return r
	}
	clearArtifactIntent(a.intentPath)
	return r
}

func (a *nodeArtifact) prepareArtifactOutput(ctx context.Context, intent artifactInstallIntent) error {
	gitDir, relative, err := a.artifactOutputGitDir(ctx, intent)
	if err != nil {
		return err
	}
	if relative != "" {
		if err := checkArtifactTargetIgnore(ctx, intent, gitDir, relative); err != nil {
			return err
		}
	}
	for _, phase := range []string{"target", "rollback"} {
		if _, err := makeArtifactOutputDir(gitDir, intent.Attempt, phase); err != nil {
			return err
		}
	}
	return nil
}

func (a *nodeArtifact) artifactOutputDir(ctx context.Context, intent artifactInstallIntent, phase string) (string, error) {
	gitDir, _, err := a.artifactOutputGitDir(ctx, intent)
	if err != nil {
		return "", err
	}
	return makeArtifactOutputDir(gitDir, intent.Attempt, phase)
}

// Git's per-worktree metadata is outside the tracked worktree namespace.
// For custom in-tree metadata, check that it is excluded from the worktree
// and has no tracked paths in either revision before using it.
func (a *nodeArtifact) artifactOutputGitDir(ctx context.Context, intent artifactInstallIntent) (gitDir, relative string, err error) {
	gitDir, err = artifactGit(ctx, a.spec.Dir, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return "", "", err
	}
	gitDir = nodeResolvedPath(gitDir)
	if !filepath.IsAbs(gitDir) || !validNodeJobName(intent.Attempt) {
		return "", "", errors.New("invalid artifact output namespace")
	}
	if !nodePathWithin(intent.Checkout, gitDir) || gitDir == filepath.Join(intent.Checkout, ".git") {
		return gitDir, "", nil
	}
	relative, err = filepath.Rel(intent.Checkout, gitDir)
	if err != nil || relative == "." {
		return "", "", errors.New("invalid in-tree Git directory")
	}
	relative = filepath.ToSlash(relative)
	if _, err := artifactGit(ctx, a.spec.Dir, "check-ignore", "--quiet", "--", relative+"/"); err != nil {
		return "", "", errors.New("in-tree Git directory is not excluded")
	}
	for _, head := range []string{intent.Previous, intent.Target} {
		tracked, err := artifactGit(ctx, a.spec.Dir, "--literal-pathspecs", "ls-tree", head, "--", relative)
		if err != nil || tracked != "" {
			return "", "", errors.New("in-tree Git directory overlaps tracked paths")
		}
	}
	return gitDir, relative, nil
}

// Let Git evaluate the target's per-directory rules alongside the original
// repository's config and info/exclude without checking out the target.
func checkArtifactTargetIgnore(ctx context.Context, intent artifactInstallIntent, gitDir, relative string) error {
	view, err := os.MkdirTemp("", "panewire-artifact-ignore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(view)
	if err := os.MkdirAll(filepath.Join(view, filepath.FromSlash(relative)), 0700); err != nil {
		return err
	}
	paths := []string{".gitignore"}
	for dir := path.Dir(relative); dir != "."; dir = path.Dir(dir) {
		paths = append(paths, path.Join(dir, ".gitignore"))
	}
	entries, err := artifactGit(ctx, intent.Checkout, append([]string{"--literal-pathspecs", "ls-tree", "-z", intent.Target, "--"}, paths...)...)
	if err != nil {
		return err
	}
	for _, entry := range strings.Split(entries, "\x00") {
		metadata, name, ok := strings.Cut(entry, "\t")
		mode, object, regular := strings.Cut(metadata, " blob ")
		// Git ignores symlinked .gitignore files.
		if !ok || !regular || (mode != "100644" && mode != "100755") {
			continue
		}
		contents, err := artifactGitRaw(ctx, intent.Checkout, "cat-file", "blob", object)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(view, filepath.FromSlash(name)), []byte(contents), 0600); err != nil {
			return err
		}
	}
	args := []string{"--git-dir=" + gitDir, "--work-tree=" + view}
	excludes, err := artifactGit(ctx, intent.Checkout, "config", "--path", "--get", "core.excludesFile")
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return err
		}
	} else if excludes != "" {
		if !filepath.IsAbs(excludes) {
			excludes = intent.Checkout + string(filepath.Separator) + excludes
		}
		// Keep the real checkout as the base for the configured file. Git
		// can reuse it only if the merge leaves the whole lookup unchanged.
		if err := checkArtifactExcludesUnchanged(ctx, intent, excludes); err != nil {
			return err
		}
		args = append(args, "-c", "core.excludesFile="+excludes)
	}
	if _, err := artifactGit(ctx, intent.Checkout, append(args, "check-ignore", "--no-index", "--quiet", "--", relative+"/")...); err != nil {
		return errors.New("in-tree Git directory is not excluded by the target")
	}
	return nil
}

func checkArtifactExcludesUnchanged(ctx context.Context, intent artifactInstallIntent, excludes string) error {
	paths, err := artifactExcludesCheckoutPaths(intent.Checkout, excludes)
	if err != nil || len(paths) == 0 {
		return err
	}
	args := []string{"--literal-pathspecs", "diff", "--name-only", "--no-renames", "-z", intent.Previous, intent.Target, "--"}
	changes, err := artifactGit(ctx, intent.Checkout, append(args, paths...)...)
	if err != nil {
		return err
	}
	for changed := range strings.SplitSeq(changes, "\x00") {
		if slices.Contains(paths, changed) {
			return errors.New("target changes the configured Git excludes path")
		}
	}
	return nil
}

// Record the directory entries traversed inside the checkout, including
// intermediate symlinks. Resolving the path first loses those entries.
func artifactExcludesCheckoutPaths(checkout, excludes string) ([]string, error) {
	separator := string(filepath.Separator)
	dir, remaining := separator, excludes
	var paths []string
	links := 0
	for remaining != "" {
		var part string
		part, remaining, _ = strings.Cut(remaining, separator)
		switch part {
		case "", ".":
			continue
		case "..":
			dir = filepath.Dir(dir)
			continue
		}
		entry := filepath.Join(dir, part)
		if relative, err := filepath.Rel(checkout, entry); err == nil && relative != "." &&
			relative != ".." && !strings.HasPrefix(relative, ".."+separator) {
			paths = append(paths, filepath.ToSlash(relative))
		}
		info, err := os.Lstat(entry)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			dir = entry
			continue
		}
		links++
		if links > 255 {
			return nil, errors.New("too many symlinks in configured Git excludes path")
		}
		link, err := os.Readlink(entry)
		if err != nil {
			return nil, err
		}
		if filepath.IsAbs(link) {
			dir = separator
		}
		remaining = link + separator + remaining
	}
	return paths, nil
}

func makeArtifactOutputDir(gitDir, attemptID, phase string) (string, error) {
	parent := filepath.Join(gitDir, "panewire-artifact-output")
	attempt := filepath.Join(parent, attemptID)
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
	output, err := a.artifactOutputDir(ctx, intent, "target")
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
	if !a.checkTrackedAfterHook(ctx, &r) {
		return r
	}
	if *intent.InstallRC != 0 {
		return a.rollbackInstall(ctx, intent, r)
	}
	if r.InstalledHead != intent.Target || !a.artifactStillAt(ctx, intent.Ref, intent.Target) {
		r.InstalledHead = a.head(ctx)
		r.State = "refused:unexpected_head"
		return r
	}
	r.Ancestors = artifactAncestors(ctx, a.spec.Dir, intent.Target)
	noticeCtx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
	defer cancel()
	r.Notice = artifactNotice(noticeCtx, a.spec.Dir, r.Artifact, intent.Previous, intent.Target)
	if ctx.Err() != nil {
		return r
	}
	if intent.InstallState == "installed" || intent.InstallState == "recovered" {
		success = intent.InstallState
	}
	r.State = success
	return a.publishCompletedArtifact(intent, r)
}

// The tracked index and worktree are both checked. A returned hook does
// not establish ownership of any tracked change.
func (a *nodeArtifact) checkTrackedAfterHook(ctx context.Context, r *artifactReport) bool {
	status, err := artifactGit(ctx, a.spec.Dir, "status", "--porcelain=v1", "-z", "--untracked-files=no", "--no-renames")
	if err != nil {
		return false
	}
	if status == "" {
		return true
	}
	for _, row := range strings.Split(status, "\x00") {
		if len(row) > 3 && len(r.ChangedPaths) < artifactChangedPathLimit {
			r.ChangedPaths = append(r.ChangedPaths, artifactChangedPath(row[3:]))
		}
	}
	if len(r.ChangedPaths) != 0 {
		r.State = artifactHeldTrackedChanged
	}
	return false
}

func (a *nodeArtifact) artifactStillAt(ctx context.Context, ref, head string) bool {
	branch, err := artifactGit(ctx, a.spec.Dir, "symbolic-ref", "-q", "HEAD")
	return err == nil && branch == ref && a.head(ctx) == head
}

func (a *nodeArtifact) rollbackInstall(ctx context.Context, intent artifactInstallIntent, r artifactReport) artifactReport {
	r.InstallRC = intent.InstallRC
	r.State = "rollback_failed"
	if !a.artifactStillAt(ctx, intent.Ref, r.InstalledHead) {
		return r
	}
	if !a.checkTrackedAfterHook(ctx, &r) {
		return r
	}
	output, err := a.artifactOutputDir(ctx, intent, "rollback")
	if err != nil {
		return r
	}
	intent.Phase = artifactRollbackStarted
	if !a.checkpoint(intent) {
		return r
	}
	if r.InstalledHead != intent.Previous {
		if collision, err := a.ignoredCheckoutCollision(ctx, intent.Target, intent.Previous); err != nil || collision {
			return r
		}
		if _, err := artifactGit(ctx, a.spec.Dir, "reset", "--keep", intent.Previous); err != nil {
			r.InstalledHead = a.head(ctx)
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
	return a.finishRollbackResult(ctx, intent, r)
}

func (a *nodeArtifact) finishRollbackResult(ctx context.Context, intent artifactInstallIntent, r artifactReport) artifactReport {
	r.InstallRC, r.RollbackRC = intent.InstallRC, intent.RollbackRC
	r.State = "rollback_failed"
	if !a.checkTrackedAfterHook(ctx, &r) {
		return r
	}
	if !a.artifactStillAt(ctx, intent.Ref, intent.Previous) {
		r.InstalledHead = a.head(ctx)
		return r
	}
	r.State = "rolled_back"
	return a.publishCompletedArtifact(intent, r)
}
