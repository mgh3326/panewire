package panewire

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/google/uuid"
)

func (a *nodeArtifact) directory() string {
	return filepath.Clean(a.spec.Dir)
}

func (a *nodeArtifact) version(head string) string {
	return filepath.Join(a.store, "versions", head)
}

func (a *nodeArtifact) installedHead() string {
	return a.artifactHeadAt(a.directory())
}

func (a *nodeArtifact) artifactHeadAt(path string) string {
	head := a.artifactLinkHeadAt(path)
	if head == "" {
		return ""
	}
	info, err := os.Lstat(a.version(head))
	if err != nil || !info.IsDir() {
		return ""
	}
	return head
}

func (a *nodeArtifact) artifactLinkHeadAt(path string) string {
	link, err := os.Readlink(path)
	if err != nil || a.store == "" {
		return ""
	}
	head := filepath.Base(link)
	if !artifactHeadPattern.MatchString(head) || link != a.version(head) {
		return ""
	}
	return head
}

func (a *nodeArtifact) legacyLayout() bool {
	info, err := os.Lstat(a.directory())
	if err != nil || !info.IsDir() {
		return false
	}
	info, err = os.Lstat(filepath.Join(a.directory(), ".git"))
	return err == nil && info.IsDir()
}

func artifactLegacyGit(ctx context.Context, dir string, args ...string) (string, error) {
	options := []string{"--git-dir=" + filepath.Join(dir, ".git"), "--work-tree=" + dir, "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null"}
	return artifactGit(ctx, dir, append(options, args...)...)
}

func (a *nodeArtifact) rawLegacyOrigin(ctx context.Context) (string, error) {
	values, err := artifactLegacyGit(ctx, a.directory(), "config", "--includes", "--null", "--get-all", "remote.origin.url")
	if err != nil {
		return "", err
	}
	urls := strings.Split(strings.TrimSuffix(values, "\x00"), "\x00")
	if len(urls) == 1 {
		return urls[0], nil
	}
	// Select the raw URL with the installed Git's URL ordering and reset
	// semantics. The private config keeps unused URLs out of process args.
	tmp := filepath.Join(a.store, "tmp")
	if err := makePrivateArtifactDir(tmp); err != nil {
		return "", err
	}
	scratch := filepath.Join(tmp, uuid.NewString())
	if err := os.Mkdir(scratch, 0700); err != nil {
		return "", err
	}
	defer os.RemoveAll(scratch)
	config := filepath.Join(scratch, "config")
	var content strings.Builder
	content.WriteString("[remote \"panewire-origin\"]\n")
	escape := strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n", "\t", "\\t", "\b", "\\b")
	for _, url := range urls {
		content.WriteString("\turl = \"")
		content.WriteString(escape.Replace(url))
		content.WriteString("\"\n")
	}
	if err := os.WriteFile(config, []byte(content.String()), 0600); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
	defer cancel()
	cmd := artifactScratchGit(ctx, scratch, nil, "ls-remote", "--get-url", "panewire-origin")
	cmd.Env = append(cmd.Env, "GIT_CONFIG_GLOBAL="+config, "GIT_CEILING_DIRECTORIES="+tmp)
	return artifactGitCommandOutput(cmd)
}

func (a *nodeArtifact) legacyHead(ctx context.Context) string {
	head, err := artifactLegacyGit(ctx, a.directory(), "rev-parse", "--verify", "HEAD")
	if err != nil || !artifactHeadPattern.MatchString(head) {
		return ""
	}
	return head
}

func (a *nodeArtifact) storeGit(ctx context.Context, args ...string) (string, error) {
	return artifactGit(ctx, a.store, a.storeGitArgs(args...)...)
}

func (a *nodeArtifact) storeGitArgs(args ...string) []string {
	return append([]string{"--git-dir=" + filepath.Join(a.store, "repo.git"), "-c", "core.hooksPath=/dev/null"}, args...)
}

func (a *nodeArtifact) prepareStore(ctx context.Context, origin, head string) error {
	repo := filepath.Join(a.store, "repo.git")
	entry, err := os.Lstat(repo)
	if err != nil && !errors.Is(err, os.ErrNotExist) || err == nil && !entry.IsDir() {
		return errors.New("unsafe artifact Git directory")
	}
	if errors.Is(err, os.ErrNotExist) {
		tmp := filepath.Join(a.store, "tmp")
		if err := makePrivateArtifactDir(tmp); err != nil {
			return err
		}
		// The export cleanup also reclaims abandoned attempt directories.
		staging := filepath.Join(tmp, uuid.NewString())
		if err := os.Mkdir(staging, 0700); err != nil {
			return err
		}
		defer os.RemoveAll(staging)
		if err := a.initArtifactRepo(ctx, staging, head); err != nil {
			return err
		}
		if err := os.Rename(staging, repo); err != nil {
			return err
		}
		if err := errors.Join(syncArtifactDirectory(a.store), syncArtifactDirectory(tmp)); err != nil {
			return err
		}
	} else if _, err := a.storeGit(ctx, "rev-parse", "--is-bare-repository"); err != nil {
		// Complete initialization interrupted before the staged publish was
		// introduced. The store lock excludes another adoption attempt.
		if err := a.initArtifactRepo(ctx, repo, head); err != nil {
			return err
		}
	}
	// A failed adoption can be retried against the current legacy origin.
	if _, err := a.storeGit(ctx, "config", "--local", "remote.origin.url", origin); err != nil {
		return err
	}
	info := filepath.Join(repo, "info")
	if err := os.MkdirAll(info, 0700); err != nil {
		return err
	}
	// Private attributes override export rules in commits. The installation
	// uses the complete tree and does not substitute file contents.
	return replaceFileAtomically(filepath.Join(info, "attributes"), ".attributes-*", []byte("* -export-ignore -export-subst\n"), 0600)
}

func (a *nodeArtifact) initArtifactRepo(ctx context.Context, repo, head string) error {
	format := "sha1"
	if len(head) == 64 {
		format = "sha256"
	}
	_, err := artifactGit(ctx, a.store, "init", "--bare", "--template=", "--object-format="+format, repo)
	return err
}

func (a *nodeArtifact) artifactLock() (func(), error) {
	if a.legacyLayout() && !statePathsOutsideCheckout(a.directory(), a.store, a.intentPath) {
		return nil, errors.New("artifact lock must live outside the legacy checkout")
	}
	file, release, err := tryArtifactStoreLock(filepath.Join(a.store, "install.lock"))
	if err != nil {
		return nil, err
	}
	a.hookLock = file
	return func() {
		a.hookLock = nil
		release()
	}, nil
}

func (a *nodeArtifact) install(ctx context.Context, target string, r artifactReport) artifactReport {
	r.State = "failed"
	dir := a.directory()
	legacy := a.legacyLayout()
	r.InstalledHead = a.installedHead()
	if !legacy && r.InstalledHead == "" {
		r.State = artifactUnsupportedConfig
		return r
	}
	if legacy {
		r.InstalledHead = a.legacyHead(ctx)
	}
	if r.InstalledHead == "" {
		return r
	}
	if r.InstalledHead == target {
		r.State = "current"
		return r
	}
	if a.store == "" || a.intentPath == "" {
		return r
	}
	if legacy && !statePathsOutsideCheckout(dir, a.store, a.intentPath) {
		r.State = artifactUnsupportedConfig
		return r
	}
	if err := makePrivateArtifactDir(a.store); err != nil {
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
	if err := a.reclaimArtifactExports(); err != nil {
		return r
	}
	if a.hasArtifactIntent() {
		r.State = "refused:busy"
		return r
	}
	previous := r.InstalledHead
	intent := artifactInstallIntent{Phase: artifactPrepared, Attempt: uuid.NewString(), Artifact: r.Artifact, Previous: previous, Target: target, Ref: a.spec.Ref, Checkout: dir}
	if legacy {
		releaseLegacy, state := a.prepareArtifactAdoption(ctx, intent)
		if state != "" {
			r.State = state
			return r
		}
		defer releaseLegacy()
	} else if a.installedHead() != previous {
		r.State = "refused:unexpected_head"
		return r
	}
	from := previous
	if legacy {
		from = ""
	}
	if err := a.preflightArtifactSwitch(from, target); err != nil {
		var deferred *artifactSwitchDeferral
		if errors.As(err, &deferred) {
			r.State = "refused:busy"
		}
		return r
	}
	if _, err := a.storeGit(ctx, "fetch", "--no-tags", "origin", a.spec.Ref); err != nil {
		return r
	}
	fetched, err := a.storeGit(ctx, "rev-parse", "--verify", "FETCH_HEAD")
	if err != nil || fetched != target {
		return r
	}
	if _, err := a.storeGit(ctx, "merge-base", "--is-ancestor", previous, target); err != nil {
		r.State = "refused:not_fast_forward"
		return r
	}
	if legacy && !a.adoptArtifact(ctx, intent) {
		return r
	}
	if err := a.exportArtifactVersion(ctx, target, intent.Attempt); err != nil {
		slog.Warn("artifact export failed", "artifact", r.Artifact, "error", err)
		return r
	}
	for _, phase := range []string{"target", "rollback"} {
		if _, err := a.makeArtifactOutputDir(intent, phase); err != nil {
			return r
		}
	}
	if !a.checkpoint(intent) {
		return r
	}
	if err := a.switchArtifactVersion(intent, previous, target); err != nil {
		r.InstalledHead = a.installedHead()
		var deferred *artifactSwitchDeferral
		if errors.As(err, &deferred) {
			a.cleanDeferredArtifactInstall(intent, r)
			r.State = "refused:busy"
		}
		return r
	}
	r.Previous, r.InstalledHead = previous, target
	return a.finishInstall(ctx, intent, r, "installed")
}

func (a *nodeArtifact) removeEmptyArtifactAttempt(intent artifactInstallIntent) error {
	attempt := filepath.Join(a.store, "attempts", intent.Attempt)
	var errs []error
	for _, path := range []string{filepath.Join(attempt, "target"), filepath.Join(attempt, "rollback"), attempt} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	attempts := filepath.Join(a.store, "attempts")
	if err := syncArtifactDirectory(attempts); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (a *nodeArtifact) cleanDeferredArtifactInstall(intent artifactInstallIntent, r artifactReport) {
	// No hook ran. Remove only this attempt's empty output directories.
	if err := a.removeEmptyArtifactAttempt(intent); err != nil {
		slog.Warn("deferred artifact output cleanup failed", "artifact", r.Artifact, "error", err)
		return
	}
	completed := a.completedArtifactReport(r.Artifact, r.InstalledHead)
	if err := a.retainArtifactVersions(r.InstalledHead, completed.retainedPredecessor()); err != nil {
		slog.Warn("deferred artifact export retention failed", "artifact", r.Artifact, "error", err)
	}
	clearArtifactIntent(a.intentPath)
}

func (a *nodeArtifact) prepareArtifactAdoption(ctx context.Context, intent artifactInstallIntent) (func(), string) {
	dir := a.directory()
	// Honor the checkout writer's existing lock without creating an extra
	// entry alongside D. All artifact writers share the private store lock.
	state := filepath.Dir(filepath.Dir(a.store))
	sharedPath, err := nodeCheckoutWriterLockPath(state, dir)
	if err != nil {
		return nil, "failed"
	}
	shared, err := tryNodeGitOpLock(sharedPath)
	if errors.Is(err, errNodeGitOpBusy) {
		return nil, "refused:busy"
	}
	if err != nil {
		return nil, "failed"
	}
	lock, err := nodeGitOpLockPath(dir)
	if err != nil {
		shared()
		return nil, "failed"
	}
	legacy, err := tryExistingNodeGitOpLock(lock)
	if err != nil {
		shared()
		if errors.Is(err, errNodeGitOpBusy) {
			return nil, "refused:busy"
		}
		return nil, "failed"
	}
	release := func() { legacy(); shared() }
	if state := a.checkArtifactAdoption(ctx, intent); state != "" {
		release()
		return nil, state
	}
	return release, ""
}

func (a *nodeArtifact) checkArtifactAdoption(ctx context.Context, intent artifactInstallIntent) string {
	dir := a.directory()
	if !a.legacyLayout() || a.legacyHead(ctx) != intent.Previous {
		return "refused:unexpected_head"
	}
	branch, err := artifactLegacyGit(ctx, dir, "symbolic-ref", "-q", "HEAD")
	if err != nil || branch != a.spec.Ref {
		return "refused:branch"
	}
	worktrees, err := os.ReadDir(filepath.Join(dir, ".git", "worktrees"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "failed"
	}
	if len(worktrees) != 0 {
		return artifactUnsupportedConfig
	}
	// The private repo uses global transport settings. Silently dropping
	// checkout-local settings can turn a working origin into a terminal
	// fetch failure, or change how credentials and TLS are handled.
	const localTransport = `^(core\.sshcommand|ssh\.variant|credential\..*|http\..*|url\..*\.insteadof|remote\.origin\.(proxy|proxyauthmethod|uploadpack|serveroption))$`
	_, err = artifactLegacyGit(ctx, dir, "config", "--local", "--includes", "--name-only", "--get-regexp", localTransport)
	if err == nil {
		return artifactUnsupportedConfig
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return "failed"
	}
	clean, err := artifactLegacyClean(ctx, dir, intent.Previous, filepath.Join(a.store, "tmp"))
	if err != nil {
		return "failed"
	}
	if !clean {
		return "refused:dirty"
	}
	// Ask Git for the same effective URL used by the legacy probe, including
	// URL resets and rewrites scoped to the legacy Git directory.
	origin, err := artifactLegacyGit(ctx, dir, "ls-remote", "--get-url", "origin")
	if err != nil || origin == "" {
		return "failed"
	}
	if !filepath.IsAbs(origin) && !strings.Contains(origin, ":") {
		origin = filepath.Join(dir, origin)
	}
	raw, err := a.rawLegacyOrigin(ctx)
	if err != nil || raw == "" {
		return artifactUnsupportedConfig
	}
	// Keeping the configured URL preserves conditional transport settings
	// and lets Git apply global rewrites once per request.
	if err := a.prepareStore(ctx, raw, intent.Previous); err != nil {
		return "failed"
	}
	storeOrigin, err := a.storeGit(ctx, "ls-remote", "--get-url", "origin")
	if err == nil && storeOrigin == origin {
		return ""
	}
	// A relative origin or checkout-specific rewrite may need the resolved
	// URL. Verify it in the store's configuration before fetching.
	if _, err := a.storeGit(ctx, "config", "--local", "remote.origin.url", origin); err != nil {
		return "failed"
	}
	storeOrigin, err = a.storeGit(ctx, "ls-remote", "--get-url", "origin")
	if err != nil || storeOrigin != origin {
		return artifactUnsupportedConfig
	}
	return ""
}

func (a *nodeArtifact) adoptArtifact(ctx context.Context, intent artifactInstallIntent) bool {
	if err := a.exportArtifactVersion(ctx, intent.Previous, intent.Attempt); err != nil {
		return false
	}
	intent.Phase = artifactAdopting
	intent.Legacy = a.directory() + ".legacy-" + intent.Attempt
	if _, err := os.Lstat(intent.Legacy); !errors.Is(err, os.ErrNotExist) || !a.legacyLayout() || !a.checkpoint(intent) {
		return false
	}
	if err := os.Rename(a.directory(), intent.Legacy); err != nil {
		return false
	}
	if err := a.switchArtifactVersion(intent, "", intent.Previous); err != nil {
		return false
	}
	clearArtifactIntent(a.intentPath)
	return !a.hasArtifactIntent()
}

func (a *nodeArtifact) switchArtifactVersion(intent artifactInstallIntent, from, to string) error {
	dir := a.directory()
	if from == "" {
		if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
			return errors.New("artifact adoption path is occupied")
		}
	} else if a.installedHead() != from {
		return errors.New("artifact link changed before switch")
	}
	version := a.version(to)
	if info, err := os.Lstat(version); err != nil || !info.IsDir() {
		return errors.New("artifact switch target does not exist")
	}
	return a.publishArtifactLink(dir+".panewire-"+intent.Attempt, dir, from, to)
}

func replaceArtifactLink(tmp, dir, version string) error {
	if err := os.Symlink(version, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, dir); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncArtifactDirectory(filepath.Dir(dir))
}

func (a *nodeArtifact) cleanArtifactSwitch(intent artifactInstallIntent) {
	tmp := a.directory() + ".panewire-" + intent.Attempt
	if link, err := os.Readlink(tmp); err == nil && (link == a.version(intent.Previous) || link == a.version(intent.Target)) {
		_ = os.Remove(tmp)
	}
}

func (a *nodeArtifact) retainArtifactVersions(current, previous string) error {
	dir := filepath.Join(a.store, "versions")
	versions, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var older []os.FileInfo
	displaced := a.displacedArtifactHead()
	for _, entry := range versions {
		name := entry.Name()
		if !entry.IsDir() || !artifactHeadPattern.MatchString(name) || name == current || name == previous {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		older = append(older, info)
	}
	slices.SortStableFunc(older, func(a, b os.FileInfo) int {
		return b.ModTime().Compare(a.ModTime())
	})
	for _, info := range older[min(2, len(older)):] {
		if info.Name() == displaced {
			continue
		}
		if err := removeArtifactVersion(filepath.Join(dir, info.Name())); err != nil {
			return err
		}
	}
	return syncArtifactDirectory(dir)
}
