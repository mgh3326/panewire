package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	nodeCommandArtifactInstall = "artifact.install"
	artifactInstallCapability  = "artifact_install_v1"
	artifactProbeInterval      = 10 * time.Minute
	artifactGitTimeout         = 20 * time.Second
	artifactAncestorLimit      = 16
	artifactHeldTrackedChanged = "held:tracked_changed"
	artifactUnsupportedConfig  = "refused:unsupported_config"
	artifactConfigIncludeKeys  = `^(include\.path|includeif\..*\.path)$`
	artifactChangedPathLimit   = 8
)

var artifactHeadPattern = regexp.MustCompile(`^(?:[0-9a-f]{40}|[0-9a-f]{64})$`)

type artifactInstallArgs struct {
	Artifact string `json:"artifact"`
	Head     string `json:"head"`
}

type artifactReport struct {
	Artifact      string    `json:"artifact"`
	InstalledHead string    `json:"installed_head"`
	RemoteHead    string    `json:"remote_head"`
	State         string    `json:"state"`
	At            time.Time `json:"at"`
	Previous      string    `json:"previous,omitempty"`
	Ancestors     []string  `json:"ancestors,omitempty"`
	ChangedPaths  []string  `json:"changed_paths,omitempty"`
	Notice        string    `json:"notice,omitempty"`
	InstallRC     *int      `json:"install_rc,omitempty"`
	RollbackRC    *int      `json:"rollback_rc,omitempty"`
	AttemptedHead string    `json:"attempted_head,omitempty"`
}

func validArtifactReport(r artifactReport) bool {
	if !validNodeJobName(r.Artifact) || r.At.IsZero() || len(r.Notice) > 1024 || r.Notice != "" && !validLaneEventText(r.Notice) {
		return false
	}
	for _, head := range []string{r.InstalledHead, r.RemoteHead, r.Previous, r.AttemptedHead} {
		if head != "" && !artifactHeadPattern.MatchString(head) {
			return false
		}
	}
	if len(r.Ancestors) > artifactAncestorLimit {
		return false
	}
	for _, head := range r.Ancestors {
		if head == r.InstalledHead || !artifactHeadPattern.MatchString(head) {
			return false
		}
	}
	if len(r.ChangedPaths) > artifactChangedPathLimit || (r.State == artifactHeldTrackedChanged) != (len(r.ChangedPaths) != 0) {
		return false
	}
	for _, path := range r.ChangedPaths {
		if path == "" || path != artifactChangedPath(path) || strings.ContainsRune(path, 0) {
			return false
		}
	}
	switch r.State {
	case "installed", "recovered":
		return r.InstalledHead != "" && r.Previous != "" && r.Notice != ""
	case artifactHeldTrackedChanged, artifactUnsupportedConfig, "ready", "failed", "refused:dirty", "refused:branch", "refused:not_fast_forward", "refused:busy", "refused:undeclared", "refused:unexpected_head", "rolled_back", "rollback_failed", "current":
		return true
	}
	return false
}

func decodeArtifactReports(raw json.RawMessage) []artifactReport {
	var reports []artifactReport
	if json.Unmarshal(raw, &reports) != nil || len(reports) > 16 {
		return nil
	}
	return slices.DeleteFunc(reports, func(r artifactReport) bool { return !validArtifactReport(r) })
}

type nodeArtifact struct {
	now               func() time.Time
	spec              fleet.ArtifactInstall
	intentPath        string
	recoveryPending   bool
	pendingCheckpoint *artifactInstallIntent
	mu                sync.Mutex // Serializes Git probes and installs.
	reportMu          sync.Mutex
	report            artifactReport
	probedAt          time.Time
}

func (client *HubClient) initArtifacts(specs map[string]fleet.ArtifactInstall) {
	client.artifacts = make(map[string]*nodeArtifact, len(specs))
	stateDir := panewireStateDir()
	for name, spec := range specs {
		artifact := &nodeArtifact{now: client.nowUTC, spec: spec, report: artifactReport{Artifact: name}}
		if stateDir != "" {
			artifact.intentPath = artifactIntentPath(stateDir, name)
		}
		client.artifacts[name] = artifact
	}
}

func (client *HubClient) artifactReports() []artifactReport {
	var reports []artifactReport
	for _, name := range slices.Sorted(maps.Keys(client.artifacts)) {
		artifact := client.artifacts[name]
		artifact.reportMu.Lock()
		if !artifact.report.At.IsZero() {
			reports = append(reports, artifact.report)
		}
		artifact.reportMu.Unlock()
	}
	return reports
}

func (client *HubClient) runArtifactProbes(ctx context.Context) {
	if len(client.artifacts) == 0 {
		return
	}
	client.probeArtifacts(ctx)
	timer := time.NewTimer(artifactProbeInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			client.probeArtifacts(ctx)
			timer.Reset(artifactProbeInterval)
		}
	}
}

func (client *HubClient) probeArtifacts(ctx context.Context) {
	for name, artifact := range client.artifacts {
		if ctx.Err() != nil {
			return
		}
		if artifact.mu.TryLock() {
			if artifact.recoveryPending && artifact.recoverPending(ctx, name, client.nowUTC()) {
				artifact.mu.Unlock()
				continue
			}
			artifact.probe(ctx, client.nowUTC())
			artifact.mu.Unlock()
		}
	}
}

func (a *nodeArtifact) probe(ctx context.Context, now time.Time) {
	if !a.probedAt.IsZero() && now.Sub(a.probedAt) < artifactProbeInterval {
		return
	}
	a.probedAt = now
	if !a.isCheckout(ctx) {
		return
	}
	head := a.head(ctx)
	out, err := artifactGit(ctx, a.spec.Dir, "ls-remote", "--refs", "origin", a.spec.Ref)
	remote := ""
	fields := strings.Fields(out)
	if err == nil && len(fields) == 2 && fields[1] == a.spec.Ref && artifactHeadPattern.MatchString(fields[0]) {
		remote = fields[0]
	}
	a.reportMu.Lock()
	defer a.reportMu.Unlock()
	if a.report.InstalledHead != head || a.report.State == "" {
		a.report = artifactReport{Artifact: a.report.Artifact, InstalledHead: head, State: "ready", At: now}
	} else if a.report.State == "refused:dirty" || a.report.State == "refused:branch" {
		// A later probe opens another preflight after a checkout refusal.
		a.report.AttemptedHead = ""
		a.report.At = now
	}
	a.report.RemoteHead = remote
}

func (a *nodeArtifact) isCheckout(ctx context.Context) bool {
	root, err := artifactGit(ctx, a.spec.Dir, "rev-parse", "--show-toplevel")
	return err == nil && nodeSamePath(root, a.spec.Dir)
}

func (a *nodeArtifact) supportsInstallConfig(ctx context.Context) bool {
	checkout := nodeResolvedPath(a.spec.Dir)
	gitDir := filepath.Join(checkout, ".git")
	metadata, err := os.Lstat(gitDir)
	if err != nil || !metadata.IsDir() {
		return false
	}
	for _, option := range []string{"--absolute-git-dir", "--git-common-dir"} {
		actual, err := artifactGit(ctx, checkout, "rev-parse", "--path-format=absolute", option)
		if err != nil {
			return false
		}
		info, err := os.Stat(actual)
		if err != nil || !os.SameFile(info, metadata) {
			return false
		}
	}
	var exit *exec.ExitError
	worktreeConfig, err := artifactGit(ctx, checkout, "config", "--local", "--no-includes", "--type=bool", "--get", "extensions.worktreeConfig")
	if err != nil {
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return false
		}
	} else if worktreeConfig != "false" {
		return false
	}
	// A local include can source a tracked config file that changes at HEAD.
	_, err = artifactGit(ctx, checkout, "config", "--local", "--no-includes", "--name-only", "--get-regexp", artifactConfigIncludeKeys)
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return false
	}
	_, err = artifactGit(ctx, checkout, "config", "--get", "core.excludesFile")
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return false
	}
	// Keep Git's private excludes independent of the tracked worktree.
	// A symlink can reach a tracked hop even when its final target is outside.
	infoDir := filepath.Join(gitDir, "info")
	info, err := os.Lstat(infoDir)
	if !errors.Is(err, os.ErrNotExist) && (err != nil || !info.IsDir()) {
		return false
	}
	exclude, err := os.Lstat(filepath.Join(infoDir, "exclude"))
	if !errors.Is(err, os.ErrNotExist) && (err != nil || !exclude.Mode().IsRegular()) {
		return false
	}
	root, err := os.Stat(checkout)
	if err != nil || !artifactIncludesOutsideCheckout(ctx, checkout, root) {
		return false
	}
	configHome := os.Getenv("XDG_CONFIG_HOME")
	if configHome == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return false
		}
		configHome = home + string(filepath.Separator) + ".config"
	}
	// Joining a path containing ".." would discard components before we
	// could check them, even if Git would visit them through a symlink.
	if slices.Contains(strings.Split(configHome, string(filepath.Separator)), "..") {
		return false
	}
	if !filepath.IsAbs(configHome) {
		configHome = filepath.Join(checkout, configHome)
	}
	excludes := artifactSystemExcludesPath(filepath.Join(configHome, "git", "ignore"))
	return artifactExcludesOutsideWorktree(excludes, root)
}

// Ask Git to expand include paths and report their declaration origins.
// --no-includes limits the inspection to the top-level config files.
func artifactIncludesOutsideCheckout(ctx context.Context, checkout string, root os.FileInfo) bool {
	output, err := artifactGit(ctx, checkout, "config", "--no-includes", "--show-origin", "--null", "--type=path", "--get-regexp", artifactConfigIncludeKeys)
	if err != nil {
		var exit *exec.ExitError
		return errors.As(err, &exit) && exit.ExitCode() == 1
	}
	records := strings.Split(strings.TrimSuffix(output, "\x00"), "\x00")
	if len(records)%2 != 0 {
		return false
	}
	for i := 0; i < len(records); i += 2 {
		_, name, ok := strings.Cut(records[i+1], "\n")
		if !ok || name == "" {
			return false
		}
		if !filepath.IsAbs(name) {
			origin, ok := strings.CutPrefix(records[i], "file:")
			if !ok {
				return false
			}
			dir, _ := filepath.Split(origin)
			// Keep ".." components until realpath resolves any preceding symlink.
			name = dir + name
			if !filepath.IsAbs(name) {
				name = checkout + string(filepath.Separator) + name
			}
		}
		if !artifactIncludeOutsideCheckout(name, root) {
			return false
		}
	}
	return true
}

func artifactIncludeOutsideCheckout(name string, root os.FileInfo) bool {
	resolved, err := filepath.EvalSymlinks(name)
	if errors.Is(err, os.ErrNotExist) {
		// A target may create an absent include. Check the nearest existing
		// parent. A dangling symlink has no resolved location to validate.
		if _, err := os.Lstat(name); !errors.Is(err, os.ErrNotExist) {
			return false
		}
		dir, _ := filepath.Split(name)
		parent := strings.TrimRight(dir, string(filepath.Separator))
		if parent == "" {
			parent = string(filepath.Separator)
		}
		return parent != name && artifactIncludeOutsideCheckout(parent, root)
	}
	if err != nil {
		return false
	}
	for entry := resolved; ; entry = filepath.Dir(entry) {
		info, err := os.Stat(entry)
		if err != nil || os.SameFile(info, root) {
			return false
		}
		if filepath.Dir(entry) == entry {
			return true
		}
	}
}

// A stock macOS root service uses /var/root. Verify and expand only the
// standard system alias before checking the remaining path components.
func artifactSystemExcludesPath(name string) string {
	if rest, ok := strings.CutPrefix(name, "/var/"); runtime.GOOS == "darwin" && ok {
		if link, err := os.Readlink("/var"); err == nil && (link == "private/var" || link == "/private/var") {
			return "/private/var/" + rest
		}
	}
	return name
}

// Check parents first, so Lstat never follows a symlink in an ancestor. File
// identity detects the checkout even on a case-insensitive volume.
func artifactExcludesOutsideWorktree(name string, checkout os.FileInfo) bool {
	if parent := filepath.Dir(name); parent != name && !artifactExcludesOutsideWorktree(parent, checkout) {
		return false
	}
	info, err := os.Lstat(name)
	return errors.Is(err, os.ErrNotExist) || err == nil && info.Mode()&os.ModeSymlink == 0 && !os.SameFile(info, checkout)
}

func (a *nodeArtifact) head(ctx context.Context) string {
	head, err := artifactGit(ctx, a.spec.Dir, "rev-parse", "--verify", "HEAD")
	if err == nil && artifactHeadPattern.MatchString(head) {
		return head
	}
	return ""
}

func (client *HubClient) installArtifact(ctx context.Context, args artifactInstallArgs) artifactReport {
	r := artifactReport{Artifact: args.Artifact, AttemptedHead: args.Head, At: client.nowUTC(), State: "refused:undeclared"}
	a := client.artifacts[args.Artifact]
	if a == nil {
		return r
	}
	if !a.mu.TryLock() {
		r.State = "refused:busy"
		return r
	}
	defer a.mu.Unlock()
	if ctx.Err() != nil {
		r.State = "failed"
		return r
	}
	if !a.isCheckout(ctx) {
		r.State = "failed"
		return r
	}
	if !a.supportsInstallConfig(ctx) {
		r.InstalledHead = a.head(ctx)
		r.State = artifactUnsupportedConfig
		return r
	}
	if a.recoveryPending && a.recoverPending(context.WithoutCancel(ctx), args.Artifact, r.At) {
		r.State = "refused:busy"
		return r
	}
	a.reportMu.Lock()
	r.RemoteHead = a.report.RemoteHead
	previousReport := a.report
	a.reportMu.Unlock()
	if previousReport.AttemptedHead == args.Head {
		return previousReport
	}
	// Finish a rollback even if the connection disappears during post-install.
	ctx = context.WithoutCancel(ctx)
	r = a.install(ctx, args.Head, r)
	a.recoveryPending = a.hasArtifactIntent()
	r.At = client.nowUTC()
	if r.State == "refused:busy" {
		return r
	}
	if r.State == "current" && (previousReport.State == "installed" || previousReport.State == "recovered") && previousReport.InstalledHead == r.InstalledHead {
		return previousReport
	}
	a.reportMu.Lock()
	a.report = r
	a.reportMu.Unlock()
	slog.Info("artifact install", "artifact", r.Artifact, "state", r.State, "install_rc", r.InstallRC, "rollback_rc", r.RollbackRC)
	return r
}

func (a *nodeArtifact) install(ctx context.Context, target string, r artifactReport) artifactReport {
	r.State = "failed"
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
		return r
	}
	defer release()
	r.InstalledHead = a.head(ctx)
	if r.InstalledHead == "" {
		return r
	}
	if a.hasArtifactIntent() {
		a.recoveryPending = true
		r.State = "refused:busy"
		return r
	}
	status, err := artifactGit(ctx, a.spec.Dir, "status", "--porcelain", "--untracked-files=all")
	if err != nil {
		return r
	}
	if status != "" {
		r.State = "refused:dirty"
		return r
	}
	branch, err := artifactGit(ctx, a.spec.Dir, "symbolic-ref", "-q", "HEAD")
	if err != nil || branch != a.spec.Ref {
		r.State = "refused:branch"
		return r
	}
	if r.InstalledHead == target {
		r.State = "current"
		return r
	}
	if a.intentPath == "" {
		return r
	}
	if _, err = artifactGit(ctx, a.spec.Dir, "fetch", "--no-tags", "origin", a.spec.Ref); err != nil {
		return r
	}
	fetched, err := artifactGit(ctx, a.spec.Dir, "rev-parse", "--verify", "FETCH_HEAD")
	if err != nil || fetched != target {
		return r
	}
	if _, err = artifactGit(ctx, a.spec.Dir, "merge-base", "--is-ancestor", r.InstalledHead, target); err != nil {
		r.State = "refused:not_fast_forward"
		return r
	}
	collision, err := a.ignoredCheckoutCollision(ctx, r.InstalledHead, target)
	if err != nil {
		return r
	}
	if collision {
		r.State = "refused:dirty"
		return r
	}
	intent := artifactInstallIntent{Phase: artifactPrepared, Attempt: uuid.NewString(), Artifact: r.Artifact, Previous: r.InstalledHead, Target: target, Ref: branch, Checkout: nodeResolvedPath(a.spec.Dir)}
	for _, phase := range []string{"target", "rollback"} {
		if _, err := makeArtifactOutputDir(intent, phase); err != nil {
			slog.Warn("artifact output could not be provisioned", "artifact", r.Artifact, "error", err)
			return r
		}
	}
	if err := writeArtifactRecord(a.intentPath, intent); err != nil {
		slog.Warn("artifact install intent could not be saved", "artifact", r.Artifact, "error", err)
		return r
	}
	if _, err = artifactGit(ctx, a.spec.Dir, "merge", "--ff-only", "--no-overwrite-ignore", target); err != nil {
		r.InstalledHead = a.head(ctx)
		if r.InstalledHead == intent.Previous {
			clearArtifactIntent(a.intentPath)
		}
		return r
	}
	r.Previous = intent.Previous
	r.InstalledHead = target
	return a.finishInstall(ctx, intent, r, "installed")
}

func (a *nodeArtifact) ignoredCheckoutCollision(ctx context.Context, from, to string) (bool, error) {
	git := func(ctx context.Context, args ...string) ([]byte, error) {
		out, err := artifactGit(ctx, a.spec.Dir, args...)
		return []byte(out), err
	}
	return nodeIgnoredCheckoutCollision(ctx, git, a.spec.Dir, from, to)
}

func (a *nodeArtifact) postInstall(ctx context.Context, output string) int {
	ctx, cancel := context.WithTimeout(ctx, a.spec.Timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", a.spec.PostInstall)
	cmd.Dir = a.spec.Dir
	cmd.Env = append(os.Environ(), "PANEWIRE_ARTIFACT_OUTPUT_DIR="+output)
	nodeSetProcessGroup(cmd)
	if err := cmd.Run(); err != nil {
		var failure *exec.ExitError
		if errors.As(err, &failure) && ctx.Err() == nil {
			return failure.ExitCode()
		}
		return -1
	}
	return 0
}

type artifactGitOutput struct{ bytes.Buffer }

func (b *artifactGitOutput) Write(p []byte) (int, error) {
	const limit = 1 << 20
	if len(p) > limit-b.Len() {
		return 0, errors.New("artifact Git output exceeds limit")
	}
	return b.Buffer.Write(p)
}

func artifactAncestors(ctx context.Context, dir, head string) []string {
	out, err := artifactGit(ctx, dir, "rev-list", fmt.Sprintf("--max-count=%d", artifactAncestorLimit+1), head)
	heads := strings.Fields(out)
	if err != nil || len(heads) < 2 || heads[0] != head {
		return nil
	}
	return heads[1:]
}

func artifactGit(ctx context.Context, dir string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, artifactGitTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0")
	nodeSetProcessGroup(cmd)
	var output artifactGitOutput
	cmd.Stdout = &output
	cmd.WaitDelay = 100 * time.Millisecond
	err := cmd.Run()
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(output.String(), "\n"), nil
}

func artifactSections(file string) map[string]string {
	sections := map[string]string{}
	heading := ""
	for _, line := range strings.Split(file, "\n") {
		if title, ok := strings.CutPrefix(line, "## "); ok {
			heading = title
		}
		sections[heading] += line + "\n"
	}
	return sections
}

func artifactNotice(ctx context.Context, dir, name, previous, head string) string {
	files, _ := artifactGit(ctx, dir, "diff", "--no-renames", "--name-only", "-z", previous, head, "--")
	var changes, skills []string
	for _, file := range strings.Split(files, "\x00") {
		if path.Base(file) != "SKILL.md" {
			continue
		}
		skill := path.Base(path.Dir(file))
		before, _ := artifactGit(ctx, dir, "show", previous+":"+file)
		after, _ := artifactGit(ctx, dir, "show", head+":"+file)
		oldSections, newSections := artifactSections(before), artifactSections(after)
		var headings []string
		for title, section := range newSections {
			if title != "" && oldSections[title] != section {
				headings = append(headings, title)
			}
		}
		for title := range oldSections {
			if _, exists := newSections[title]; title != "" && !exists {
				headings = append(headings, title)
			}
		}
		slices.Sort(headings)
		change := skill
		if len(headings) > 0 {
			change += " (SKILL.md: " + strings.Join(headings, ", ") + ")"
		}
		changes = append(changes, change)
		skills = append(skills, skill)
	}
	subject, _ := artifactGit(ctx, dir, "show", "-s", "--format=%s", head)
	text := fmt.Sprintf("[%s] ROLLOUT %s..%s | changed: %s", name, utf8PrefixWithin(previous, 7), utf8PrefixWithin(head, 7), strings.Join(changes, "; "))
	if len(skills) > 0 {
		text += " | call Skill " + strings.Join(skills, ", ") + " again before its next use; the text you loaded is older"
	}
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, text+" | "+subject)
	return utf8PrefixWithin(text, 1024)
}
