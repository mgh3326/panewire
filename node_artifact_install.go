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
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	nodeCommandArtifactInstall = "artifact.install"
	artifactInstallCapability  = "artifact_install_v1"
	artifactProbeInterval      = 10 * time.Minute
	artifactGitTimeout         = 20 * time.Second
	artifactAncestorLimit      = 16
	artifactUnsupportedConfig  = "refused:unsupported_config"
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
	switch r.State {
	case "installed", "recovered":
		return r.InstalledHead != "" && r.Previous != "" && r.Notice != ""
	case artifactUnsupportedConfig, "ready", "failed", "refused:dirty", "refused:branch", "refused:not_fast_forward", "refused:busy", "refused:undeclared", "refused:unexpected_head", "rolled_back", "rollback_failed", "current":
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
	store             string
	recoveryPending   bool
	pendingCheckpoint *artifactInstallIntent
	hookLock          *os.File   // inherited by a hook until it and its children exit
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
			artifact.store = filepath.Join(stateDir, "artifacts", name)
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
	dir, head := a.directory(), a.installedHead()
	var out string
	var err error
	if head != "" {
		out, err = a.storeGit(ctx, "ls-remote", "--refs", "origin", a.spec.Ref)
	} else if a.legacyLayout() {
		head = a.legacyHead(ctx)
		out, err = artifactLegacyGit(ctx, dir, "ls-remote", "--refs", "origin", a.spec.Ref)
	} else {
		return
	}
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
	if (a.recoveryPending || a.hasArtifactIntent()) && a.recoverPending(context.WithoutCancel(ctx), args.Artifact, r.At) {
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
	if r.State == "refused:busy" || r.State == artifactUnsupportedConfig {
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

func (a *nodeArtifact) postInstall(ctx context.Context, output string) int {
	ctx, cancel := context.WithTimeout(ctx, a.spec.Timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", a.spec.PostInstall)
	if a.hookLock != nil {
		// The supervisor keeps the flock while the foreground hook runs.
		// Close the descriptor in the hook before it can start services.
		const supervise = `/bin/sh -c "$1" 3>&-
result=$?
exit "$result"`
		cmd = exec.CommandContext(ctx, "/bin/sh", "-c", supervise, "panewire-artifact-hook", a.spec.PostInstall)
		cmd.ExtraFiles = []*os.File{a.hookLock}
	}
	cmd.Dir = a.directory()
	cmd.Env = append(os.Environ(), "PANEWIRE_ARTIFACT_DIR="+a.directory(), "PANEWIRE_ARTIFACT_OUTPUT_DIR="+output)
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
	return artifactGitCommandOutput(newArtifactGitCommand(ctx, dir, args...))
}

func artifactGitCommandOutput(cmd *exec.Cmd) (string, error) {
	var output artifactGitOutput
	cmd.Stdout = &output
	cmd.WaitDelay = 100 * time.Millisecond
	err := cmd.Run()
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(output.String(), "\n"), nil
}

func newArtifactGitCommand(ctx context.Context, dir string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	// Preserve Git's global configuration and credential helpers. Do not
	// inherit Git's process-local environment for another repository.
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "GIT_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0")
	nodeSetProcessGroup(cmd)
	return cmd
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
