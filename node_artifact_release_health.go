package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	releaseObserveLimit = 12 * time.Second
	releaseHealthFile   = "health.json"
	releaseConfirmFile  = "confirmation.json"
)

// releaseServiceHealthRecord names one observed set of service processes for
// one grant. The hub confirms it by echoing it back, and the node accepts the
// confirmation only when it equals the node's own saved record.
type releaseServiceHealthRecord struct {
	Grant    ActivationPermit `json:"grant"`
	Version  string           `json:"version"`
	HealthID string           `json:"health_id"`
}

// releaseServiceProbes replaces the process probes in tests; the zero value
// uses the host's.
type releaseServiceProbes struct {
	matches func(ctx context.Context, service releaseManagedService, pid int, path string) (bool, error)
	ready   func(ctx context.Context, socket string, pid int) bool
}

type enrolledReleaseServices struct {
	store  *releaseArtifactStore
	runner releaseManagerRunner
	probes releaseServiceProbes
}

func releaseServiceBaseline(ctx context.Context, targets []releaseServiceTarget, selector string) ([]releaseServiceProcess, error) {
	ctx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	defer cancel()
	baseline := make([]releaseServiceProcess, 0, len(targets))
	for _, target := range targets {
		service := releaseManagedService{target: target, selector: selector, run: runReleaseManager}
		instance, err := service.process(ctx)
		if err == nil {
			instance, err = releaseProcessGeneration(ctx, service, instance)
		}
		if err != nil {
			return nil, err
		}
		if instance.PID <= 0 || !instance.Ready {
			return nil, errors.New("incumbent service identity unavailable")
		}
		matches, err := releaseProcessMatches(ctx, service, instance.PID, selector)
		if err != nil {
			return nil, err
		}
		if !matches || !releaseLocalReadiness(ctx, target.Socket, instance.PID) {
			return nil, errors.New("incumbent service identity unavailable")
		}
		baseline = append(baseline, instance)
	}
	return baseline, nil
}

// The local daemon's harmless unknown-op response proves that its command
// loop can answer. Peer credentials bind the reply to the exact service PID.
func releaseLocalReadiness(parent context.Context, socket string, pid int) bool {
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return false
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return false
	}
	peer, err := localPeerPID(conn)
	if err != nil || peer != pid {
		return false
	}
	if _, err := io.WriteString(conn, "{\"op\":\"node.release.readiness\",\"timeout_ms\":500}\n"); err != nil {
		return false
	}
	var response localResponse
	return json.NewDecoder(io.LimitReader(conn, 1024)).Decode(&response) == nil &&
		!response.OK && response.Code == ExitUsage && response.Error == localUnknownOperation
}

func releaseProcessGeneration(ctx context.Context, service releaseManagedService, process releaseServiceProcess) (releaseServiceProcess, error) {
	if process.PID <= 0 || process.Generation != "" {
		return process, nil
	}
	out, err := service.run(ctx, "/bin/ps", "-p", strconv.Itoa(process.PID), "-o", "lstart=")
	process.Generation = strings.TrimSpace(string(out))
	if err != nil || process.Generation == "" {
		return process, errors.New("process start identity unavailable")
	}
	return process, nil
}

func runningReleaseExecutable(ctx context.Context, path string) (bool, error) {
	expected, err := os.Lstat(path)
	if err != nil {
		return false, err
	}
	if !expected.Mode().IsRegular() || expected.Mode().Perm()&0100 == 0 {
		return false, nil
	}
	switch runtime.GOOS {
	case "linux":
		actual, err := os.Stat("/proc/self/exe")
		return err == nil && os.SameFile(expected, actual), err
	case "darwin":
		return darwinReleaseExecutableMatches(ctx, expected)
	default:
		return false, errors.New("running executable identity unavailable on this platform")
	}
}

func darwinReleaseExecutableMatches(ctx context.Context, expected os.FileInfo) (bool, error) {
	image, err := os.Executable()
	if err != nil {
		return false, err
	}
	canonical, err := darwinReleaseVnodePath(image)
	if err != nil || canonical == "" {
		canonical, _ = filepath.EvalSymlinks(image)
	}
	ctx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	defer cancel()
	out, err := runReleaseManager(ctx, "/usr/sbin/lsof", "-nP", "-a", "-p", strconv.Itoa(os.Getpid()), "-d", "txt", "-F", "fDin")
	if err != nil {
		return false, err
	}
	stat, ok := expected.Sys().(*syscall.Stat_t)
	if !ok {
		return false, errors.New("selected executable identity unavailable")
	}
	// Use the launch path only to locate the main text record. Its
	// device and inode come from the mapped vnode, not from the path.
	imageName := releaseLsofTextName(image)
	var canonicalName string
	if canonical != "" {
		canonicalName = releaseLsofTextName(canonical)
	}
	var device, inode string
	var observed, matches bool
	for line := range strings.SplitSeq(string(out), "\n") {
		switch {
		case strings.HasPrefix(line, "f"):
			device, inode = "", ""
		case strings.HasPrefix(line, "D"):
			device = strings.TrimPrefix(line, "D")
		case strings.HasPrefix(line, "i"):
			inode = strings.TrimPrefix(line, "i")
		case line == imageName || canonicalName != "" && line == canonicalName:
			dev, devErr := strconv.ParseUint(device, 0, 32)
			ino, inoErr := strconv.ParseUint(inode, 10, 64)
			if observed || devErr != nil || inoErr != nil {
				return false, errors.New("ambiguous running executable identity")
			}
			observed = true
			matches = dev == uint64(uint32(stat.Dev)) && ino == stat.Ino
		}
	}
	if !observed {
		return false, errors.New("running executable identity unavailable")
	}
	return matches, nil
}

// lsof renders name fields in the C locale forced by runReleaseManager.
func releaseLsofTextName(path string) string {
	const digits = "0123456789abcdef"
	var field strings.Builder
	field.Grow(len(path) + 1)
	field.WriteByte('n')
	for _, c := range []byte(path) {
		switch c {
		case '\\':
			field.WriteString("\\\\")
		case '\b':
			field.WriteString("\\b")
		case '\t':
			field.WriteString("\\t")
		case '\n':
			field.WriteString("\\n")
		case '\f':
			field.WriteString("\\f")
		case '\r':
			field.WriteString("\\r")
		default:
			switch {
			case c < ' ':
				field.WriteByte('^')
				field.WriteByte(c + '@')
			case c >= 0x7f:
				field.WriteString("\\x")
				field.WriteByte(digits[c>>4])
				field.WriteByte(digits[c&0xf])
			default:
				field.WriteByte(c)
			}
		}
	}
	return field.String()
}

// A false result with no error requires a successful identity observation.
func releaseProcessMatches(ctx context.Context, service releaseManagedService, pid int, path string) (bool, error) {
	expected, err := os.Stat(path)
	if err != nil {
		return false, err
	}
	if runtime.GOOS == "linux" {
		process, err := os.Stat(filepath.Join("/proc", strconv.Itoa(pid), "exe"))
		return err == nil && os.SameFile(expected, process), err
	}
	out, err := service.run(ctx, "/usr/sbin/lsof", "-a", "-p", strconv.Itoa(pid), "-d", "txt", "-Fn")
	if err != nil {
		return false, err
	}
	var observed bool
	var statErr error
	for line := range strings.SplitSeq(string(out), "\n") {
		if candidate, ok := strings.CutPrefix(line, "n"); ok {
			actual, err := os.Stat(candidate)
			if err != nil {
				statErr = err
				continue
			}
			if os.SameFile(expected, actual) {
				return true, nil
			}
			observed = true
		}
	}
	if statErr != nil {
		return false, statErr
	}
	if !observed {
		return false, errors.New("running executable identity unavailable")
	}
	return false, nil
}

func (s enrolledReleaseServices) processMatches(ctx context.Context, service releaseManagedService, pid int, path string) (bool, error) {
	if s.probes.matches != nil {
		return s.probes.matches(ctx, service, pid, path)
	}
	return releaseProcessMatches(ctx, service, pid, path)
}

func (s enrolledReleaseServices) processReady(ctx context.Context, socket string, pid int) bool {
	if s.probes.ready != nil {
		return s.probes.ready(ctx, socket, pid)
	}
	return releaseLocalReadiness(ctx, socket, pid)
}

// Observe is the one classifier of the enrolled roster. It judges the
// executable the selector chose (the target's when target is true, otherwise
// the predecessor's) and returns a typed value with no error to drop: every
// reading that is not proof is releaseHealthUnproven, which the recovery
// table bounds by the phase deadline. Only a settled manager that shows a
// missing, unreplaced or different process is releaseHealthStale, the one
// observation that may authorize a restart.
func (s enrolledReleaseServices) Observe(ctx context.Context, intent releaseHostIntent, target bool) releaseHealth {
	ctx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	defer cancel()
	if len(intent.Services) == 0 || len(intent.Services) != len(intent.Baseline) {
		return releaseHealthUnproven
	}
	version, expected := intent.PreviousTag, ""
	if target {
		version, expected = intent.Grant.Order.Release, filepath.Join(s.store.root, s.store.targetReleaseLink(intent))
		if verifyReleaseArtifactFile(expected, intent.Candidate) != nil {
			return releaseHealthUnproven
		}
	} else {
		// The original immutable path may still be selected. Verify its
		// bytes against the staged predecessor before accepting the inode.
		link, err := activeReleaseExecutable(s.store.root)
		if err != nil {
			return releaseHealthUnproven
		}
		expected = filepath.Join(s.store.root, link)
		digest, size, err := releaseExecutableDigest(ctx, expected)
		if err != nil || digest != intent.Predecessor.Digest || size != intent.Predecessor.Size {
			return releaseHealthUnproven
		}
	}
	// Sample the manager for the whole roster before any process can
	// authorize a restart: a queued job on one unit (including one that a
	// PartOf sibling's restart propagated), a missing unit, a changed profile
	// or a manager timeout on any unit leaves the roster unproven.
	selector := filepath.Join(s.store.root, releaseHostSelector)
	instances := make([]releaseServiceProcess, len(intent.Services))
	stale := false
	for i, enrolled := range intent.Services {
		service := releaseManagedService{target: enrolled, selector: selector, run: s.runner}
		instance, err := service.process(ctx)
		if err != nil {
			return releaseHealthUnproven
		}
		stale = stale || instance.PID == 0
		instances[i] = instance
	}
	if stale {
		return releaseHealthStale
	}
	unproven := false
	for i, enrolled := range intent.Services {
		service := releaseManagedService{target: enrolled, selector: selector, run: s.runner}
		instance, err := releaseProcessGeneration(ctx, service, instances[i])
		if err != nil {
			unproven = true
			continue
		}
		instances[i] = instance
		baseline := intent.Baseline[i]
		if instance.PID == baseline.PID && instance.Generation == baseline.Generation {
			stale = true
			continue
		}
		matches, err := s.processMatches(ctx, service, instance.PID, expected)
		switch {
		case err != nil:
			unproven = true
		case !matches:
			stale = true
		case !instance.Ready || !s.processReady(ctx, enrolled.Socket, instance.PID):
			unproven = true
		}
	}
	if stale {
		return releaseHealthStale
	}
	if unproven {
		return releaseHealthUnproven
	}
	raw, err := json.Marshal(instances)
	if err != nil {
		return releaseHealthUnproven
	}
	local := releaseServiceHealthRecord{
		Grant: intent.Grant, Version: version, HealthID: fmt.Sprintf("%x", sha256.Sum256(raw)),
	}
	if existing := s.store.readReleaseHealth(releaseHealthFile); existing == nil || *existing != local {
		if err := writeArtifactRecord(filepath.Join(s.store.releaseDir(), releaseHealthFile), local); err != nil {
			return releaseHealthUnproven
		}
	}
	if existing := s.store.readReleaseHealth(releaseConfirmFile); existing != nil && *existing == local {
		return releaseHealthConfirmed
	}
	return releaseHealthLocal
}

// Restart asks the managers to restart the whole enrolled roster, one command
// per launchd label and one per systemd scope so PartOf dependents restart
// together. A command's exit does not establish what the manager did, so a
// failure is only logged: the next Observe reconciles, and the supervisor
// journals the restart before calling this and never replays it.
func (s enrolledReleaseServices) Restart(ctx context.Context, intent releaseHostIntent) {
	type managerCommand struct {
		binary string
		args   []string
	}
	if len(intent.Services) == 0 || len(intent.Services) > releaseMaxServices {
		slog.Warn("release restart refused an invalid service count", "attempt", intent.Grant.Order.Attempt)
		return
	}
	commands := make([]managerCommand, 0, len(intent.Services))
	systemdUnits := make(map[string][]string)
	for _, target := range intent.Services {
		if !target.valid() {
			slog.Warn("release restart refused an invalid service target", "attempt", intent.Grant.Order.Attempt)
			return
		}
		if target.Manager == releaseSystemd {
			systemdUnits[target.Scope] = append(systemdUnits[target.Scope], target.Name)
		} else {
			commands = append(commands, managerCommand{"/bin/launchctl", []string{"kickstart", "-k", target.Scope + "/" + target.Name}})
		}
	}
	for _, scope := range []string{"system", "user"} {
		if units := systemdUnits[scope]; len(units) != 0 {
			commands = append(commands, managerCommand{"/usr/bin/systemctl", append([]string{"--" + scope, "restart", "--"}, units...)})
		}
	}
	// Observe validated the entire roster before the restart checkpoint.
	// Checking jobs again here could see work caused by a sibling unit's
	// PartOf relationship and skip a restart that has already been journaled.
	failures := make([]error, len(commands))
	var restarts sync.WaitGroup
	for i, command := range commands {
		restarts.Go(func() {
			_, failures[i] = s.runner(ctx, command.binary, command.args...)
		})
	}
	restarts.Wait()
	if err := errors.Join(failures...); err != nil {
		slog.Warn("release restart command did not report success", "attempt", intent.Grant.Order.Attempt, "error", err)
	}
}

func (s *releaseArtifactStore) readReleaseHealth(name string) *releaseServiceHealthRecord {
	dir, err := os.OpenRoot(s.releaseDir())
	if err != nil {
		return nil
	}
	defer dir.Close()
	var record releaseServiceHealthRecord
	ok, err := readPrivateReleaseRecord(dir, name, releaseConfigLimit, &record)
	if !ok || err != nil || !record.Grant.valid() || !releaseDigestPattern.MatchString(record.HealthID) {
		return nil
	}
	return &record
}
