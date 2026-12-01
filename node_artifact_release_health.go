package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	releaseHealthFile   = "health.json"
	releaseConfirmFile  = "confirmation.json"
	releaseObserveLimit = 12 * time.Second
)

var errReleaseRestartUnconfirmed = errors.New("release service restart outcome is unconfirmed")

type releaseServiceHealthRecord struct {
	Grant    ActivationPermit `json:"grant"`
	Version  string           `json:"version"`
	HealthID string           `json:"health_id"`
}

type enrolledReleaseServices struct {
	store  *releaseArtifactStore
	runner releaseManagerRunner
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

func (s enrolledReleaseServices) Observe(ctx context.Context, intent releaseHostIntent) (releaseRecoveryObservation, error) {
	ctx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	defer cancel()
	var proof releaseRecoveryObservation
	if len(intent.Services) == 0 || len(intent.Services) != len(intent.Baseline) {
		return proof, errors.New("release service set is incomplete")
	}
	version, expected := intent.PreviousTag, s.store.stagedPredecessorPath(intent)
	selector := filepath.Join(s.store.root, releaseHostSelector)
	target := s.store.selectorState(intent) == releaseSelectorTarget
	if target {
		version, expected = intent.Grant.Order.Release, filepath.Join(s.store.root, s.store.targetReleaseLink(intent))
		if err := verifyReleaseArtifactFile(expected, intent.Candidate); err != nil {
			if releaseExecutableObservation(err) == releaseExecutableInvalid {
				proof.Trial = releaseHealthFailed
			}
			return proof, nil
		}
	} else {
		// The original immutable path may still be selected. Verify its
		// bytes against the staged predecessor before accepting the inode.
		link, err := activeReleaseExecutable(s.store.root)
		if err != nil {
			return proof, err
		}
		expected = filepath.Join(s.store.root, link)
		digest, size, err := releaseExecutableDigest(ctx, expected)
		if err != nil {
			return proof, err
		}
		if digest != intent.Predecessor.Digest || size != intent.Predecessor.Size {
			proof.Rollback = releaseHealthFailed
			return proof, nil
		}
	}
	// Sample manager state across the full roster before a pending process
	// can authorize a restart. A later unit may still have a queued job.
	instances := make([]releaseServiceProcess, len(intent.Services))
	inactive := false
	for i, enrolled := range intent.Services {
		service := releaseManagedService{target: enrolled, selector: selector, run: s.runner}
		instance, err := service.process(ctx)
		if err != nil {
			return proof, err
		}
		inactive = inactive || instance.PID == 0
		instances[i] = instance
	}
	health := &proof.Rollback
	if target {
		health = &proof.Trial
	}
	if inactive {
		*health = releaseHealthInactive
		return proof, nil
	}
	for i, enrolled := range intent.Services {
		service := releaseManagedService{target: enrolled, selector: selector, run: s.runner}
		instance, err := releaseProcessGeneration(ctx, service, instances[i])
		if err != nil {
			return proof, err
		}
		baseline := intent.Baseline[i]
		if instance.PID == baseline.PID && instance.Generation == baseline.Generation {
			*health = releaseHealthPending
			return proof, nil
		}
		matches, err := releaseProcessMatches(ctx, service, instance.PID, expected)
		if err != nil {
			return proof, err
		}
		if !matches {
			*health = releaseHealthWrongExecutable
			return proof, nil
		}
		if !instance.Ready || !releaseLocalReadiness(ctx, enrolled.Socket, instance.PID) {
			return proof, nil
		}
		instances[i] = instance
	}
	raw, err := json.Marshal(instances)
	if err != nil {
		return proof, err
	}
	local := releaseServiceHealthRecord{
		Grant: intent.Grant, Version: version, HealthID: fmt.Sprintf("%x", sha256.Sum256(raw)),
	}
	result := releaseHealthLocal
	if existing := s.store.readReleaseHealth(releaseConfirmFile); existing != nil && *existing == local {
		result = releaseHealthConfirmed
	}
	if existing := s.store.readReleaseHealth(releaseHealthFile); existing == nil || *existing != local {
		if err := writeArtifactRecord(filepath.Join(s.store.releaseDir(), releaseHealthFile), local); err != nil {
			return proof, err
		}
	}
	*health = result
	return proof, nil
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

func (s enrolledReleaseServices) Restart(ctx context.Context, intent releaseHostIntent, _ bool) error {
	if len(intent.Services) == 0 || len(intent.Services) > releaseMaxServices {
		return errors.New("invalid release service count")
	}
	type managerCommand struct {
		binary string
		args   []string
	}
	commands := make([]managerCommand, 0, len(intent.Services))
	systemdUnits := make(map[string][]string)
	for _, target := range intent.Services {
		if !target.valid() {
			return errors.New("invalid release service target")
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
		// Command exit does not establish whether the manager finished or
		// handed work to related units. Reconcile via the next observation.
		return errors.Join(errReleaseRestartUnconfirmed, err)
	}
	return nil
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
