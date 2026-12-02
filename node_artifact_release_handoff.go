package panewire

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/google/uuid"
)

const (
	releaseSupervisorCommand = "--internal-node-release-supervisor"
	// releaseHandoffLockFD and releaseHandoffAckFD are the supervisor's
	// inherited descriptors: the host lock, then the acknowledgement pipe.
	releaseHandoffLockFD = 3
	releaseHandoffAckFD  = 4
)

var errReleaseSupervisorUnavailable = errors.New("stable release supervisor is unavailable")

type releaseHandoff struct {
	Grant          ActivationPermit `json:"grant"`
	ReviewerCapped bool             `json:"reviewer_capped"`
}

// grantStagedRelease answers GRANT for a staged attempt. A node armed for
// activation starts the handoff; every other case settles the attempt as
// deferred, with the selector proven old, exactly as STATUS does.
func (client *HubClient) grantStagedRelease(ctx context.Context, store *releaseArtifactStore, intent releaseHostIntent) releaseCommandResult {
	if result, handled := client.beginReleaseHandoff(ctx, store, intent, nil); handled {
		return result
	}
	return client.closeUnstartedRelease(ctx, store, intent.Grant)
}

// beginReleaseHandoff runs the final fenced recheck and hands the host lock
// to a supervisor outside the daemon. It reports handled=false when this
// attempt must not arm, and the caller settles it as deferred. A test passes
// boundary to stop the daemon at a named point; production passes nil.
func (client *HubClient) beginReleaseHandoff(ctx context.Context, store *releaseArtifactStore, intent releaseHostIntent, boundary func(string)) (releaseCommandResult, bool) {
	pending := client.releaseIntentResult(intent)
	// waiting answers when no journal record can be reported: the hub asks again.
	waiting := releaseWireResult(intent.Grant, "preparing", "", "", 0, false)
	config, err := loadNodeReleaseEnrollment()
	if err != nil || !config.Accept || config.Store != store.root || !slices.Equal(config.Services, intent.Services) {
		return pending, false
	}
	// A launch in flight holds the shared side of the fence, and another
	// command may hold the host lock. GRANT repeats until both are free.
	unlockSpawn, err := lockReleaseSpawnFence(store.releaseDir(), true)
	if err != nil {
		return pending, true
	}
	defer unlockSpawn()
	lock, unlockHost, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releaseHostLockFile))
	if err != nil {
		return pending, true
	}
	defer unlockHost()
	latest, err := store.hostIntent()
	if err != nil || latest == nil || latest.Grant != intent.Grant {
		return pending, true
	}
	if latest.Phase != releaseStaged {
		return client.durableReleaseResult(store, *latest, waiting), true
	}
	intent = *latest
	census := client.releaseCensus(ctx, config, intent.ReviewWaitFrom)
	reason, gateEvent := census.gate(client.nowUTC())
	if reason != "" || ctx.Err() != nil || !store.selectorMatchesIncumbent(ctx, intent) {
		return pending, false
	}
	intent.Phase = releasePrepared
	intent.Until = store.now().UTC().Add(releaseSupervisorPrepareBudget)
	if err := store.writeHostIntent(intent); err != nil {
		return pending, true
	}
	if boundary != nil {
		boundary("prepared")
	}
	handoff := releaseHandoff{Grant: intent.Grant, ReviewerCapped: gateEvent == "node.release.reviewer_wait_elapsed"}
	err = startReleaseSupervisor(ctx, config.Supervisor, lock, handoff, boundary)
	if errors.Is(err, errReleaseSupervisorUnavailable) {
		// No supervisor exists and this process still owns the host lock, so
		// the attempt settles here with the selector proven old.
		supervisor := releaseSupervisor{store: store}
		step := releaseRecoveryStep{Phase: releaseTerminal, Action: releaseCancel, Event: "node.release.deferred"}
		if store.selectorState(intent) == releaseSelectorPrevious && supervisor.checkpoint(&intent, step) == nil {
			return client.durableReleaseResult(store, intent, waiting), true
		}
	}
	// Report only what the journal holds: a failed checkpoint leaves the
	// in-memory intent ahead of the disk, so it is never the source.
	if updated, err := store.hostIntent(); err == nil && updated != nil && updated.Grant == intent.Grant {
		return client.durableReleaseResult(store, *updated, waiting), true
	}
	return waiting, true
}

// durableReleaseResult reports an intent read back from the journal. A
// terminal record becomes a sealed receipt only once the release directory
// is durable, as a replay does: a rename that a reboot can still undo is
// never reported as settled.
func (client *HubClient) durableReleaseResult(store *releaseArtifactStore, intent releaseHostIntent, waiting releaseCommandResult) releaseCommandResult {
	if intent.Phase == releaseTerminal && syncArtifactDirectory(store.releaseDir()) != nil {
		return waiting
	}
	return client.releaseIntentResult(intent)
}

// startReleaseSupervisor starts the supervisor with the host lock and an
// acknowledgement pipe as its inherited descriptors 3 and 4. The supervisor
// acknowledges only after it holds the lock and has written the armed
// checkpoint, so a lost acknowledgement never transfers or undoes ownership.
func startReleaseSupervisor(ctx context.Context, binary string, held *os.File, handoff releaseHandoff, boundary func(string)) error {
	info, err := os.Lstat(binary)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0122 != 0100 {
		return errReleaseSupervisorUnavailable
	}
	if selected, err := os.Executable(); err != nil {
		return errReleaseSupervisorUnavailable
	} else if running, err := os.Stat(selected); err != nil || os.SameFile(info, running) {
		return errReleaseSupervisorUnavailable
	}
	raw, err := json.Marshal(handoff)
	if err != nil || len(raw) > 4096 {
		return errors.New("release handoff does not fit its pipe")
	}
	// The handoff is in the kernel's pipe buffer before the supervisor
	// starts, so it survives the daemon dying right after the start.
	handoffReader, handoffWriter, err := os.Pipe()
	if err != nil {
		return err
	}
	defer handoffReader.Close()
	_, err = handoffWriter.Write(raw)
	handoffWriter.Close()
	if err != nil {
		return err
	}
	ackReader, ackWriter, err := os.Pipe()
	if err != nil {
		return err
	}
	defer ackReader.Close()
	cmd := exec.Command(binary, releaseSupervisorCommand, "handoff")
	cmd.Stdin = handoffReader
	cmd.ExtraFiles = []*os.File{held, ackWriter}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	err = cmd.Start()
	ackWriter.Close()
	if err != nil {
		return errors.Join(errReleaseSupervisorUnavailable, err)
	}
	go func() { _ = cmd.Wait() }()
	if boundary != nil {
		boundary("handoff_started")
	}
	ack := make(chan string, 1)
	go func() {
		data, _ := bufio.NewReader(io.LimitReader(ackReader, 16)).ReadString('\n')
		ack <- data
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case data := <-ack:
		if data == "armed\n" {
			return nil
		}
		return errors.New("release handoff was not acknowledged")
	}
}

// releaseSupervisorSeams replace pieces of the supervisor process in tests.
// Production passes the zero value.
type releaseSupervisorSeams struct {
	services releaseServiceController
	boundary func(string) error
}

func runReleaseSupervisorCLI(args []string, input io.Reader) (int, bool) {
	if len(args) == 0 || args[0] != releaseSupervisorCommand {
		return 0, false
	}
	if len(args) != 2 || args[1] != "handoff" && args[1] != "recover" && args[1] != "watch" {
		return ExitUsage, true
	}
	cfg, err := loadNodeReleaseEnrollment()
	if err != nil || cfg.Store == "" {
		return ExitConditionInvalid, true
	}
	store := &releaseArtifactStore{root: cfg.Store, now: time.Now, newAttempt: uuid.NewString}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if args[1] == "watch" {
		for ctx.Err() == nil {
			_ = superviseReleaseFromCLI(ctx, store, "recover", input, releaseSupervisorSeams{})
			if sleepReleaseArtifact(ctx, 2*time.Second) != nil {
				break
			}
		}
		return ExitOK, true
	}
	return superviseReleaseFromCLI(ctx, store, args[1], input, releaseSupervisorSeams{}), true
}

func superviseReleaseFromCLI(ctx context.Context, store *releaseArtifactStore, mode string, input io.Reader, seams releaseSupervisorSeams) int {
	var ack *os.File
	if mode == "handoff" {
		lock := os.NewFile(releaseHandoffLockFD, "release-activation-lock")
		defer lock.Close()
		expected, err := os.Lstat(filepath.Join(store.releaseDir(), releaseHostLockFile))
		actual, fdErr := lock.Stat()
		if err != nil || fdErr != nil || !os.SameFile(expected, actual) || !prepareArtifactHookLock() {
			return ExitConditionInvalid
		}
		// Neither descriptor may reach a manager command this process runs.
		ack = os.NewFile(releaseHandoffAckFD, "release-activation-ack")
		defer ack.Close()
		if info, err := ack.Stat(); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
			return ExitConditionInvalid
		}
		syscall.CloseOnExec(releaseHandoffAckFD)
	} else {
		_, release, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releaseHostLockFile))
		if err != nil {
			return ExitFailure
		}
		defer release()
	}
	intent, err := store.hostIntent()
	if err != nil {
		return ExitFailure
	}
	if intent == nil || intent.Phase == releaseStaged || intent.Phase == releaseTerminal {
		return ExitOK
	}
	// Recovery owns the roster saved by the armed attempt. Only a new
	// handoff rechecks the current enrollment before arming.
	if !validReleaseServiceRoster(intent.Services) {
		return ExitFailure
	}
	supervisor := releaseSupervisor{
		store: store, services: seams.services, boundary: seams.boundary,
		// The durable close-ops marker remains in place when the runner
		// exits. The barrier is taken before the first action that may
		// disturb a service, and held through settlement.
		barrier: &releaseCloseBarrier{acquire: func(ctx context.Context) (func(), error) {
			return lockReleaseCloseScopes(ctx, intent.Services)
		}},
	}
	if supervisor.services == nil {
		supervisor.services = enrolledReleaseServices{store: store, runner: runReleaseManager}
	}
	if mode == "handoff" {
		raw, err := io.ReadAll(io.LimitReader(input, releaseConfigLimit+1))
		var handoff releaseHandoff
		if err != nil || len(raw) > releaseConfigLimit || !decodeNodeCommandStrict(raw, &handoff) ||
			handoff.Grant != intent.Grant || intent.Phase != releasePrepared {
			return ExitConditionInvalid
		}
		supervisor.arm = &releaseArm{reviewerCapped: handoff.ReviewerCapped, eligible: func(i releaseHostIntent) bool {
			current, err := loadNodeReleaseEnrollment()
			return err == nil && i.Grant == handoff.Grant && current.Accept && current.Store == store.root &&
				slices.Equal(current.Services, i.Services)
		}}
		inner := supervisor.boundary
		supervisor.boundary = func(point string) error {
			if point == string(releaseArmed) {
				// The journal and host lock already fence admissions. A lost
				// ACK cannot undo or transfer this ownership.
				_, _ = fmt.Fprintln(ack, "armed")
				_ = ack.Close()
			}
			if inner != nil {
				return inner(point)
			}
			return nil
		}
	}
	if err := supervisor.runLocked(ctx); err != nil {
		return ExitFailure
	}
	return ExitOK
}
