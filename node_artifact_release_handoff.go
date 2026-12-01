package panewire

import (
	"bufio"
	"bytes"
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
	releaseHandoffAckFD      = 4
)

type releaseHandoff struct {
	Grant          ActivationPermit `json:"grant"`
	ReviewerCapped bool             `json:"reviewer_capped"`
}

func (client *HubClient) handleKnownRelease(ctx context.Context, store *releaseArtifactStore, intent releaseHostIntent, args releaseCommandArgs) releaseCommandResult {
	switch args.Action {
	case releaseCommandStatus:
		if intent.Phase == releaseStaged {
			return client.closeUnstartedRelease(store, intent.Grant)
		}
	case releaseCommandGrant:
		if intent.Phase == releaseStaged {
			return client.beginReleaseHandoff(ctx, store, intent)
		}
	case releaseCommandConfirm:
		health := store.readReleaseHealth(releaseHealthFile)
		expected := releaseServiceHealthRecord{Grant: intent.Grant, Version: args.Version, HealthID: args.HealthID}
		if health != nil && *health == expected {
			if err := writeArtifactRecord(filepath.Join(store.releaseDir(), releaseConfirmFile), expected); err != nil {
				return releaseWireResult(intent.Grant, "deferred", "node.release.deferred", "", 0, false)
			}
		}
	}
	result := client.releaseIntentResult(intent)
	if proof := store.readReleaseHealth(releaseHealthFile); proof != nil && proof.Grant == intent.Grant {
		result.Health = proof
	}
	return result
}

func (client *HubClient) releaseIntentResult(intent releaseHostIntent) releaseCommandResult {
	var kind, version string
	if n := len(intent.Events); n > 0 {
		kind = intent.Events[n-1].Kind
		switch kind {
		case "node.release.installed":
			version = intent.Grant.Order.Release
		case "node.release.rolled_back":
			version = intent.PreviousTag
		}
	}
	state := string(intent.Phase)
	if intent.Phase == releaseStaged {
		state = "prepared"
	}
	result := releaseWireResult(intent.Grant, state, kind, version, len(intent.Events), intent.Phase == releaseTerminal)
	for i, event := range intent.Events {
		if i == len(intent.Events)-1 {
			break
		}
		result.Events = append(result.Events, releaseWireResult(intent.Grant, state, event.Kind, "", i+1, false).Receipt)
	}
	return result
}

func (client *HubClient) beginReleaseHandoff(ctx context.Context, store *releaseArtifactStore, intent releaseHostIntent) releaseCommandResult {
	result := client.releaseIntentResult(intent)
	unlock, err := lockReleaseSpawnFence(store.releaseDir(), true)
	if err != nil {
		return releaseWireResult(intent.Grant, "deferred", "node.release.deferred", "", 0, false)
	}
	defer unlock()
	lock, unlockHost, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releaseHostLockFile))
	if err != nil {
		return result
	}
	defer unlockHost()
	if latest, err := store.hostIntent(); err != nil || latest == nil || latest.Grant != intent.Grant || latest.Phase != releaseStaged {
		return result
	}
	config, err := loadNodeReleaseEnrollment()
	if err != nil || config.Store != store.root || !slices.Equal(config.Services, intent.Services) {
		return result
	}
	reason, gateEvent := "release acceptance disabled", ""
	if config.Accept {
		census := client.releaseCensus(ctx, config, intent.ReviewWaitFrom)
		reason, gateEvent = census.gate(client.nowUTC())
	}
	if reason != "" || ctx.Err() != nil {
		supervisor := releaseSupervisor{store: store}
		if store.selectorState(intent) == releaseSelectorPrevious && supervisor.checkpoint(&intent, releaseTerminal, "node.release.deferred") == nil {
			return client.releaseIntentResult(intent)
		}
		return result
	}
	intent.Phase = releasePrepared
	if err := store.writeHostIntent(intent); err != nil {
		return result
	}
	if err := startReleaseSupervisor(ctx, config.Supervisor, lock, releaseHandoff{Grant: intent.Grant, ReviewerCapped: gateEvent == "node.release.reviewer_wait_elapsed"}); err != nil {
		return releaseWireResult(intent.Grant, "deferred", "node.release.deferred", "", 0, false)
	}
	if updated, err := store.hostIntent(); err == nil && updated != nil && updated.Grant == intent.Grant {
		return client.releaseIntentResult(*updated)
	}
	return result
}

func startReleaseSupervisor(ctx context.Context, binary string, held *os.File, handoff releaseHandoff) error {
	info, err := os.Lstat(binary)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0122 != 0100 {
		return errors.New("stable release supervisor is unavailable")
	}
	if selected, err := os.Executable(); err != nil {
		return err
	} else if running, err := os.Stat(selected); err != nil || os.SameFile(info, running) {
		return errors.New("release supervisor must be independent of the managed executable")
	}
	raw, err := json.Marshal(handoff)
	if err != nil {
		return err
	}
	ackReader, ackWriter, err := os.Pipe()
	if err != nil {
		return err
	}
	defer ackReader.Close()
	cmd := exec.Command(binary, releaseSupervisorCommand, "handoff")
	cmd.Stdin = bytes.NewReader(raw)
	cmd.ExtraFiles = []*os.File{held, ackWriter}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	err = cmd.Start()
	ackWriter.Close()
	if err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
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
			_ = superviseReleaseFromCLI(ctx, store, "recover", input)
			if sleepReleaseArtifact(ctx, 2*time.Second) != nil {
				break
			}
		}
		return ExitOK, true
	}
	return superviseReleaseFromCLI(ctx, store, args[1], input), true
}

func superviseReleaseFromCLI(ctx context.Context, store *releaseArtifactStore, mode string, input io.Reader) int {
	if mode == "handoff" {
		lock := os.NewFile(3, "release-activation-lock")
		defer lock.Close()
		expected, err := os.Lstat(filepath.Join(store.releaseDir(), releaseHostLockFile))
		actual, fdErr := lock.Stat()
		if err != nil || fdErr != nil || !os.SameFile(expected, actual) || !prepareArtifactHookLock() {
			return ExitConditionInvalid
		}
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
	if intent == nil || intent.Phase == releaseStaged || intent.Phase == releaseTerminal || intent.Phase == releaseRecoveryBlocked {
		return ExitOK
	}
	// Recovery owns the roster saved by the armed attempt. Only a new
	// handoff rechecks the current enrollment before arming.
	if !validReleaseServiceRoster(intent.Services) {
		return ExitFailure
	}
	// The durable close-ops marker remains in place when the runner exits.
	lockCtx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	unlock, err := lockReleaseCloseScopes(lockCtx, intent.Services)
	cancel()
	if err != nil {
		return ExitFailure
	}
	defer unlock()
	supervisor := releaseSupervisor{store: store, services: enrolledReleaseServices{store: store, runner: runReleaseManager}}
	var recheck func(*releaseHostIntent) releaseArmGate
	if mode == "handoff" {
		ack := os.NewFile(releaseHandoffAckFD, "release-activation-ack")
		defer ack.Close()
		if info, err := ack.Stat(); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
			return ExitConditionInvalid
		}
		syscall.CloseOnExec(releaseHandoffAckFD)
		raw, err := io.ReadAll(io.LimitReader(input, releaseConfigLimit+1))
		var handoff releaseHandoff
		if err != nil || len(raw) > releaseConfigLimit || !decodeNodeCommandStrict(raw, &handoff) || handoff.Grant != intent.Grant {
			return ExitConditionInvalid
		}
		recheck = func(i *releaseHostIntent) releaseArmGate {
			if i.Grant != handoff.Grant {
				return releaseArmUnavailable
			}
			current, err := loadNodeReleaseEnrollment()
			if err != nil {
				return releaseArmUnavailable
			}
			if !current.Accept {
				return releaseArmDisabled
			}
			if current.Store != store.root || !slices.Equal(current.Services, i.Services) {
				return releaseArmRosterChanged
			}
			if handoff.ReviewerCapped {
				i.Events = append(i.Events, releaseActivationEvent{Kind: "node.release.reviewer_wait_elapsed", At: store.now().UTC()})
			}
			return releaseArmEligible
		}
		supervisor.boundary = func(point string) error {
			if point == string(releaseArmed) {
				// The journal and host lock already fence admissions. A lost
				// ACK cannot undo or transfer this ownership.
				_, _ = fmt.Fprintln(ack, "armed")
				_ = ack.Close()
			}
			return nil
		}
	}
	if err := supervisor.runLocked(ctx, recheck); err != nil {
		return ExitFailure
	}
	return ExitOK
}
