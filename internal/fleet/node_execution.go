package fleet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"
)

type Execution struct {
	Receipt       ExecutionReceipt `json:"receipt"`
	RC            int              `json:"rc"`
	Stage         string           `json:"stage"`
	StageMS       map[string]int64 `json:"stage_ms"`
	Retryable     bool             `json:"retryable"`
	SuccessorLost bool             `json:"successor_lost,omitempty"`
	FailureClass  string           `json:"failure_class,omitempty"`
}

type hubSpawnEligibilityKey struct{}

// WithHubLaunchFaultSuccessorEligibility marks a node spawn whose hub has
// reserved the right to replace a cleaned launch fault with a successor.
func WithHubLaunchFaultSuccessorEligibility(ctx context.Context, eligible bool) context.Context {
	return context.WithValue(ctx, hubSpawnEligibilityKey{}, eligible)
}

func ErrorCode(err error) int {
	if err == nil {
		return 0
	}
	var exit *ExitError
	if errors.As(err, &exit) {
		return exit.Code
	}
	return exitFailure
}

// ExecuteNode is the node daemon's in-process launcher boundary. It shares the
// CLI engine and guards, while execution paths and session come from node config.
// expiresAt is the hub's request expiry when the frame carried one (hk 4747):
// the spawn writes it into its receipt so the pane sweep reads the real limit.
// checkoutMode is what the node prepared for the spawn's checkout spec (hk
// 5098); the job record carries it so a reader knows the absent paths are
// absent on purpose. Empty when the spawn names no spec.
// dir is where the pane opens (LaunchDir).
func ExecuteNode(ctx context.Context, dir LaunchDir, brief, workspace, session, checkoutMode string, expiresAt time.Time, args []string, out, errout io.Writer) Execution {
	result := Execution{Stage: "placement", StageMS: map[string]int64{}, Retryable: true}
	a, err := New(out, errout)
	if err != nil {
		result.RC = ErrorCode(err)
		fmt.Fprintln(errout, err)
		return result
	}
	a.HerdrSession = session
	if err = a.trust(); err != nil {
		result.RC = ErrorCode(err)
		fmt.Fprintln(errout, err)
		return result
	}
	s, err := parseSpawn(args)
	if err != nil {
		result.RC = ErrorCode(err)
		fmt.Fprintln(errout, err)
		return result
	}
	s = bindNodeSpawn(s, dir, brief, workspace)
	s.hubSuccessorEligible, _ = ctx.Value(hubSpawnEligibilityKey{}).(bool)
	s.checkoutMode = checkoutMode
	if !expiresAt.IsZero() {
		s.hubExpiresAt = expiresAt
	}
	a.ObserveStage = func(stage string, duration time.Duration) {
		if stage == "claim" {
			result.Retryable = false
		}
		result.Stage = CoarseSpawnStage(stage)
		result.StageMS[stage] += duration.Milliseconds()
	}
	a.ObserveReceipt = func(receipt ExecutionReceipt) { result.Receipt = receipt }
	a.ObserveRetryable = func(safe bool) { result.Retryable = safe }
	err = a.Spawn(ctx, s)
	result.RC = ErrorCode(err)
	result.SuccessorLost = a.hubSpawnLost
	var proof interface{ LaunchFailureClass() string }
	if errors.As(err, &proof) {
		result.FailureClass = proof.LaunchFailureClass()
	}
	if err != nil {
		fmt.Fprintln(errout, err)
		fmt.Fprintln(errout, "Fix:", spawnRefusalFix(err))
		// A refusal on a free limit teaches every host its end time (hk 5358).
		a.recordRefusedFreeLimit(ctx, s.Job, err)
	}
	return result
}

// ExecuteLifecycle gives node commands the same completion/escalation entry
// point as the CLI, without launching another panewire process.
func ExecuteLifecycle(ctx context.Context, jobsRoot string, args []string, out, errout io.Writer) error {
	a, err := New(out, errout)
	if err != nil {
		return err
	}
	return a.executeLifecycleAt(ctx, jobsRoot, args)
}

func (a *App) executeLifecycleAt(ctx context.Context, jobsRoot string, args []string) error {
	if !filepath.IsAbs(jobsRoot) {
		return fail(exitUsage, "node lifecycle requires an absolute jobs root")
	}
	a.Jobs = filepath.Clean(jobsRoot)
	return a.Run(ctx, args)
}

type ExecutionReceipt struct {
	Job     string `json:"job"`
	Host    string `json:"host"`
	Pane    string `json:"pane"`
	Profile string `json:"profile"`
	Model   string `json:"model"`
	Role    string `json:"role"`
	CWD     string `json:"cwd"`
	Label   string `json:"label"`
	// Pool and AccountKey are what the executing host placed the job on
	// (PlacementExecution): the hub records them so an exhausted pool can
	// find its live jobs (docs/quota-stop.md, "An exhausted pool").
	Pool       string `json:"pool,omitempty"`
	AccountKey string `json:"account_key,omitempty"`
	Kind       string `json:"kind"`
	// LaneUnregistered is true when the pane exists but hub lane registration
	// failed after its retry (receipt field lane_unregistered).
	LaneUnregistered bool `json:"lane_unregistered,omitempty"`
	// CheckoutMode is what the node prepared for a checkout spec — "sparse",
	// "full" or "branch" (hk 5098, hk 5118) — so the job record says whether
	// paths are absent on purpose or the checkout continues a branch. Empty
	// for a spawn that names no spec.
	CheckoutMode string `json:"checkout_mode,omitempty"`
}

// ExistingJob exposes only the durable job read needed before hub acceptance.
func (a *App) ExistingJob(ctx context.Context, id string) (map[string]any, bool, error) {
	store, err := a.jobStore()
	if err != nil {
		return nil, false, err
	}
	record, err := store.Get(ctx, id)
	if errors.Is(err, errJobNotFound) {
		return nil, false, nil
	}
	return record, err == nil, err
}

// ConfirmLadderTaskBinding verifies the task link and retries an inherited
// rebind when the node did not confirm it.
func (a *App) ConfirmLadderTaskBinding(ctx context.Context, task, parent, job, label string) error {
	status, err := a.TaskStatus(ctx, task)
	if err == nil && status.JobID == job {
		return nil
	}
	if err != nil {
		return err
	}
	if status.JobID != parent {
		return fmt.Errorf("task is bound to %q", status.JobID)
	}
	if a.LadderRebind != nil {
		err = a.LadderRebind(ctx, task, parent, job, label)
	} else {
		_, err = hkRebindTask(ctx, task, parent, job, label, "ladder step continues parent job "+parent)
	}
	if err != nil {
		return err
	}
	status, err = a.TaskStatus(ctx, task)
	if err != nil {
		return err
	}
	if status.JobID != job {
		return fmt.Errorf("task rebind was not confirmed")
	}
	return nil
}

func (a *App) CheckTrust() error {
	if a.EnforceTrust {
		return a.trust()
	}
	return nil
}

func bindNodeSpawn(s Spawn, dir LaunchDir, brief, workspace string) Spawn {
	s.CWD, s.Prompt, s.Host, s.Delegated = dir.Path, brief, "local", true
	s.launchDir = dir
	// A node-delivered spawn's marker is the --e6-arm the hub sent; the node
	// process environment never fills an empty one (hk 3518).
	s.e6ArmLocked = true
	if s.Workspace == "" {
		s.Workspace = workspace
	}
	return s
}
