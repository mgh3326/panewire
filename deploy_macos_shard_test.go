package panewire

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// macOSShardCount is the number of root-package shards deploy.yml runs on
// macOS (hk 11017: seven, not five).
const macOSShardCount = 7

// checkDeployMacOSShards verifies that deploy.yml configures macOS testing in
// parallel: a macos job for packages other than the root (plus race pins and
// platform checks) and a macos-shard matrix job running the root package
// across scripts/ci-test-shard.sh shards covering every top-level root test
// exactly once without running the root package whole again (hk 6197).
func checkDeployMacOSShards(raw []byte) error {
	var w struct {
		Jobs map[string]struct {
			RunsOn   string    `yaml:"runs-on"`
			Needs    needsList `yaml:"needs"`
			Strategy struct {
				Matrix map[string][]string `yaml:"matrix"`
			} `yaml:"strategy"`
			Steps []struct {
				Run string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &w); err != nil {
		return err
	}
	macos, ok := w.Jobs["macos"]
	if !ok {
		return errors.New("deploy.yml has no macos job")
	}
	if macos.RunsOn != "macos-26-intel" {
		return fmt.Errorf("macos job runs on %q, want macos-26-intel", macos.RunsOn)
	}
	packagesStep := false
	for _, step := range macos.Steps {
		if strings.Contains(step.Run, "go test ./...") {
			return fmt.Errorf("macos step runs the root package whole again: %q", step.Run)
		}
		if strings.Contains(step.Run, "grep -v -x") && strings.Contains(step.Run, "xargs go test") {
			packagesStep = true
		}
	}
	if !packagesStep {
		return errors.New("macos job has no step for the packages other than the root")
	}

	shardJob, ok := w.Jobs["macos-shard"]
	if !ok {
		return errors.New("deploy.yml has no macos-shard job")
	}
	if shardJob.RunsOn != "macos-26-intel" {
		return fmt.Errorf("macos-shard job runs on %q, want macos-26-intel", shardJob.RunsOn)
	}
	for _, step := range shardJob.Steps {
		if strings.Contains(step.Run, "go test ./...") {
			return fmt.Errorf("macos-shard step runs the root package whole again: %q", step.Run)
		}
	}
	specs := shardJob.Strategy.Matrix["shard"]
	if len(specs) == 0 {
		return errors.New("macos-shard job runs no scripts/ci-test-shard.sh shard")
	}
	hasShardRun := false
	for _, step := range shardJob.Steps {
		if strings.Contains(step.Run, "scripts/ci-test-shard.sh ${{ matrix.shard }}") {
			hasShardRun = true
		}
	}
	if !hasShardRun {
		return errors.New("macos-shard job does not run scripts/ci-test-shard.sh ${{ matrix.shard }}")
	}

	deployOk, ok := w.Jobs["deploy-ok"]
	if !ok {
		return errors.New("deploy.yml has no deploy-ok job")
	}
	if !slices.Contains(deployOk.Needs, "macos-shard") {
		return errors.New("deploy-ok job does not include macos-shard in needs")
	}
	hasShardResult := false
	for _, step := range deployOk.Steps {
		if strings.Contains(step.Run, "MACOS_SHARD_RESULT") {
			hasShardResult = true
			break
		}
	}
	if !hasShardResult {
		return errors.New("deploy-ok job does not evaluate MACOS_SHARD_RESULT")
	}

	if err := verifyShardSpecsCoverEveryRootTest(specs); err != nil {
		return err
	}
	if len(specs) != macOSShardCount {
		return fmt.Errorf("macos-shard runs %d shards, want %d", len(specs), macOSShardCount)
	}
	return nil
}

func verifyShardSpecsCoverEveryRootTest(specs []string) error {
	list, err := exec.Command("go", "test", "-list", ".", ".").Output()
	if err != nil {
		return fmt.Errorf("go test -list: %w", err)
	}
	var names []string
	for _, line := range strings.Split(string(list), "\n") {
		if line != "" && !strings.HasPrefix(line, "ok ") {
			names = append(names, line)
		}
	}
	if len(names) < 100 {
		return fmt.Errorf("suspiciously few tests listed: %d", len(names))
	}
	tmpDir, err := os.MkdirTemp("", "deploy-shard-test-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	namesFile := filepath.Join(tmpDir, "names")
	if err := os.WriteFile(namesFile, []byte(strings.Join(names, "\n")+"\n"), 0o600); err != nil {
		return err
	}
	ran := map[string][]string{}
	seen := map[string]bool{}
	for _, spec := range specs {
		if seen[spec] {
			return fmt.Errorf("shard %s listed twice", spec)
		}
		seen[spec] = true
		cmd := exec.Command("sh", "scripts/ci-test-shard.sh", spec)
		cmd.Env = append(os.Environ(), "PANEWIRE_SHARD_DRY_RUN=1", "PANEWIRE_SHARD_NAMES_FILE="+namesFile)
		out, err := cmd.Output()
		if err != nil {
			return fmt.Errorf("shard %s: %w", spec, err)
		}
		pattern, err := regexp.Compile(strings.TrimSpace(string(out)))
		if err != nil {
			return fmt.Errorf("shard %s pattern %q: %w", spec, string(out), err)
		}
		for _, name := range names {
			if pattern.MatchString(name) {
				ran[name] = append(ran[name], spec)
			}
		}
	}
	for _, name := range names {
		switch len(ran[name]) {
		case 1:
		case 0:
			return fmt.Errorf("root test %s runs in no shard (matrix %v)", name, specs)
		default:
			return fmt.Errorf("root test %s runs in multiple shards: %v", name, ran[name])
		}
	}
	return nil
}

// TestDeployMacOSShardsCoverEveryRootTest pins that the macOS jobs of deploy.yml
// run the root package across seven scripts/ci-test-shard.sh shards in
// parallel, and that those shards run every top-level test exactly once (hk 11017).
func TestDeployMacOSShardsCoverEveryRootTest(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployMacOSShards(raw); err != nil {
		t.Fatal(err)
	}
}

// TestDeployMacOSShardsDroppedShardMutantFails proves that dropping any shard
// from the macOS layout causes a failure because some root tests would not be run.
func TestDeployMacOSShardsDroppedShardMutantFails(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployMacOSShards(raw); err != nil {
		t.Fatalf("unmutated deploy.yml is invalid: %v", err)
	}
	mutant := strings.Replace(string(raw), ", '2/7'", "", 1)
	if mutant == string(raw) {
		t.Fatal("mutant did not apply")
	}
	var probe any
	if err := yaml.Unmarshal([]byte(mutant), &probe); err != nil {
		t.Fatalf("mutant is not valid YAML, so the coverage check is never reached: %v", err)
	}
	err = checkDeployMacOSShards([]byte(mutant))
	if err == nil {
		t.Fatal("dropping a root test shard went undetected")
	}
	if !strings.Contains(err.Error(), "runs in no shard") {
		t.Fatalf("dropping a shard failed for the wrong reason: %v", err)
	}
}

// TestDeployMacOSShardsFixedArgumentMutantFails proves that hardcoding a single
// shard argument instead of passing ${{ matrix.shard }} is rejected.
func TestDeployMacOSShardsFixedArgumentMutantFails(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployMacOSShards(raw); err != nil {
		t.Fatalf("unmutated deploy.yml is invalid: %v", err)
	}
	mutant := strings.Replace(string(raw), "scripts/ci-test-shard.sh ${{ matrix.shard }}", "scripts/ci-test-shard.sh 0/7", 1)
	if mutant == string(raw) {
		t.Fatal("mutant did not apply")
	}
	if err := checkDeployMacOSShards([]byte(mutant)); err == nil {
		t.Fatal("hardcoding a fixed shard argument went undetected")
	}
}

// TestDeployMacOSShardsDeployOkNeedsMutantFails proves that dropping macos-shard
// from deploy-ok's needs is rejected.
func TestDeployMacOSShardsDeployOkNeedsMutantFails(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployMacOSShards(raw); err != nil {
		t.Fatalf("unmutated deploy.yml is invalid: %v", err)
	}
	mutant := strings.Replace(string(raw), "macos-shard, ", "", 1)
	if mutant == string(raw) {
		t.Fatal("mutant did not apply")
	}
	if err := checkDeployMacOSShards([]byte(mutant)); err == nil {
		t.Fatal("dropping macos-shard from deploy-ok needs went undetected")
	}
}

// TestDeployMacOSShardsDeployOkScriptMutantFails proves that dropping MACOS_SHARD_RESULT
// evaluation from deploy-ok is rejected.
func TestDeployMacOSShardsDeployOkScriptMutantFails(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployMacOSShards(raw); err != nil {
		t.Fatalf("unmutated deploy.yml is invalid: %v", err)
	}
	mutant := strings.Replace(string(raw), "$MACOS_SHARD_RESULT", "", 1)
	if mutant == string(raw) {
		t.Fatal("mutant did not apply")
	}
	if err := checkDeployMacOSShards([]byte(mutant)); err == nil {
		t.Fatal("dropping MACOS_SHARD_RESULT from deploy-ok went undetected")
	}
}

// macOSJobTimeoutLimit is the most minutes a macOS job of deploy.yml may run
// before GitHub ends it (hk 10056). Without timeout-minutes GitHub applies its
// six hour default, so one stalled runner holds the repository's deploy queue.
const macOSJobTimeoutLimit = 60

// goTestTimeoutFlag matches a go test -timeout in either -timeout=15m or
// -timeout 15m form. The leading boundary keeps -timeout inside a longer flag
// or an assignment such as GOFLAGS=-timeout=15m from matching.
var goTestTimeoutFlag = regexp.MustCompile(`(?:^|\s)-timeout(?:=|\s+)(\S+)`)

// ciTestShardGoTestLimit is the largest go test -timeout on a test-running
// line of scripts/ci-test-shard.sh. The command line overrides GOFLAGS, so
// this is the limit the macos-shard job must outlast; a script whose go test
// lines set no -timeout is an error.
func ciTestShardGoTestLimit(script []byte) (time.Duration, error) {
	var limit time.Duration
	found := false
	for _, line := range strings.Split(string(script), "\n") {
		// A # opening a word starts a shell comment.
		if i := strings.IndexByte(line, '#'); i >= 0 && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t') {
			line = line[:i]
		}
		if !strings.Contains(line, "go test") || strings.Contains(line, "-list") {
			continue
		}
		match := goTestTimeoutFlag.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		timeout, err := time.ParseDuration(match[1])
		if err != nil {
			return 0, fmt.Errorf("scripts/ci-test-shard.sh go test -timeout %q: %w", match[1], err)
		}
		if !found || timeout > limit {
			limit, found = timeout, true
		}
	}
	if !found {
		return 0, errors.New("scripts/ci-test-shard.sh go test sets no -timeout")
	}
	return limit, nil
}

// checkDeployMacOSTimeouts verifies that every macOS job of deploy.yml sets a
// timeout-minutes of at most macOSJobTimeoutLimit, and that the macos-shard
// limit is longer than the go test -timeout the shard runs with — the larger
// of the -timeout on scripts/ci-test-shard.sh's go test line and a GOFLAGS
// -timeout — so go test ends a hung shard before the job does.
func checkDeployMacOSTimeouts(raw, script []byte) error {
	var w struct {
		Jobs map[string]struct {
			RunsOn         string `yaml:"runs-on"`
			TimeoutMinutes *int   `yaml:"timeout-minutes"`
			Steps          []struct {
				Env map[string]string `yaml:"env"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &w); err != nil {
		return err
	}
	macOSJobs := 0
	for name, job := range w.Jobs {
		if !strings.Contains(job.RunsOn, "macos") {
			continue
		}
		macOSJobs++
		if job.TimeoutMinutes == nil {
			return fmt.Errorf("macOS job %s has no timeout-minutes", name)
		}
		if *job.TimeoutMinutes > macOSJobTimeoutLimit {
			return fmt.Errorf("macOS job %s allows %d minutes, over %d", name, *job.TimeoutMinutes, macOSJobTimeoutLimit)
		}
	}
	if macOSJobs == 0 {
		return errors.New("deploy.yml has no macOS job")
	}

	shard := w.Jobs["macos-shard"]
	if shard.TimeoutMinutes == nil {
		return errors.New("macos-shard has no timeout-minutes")
	}
	limit, err := ciTestShardGoTestLimit(script)
	if err != nil {
		return err
	}
	for _, step := range shard.Steps {
		flags, ok := step.Env["GOFLAGS"]
		if !ok {
			continue
		}
		match := goTestTimeoutFlag.FindStringSubmatch(flags)
		if match == nil {
			continue
		}
		timeout, err := time.ParseDuration(match[1])
		if err != nil {
			return fmt.Errorf("macos-shard GOFLAGS go test -timeout %q: %w", match[1], err)
		}
		if timeout > limit {
			limit = timeout
		}
	}
	if time.Duration(*shard.TimeoutMinutes)*time.Minute <= limit {
		return fmt.Errorf("macos-shard allows %d minutes, not longer than its go test -timeout %s", *shard.TimeoutMinutes, limit)
	}
	return nil
}

// TestDeployMacOSTimeoutsAreSet pins that every macOS job of deploy.yml has a
// timeout-minutes no longer than 60, and that the shard limit outlasts the
// go test limit of scripts/ci-test-shard.sh (hk 10056, hk 10109).
func TestDeployMacOSTimeoutsAreSet(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	script, err := os.ReadFile("scripts/ci-test-shard.sh")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployMacOSTimeouts(raw, script); err != nil {
		t.Fatal(err)
	}
}

// TestDeployMacOSTimeoutsMutantsFail proves each limit is load bearing:
// removing either line, raising the macOS limit over 60, setting the shard
// limit no longer than its go test limit, or moving the go test -timeout of
// the shard script or GOFLAGS past the job limit turns the check RED.
func TestDeployMacOSTimeoutsMutantsFail(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/deploy.yml")
	if err != nil {
		t.Fatal(err)
	}
	script, err := os.ReadFile("scripts/ci-test-shard.sh")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeployMacOSTimeouts(raw, script); err != nil {
		t.Fatalf("unmutated deploy.yml is invalid: %v", err)
	}
	for _, tc := range []struct {
		name, old, new string
		script         bool
		wantErr        string
	}{
		{"macos timeout-minutes line removed", "    timeout-minutes: 60\n", "", false, ""},
		{"macos-shard timeout-minutes line removed", "    timeout-minutes: 30\n    strategy:\n", "    strategy:\n", false, ""},
		{"macos limit over 60", "timeout-minutes: 60\n", "timeout-minutes: 61\n", false, ""},
		{"shard limit equal to its go test limit", "timeout-minutes: 30\n    strategy:\n", "timeout-minutes: 15\n    strategy:\n", false, ""},
		{"GOFLAGS timeout over the job limit", "GOFLAGS: -timeout=15m", "GOFLAGS: -timeout=45m", false, ""},
		{"shard script timeout over the job limit", "-timeout 15m", "-timeout 40m", true, ""},
		{"shard script without -timeout", "-timeout 15m ", "", true, "no -timeout"},
	} {
		deploy, shardScript := raw, script
		if tc.script {
			shardScript = []byte(strings.Replace(string(script), tc.old, tc.new, 1))
			if string(shardScript) == string(script) {
				t.Fatalf("%s: mutant did not apply", tc.name)
			}
		} else {
			deploy = []byte(strings.Replace(string(raw), tc.old, tc.new, 1))
			if string(deploy) == string(raw) {
				t.Fatalf("%s: mutant did not apply", tc.name)
			}
		}
		err := checkDeployMacOSTimeouts(deploy, shardScript)
		if err == nil {
			t.Errorf("%s went undetected", tc.name)
		} else if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s failed for the wrong reason: %v", tc.name, err)
		}
	}
}

// deployMacOSStep is the part of a deploy.yml step the step-limit check reads.
type deployMacOSStep struct {
	Run             string `yaml:"run"`
	TimeoutMinutes  *int   `yaml:"timeout-minutes"`
	ContinueOnError bool   `yaml:"continue-on-error"`
}

// checkDeployMacOSStepLimits pins hk 11017 items 2 and 3. The macos job ends at
// 60 minutes and its packages step at 30; the macos-shard job ends at 30 and
// its shard step at 20. Both jobs print the runner load in a step that cannot
// fail the job, before their test step.
func checkDeployMacOSStepLimits(raw []byte) error {
	var w struct {
		Jobs map[string]struct {
			TimeoutMinutes *int              `yaml:"timeout-minutes"`
			Steps          []deployMacOSStep `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &w); err != nil {
		return err
	}
	macos, shard := w.Jobs["macos"], w.Jobs["macos-shard"]
	if macos.TimeoutMinutes == nil || *macos.TimeoutMinutes != 60 {
		return errors.New("macos job limit must be 60 minutes")
	}
	if shard.TimeoutMinutes == nil || *shard.TimeoutMinutes != 30 {
		return errors.New("macos-shard job limit must be 30 minutes")
	}
	for _, job := range []struct {
		name, testRun string
		steps         []deployMacOSStep
		limit         int
	}{
		{"macos", `go list ./... | grep -v -x "$(go list -m)" | xargs go test`, macos.Steps, 30},
		{"macos-shard", "scripts/ci-test-shard.sh ${{ matrix.shard }}", shard.Steps, 20},
	} {
		test := -1
		load := -1
		for i, step := range job.steps {
			if strings.TrimSpace(step.Run) == job.testRun {
				test = i
			}
			if strings.Contains(step.Run, "hw.memsize") && load < 0 {
				load = i
			}
		}
		if test < 0 {
			return fmt.Errorf("%s has no test step running %q", job.name, job.testRun)
		}
		if step := job.steps[test]; step.TimeoutMinutes == nil || *step.TimeoutMinutes != job.limit {
			return fmt.Errorf("%s test step must end at %d minutes", job.name, job.limit)
		}
		if load < 0 || load > test {
			return fmt.Errorf("%s records no runner load before its test step", job.name)
		}
		loadStep := job.steps[load]
		if !loadStep.ContinueOnError {
			return fmt.Errorf("%s runner load step can fail the job", job.name)
		}
		for _, want := range []string{"hw.ncpu", "df -h", "uptime"} {
			if !strings.Contains(loadStep.Run, want) {
				return fmt.Errorf("%s runner load step does not print %s", job.name, want)
			}
		}
	}
	return nil
}

// TestDeployMacOSStepLimitsAndRunnerLoad pins the step and job limits of a
// stalled macOS runner and the runner-load record before each test step (hk 11017).
// The load step runs before the test step: its output is the diagnosis of a
// stall, so it is only useful when it runs first.
func TestDeployMacOSStepLimitsAndRunnerLoad(t *testing.T) {
	if err := checkDeployMacOSStepLimits(readDeployWorkflow(t)); err != nil {
		t.Fatal(err)
	}
}

// TestDeployMacOSStepLimitsMutantsFail proves each limit, and the non-failing
// load record, is load bearing: removing or loosening any of them turns the
// check RED.
func TestDeployMacOSStepLimitsMutantsFail(t *testing.T) {
	raw := string(readDeployWorkflow(t))
	if err := checkDeployMacOSStepLimits([]byte(raw)); err != nil {
		t.Fatalf("unmutated deploy.yml is invalid: %v", err)
	}
	for _, tc := range []struct{ name, old, new string }{
		{"macos packages step limit removed", "        timeout-minutes: 30\n        run: go list", "        run: go list"},
		{"macos packages step limit over 30", "        timeout-minutes: 30\n        run: go list", "        timeout-minutes: 45\n        run: go list"},
		{"macos-shard job limit over 30", "    timeout-minutes: 30\n    strategy:\n", "    timeout-minutes: 40\n    strategy:\n"},
		{"shard step limit over 20", "        timeout-minutes: 20\n        run: scripts/ci-test-shard.sh", "        timeout-minutes: 25\n        run: scripts/ci-test-shard.sh"},
		{"shard step limit removed", "        timeout-minutes: 20\n        run: scripts/ci-test-shard.sh", "        run: scripts/ci-test-shard.sh"},
		{"runner load can fail the macos job", "        continue-on-error: true\n        run: |\n          echo \"cores", "        run: |\n          echo \"cores"},
		{"runner load missing from the macos job", "hw.memsize", "hw.membytes"},
	} {
		mutant := strings.Replace(raw, tc.old, tc.new, 1)
		if mutant == raw {
			t.Fatalf("%s: mutant did not apply", tc.name)
		}
		if err := checkDeployMacOSStepLimits([]byte(mutant)); err == nil {
			t.Errorf("%s went undetected", tc.name)
		}
	}
}
