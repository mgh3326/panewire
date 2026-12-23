package panewire

import (
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// checkReleaseTriggers pins the `on:` block of release.yml (docs/releasing.md):
// a push to main starts no run, a v* tag push publishes, and pull requests and
// manual dispatch keep their triggers. Any other trigger key is rejected, so
// neither a branch filter nor a second run trigger (create, workflow_run, ...)
// can come back through a new key.
func checkReleaseTriggers(raw []byte) error {
	var wf struct {
		On map[string]any `yaml:"on"`
	}
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		return err
	}
	for trigger := range wf.On {
		switch trigger {
		case "push", "pull_request", "workflow_dispatch":
		default:
			return fmt.Errorf("release.yml on: has unexpected trigger %q: %v", trigger, wf.On)
		}
	}
	push, ok := wf.On["push"].(map[string]any)
	if !ok {
		return fmt.Errorf("release.yml on: needs a push trigger with only tags: %v", wf.On)
	}
	if len(push) != 1 || !reflect.DeepEqual(push["tags"], []any{"v*"}) {
		return fmt.Errorf("release.yml push must be tags: ['v*'] only, got %v", push)
	}
	if _, ok := wf.On["pull_request"]; !ok {
		return fmt.Errorf("release.yml on: is missing pull_request")
	}
	dispatch, ok := wf.On["workflow_dispatch"].(map[string]any)
	if !ok {
		return fmt.Errorf("release.yml on: is missing workflow_dispatch")
	}
	inputs, _ := dispatch["inputs"].(map[string]any)
	publish, _ := inputs["publish"].(map[string]any)
	if publish["type"] != "boolean" {
		return fmt.Errorf("release.yml workflow_dispatch needs the boolean publish input: %v", inputs)
	}
	return nil
}

// TestReleaseWorkflowTriggers pins that a push to main starts no release run:
// the on: block has the v* tag push, pull_request and workflow_dispatch only.
func TestReleaseWorkflowTriggers(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkReleaseTriggers(raw); err != nil {
		t.Fatal(err)
	}
}

// TestReleaseTriggersMutantsFail proves checkReleaseTriggers is load-bearing:
// putting the main branch filter back, or removing the v* tag trigger, is
// rejected.
func TestReleaseTriggersMutantsFail(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkReleaseTriggers(raw); err != nil {
		t.Fatalf("unmutated release.yml is invalid: %v", err)
	}
	for _, tc := range []struct {
		name   string
		target string
		repl   string
	}{
		{
			name:   "branches main put back on push",
			target: "    tags: ['v*']\n",
			repl:   "    tags: ['v*']\n    branches: [main]\n",
		},
		{
			name:   "tag trigger removed",
			target: "    tags: ['v*']\n",
			repl:   "",
		},
		{
			name:   "create trigger added",
			target: "  pull_request:\n",
			repl:   "  create:\n  pull_request:\n",
		},
		{
			name:   "workflow_run trigger added",
			target: "  pull_request:\n",
			repl:   "  workflow_run:\n    workflows: [CI]\n  pull_request:\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !strings.Contains(string(raw), tc.target) {
				t.Fatalf("mutation target not found; the mutant would prove nothing")
			}
			mutant := strings.Replace(string(raw), tc.target, tc.repl, 1)
			if err := checkReleaseTriggers([]byte(mutant)); err == nil {
				t.Fatal("mutant accepted")
			}
		})
	}
}
