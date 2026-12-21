package claude

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/quota"
)

const (
	cliTimeout    = 15 * time.Second
	cliOutputCap  = 1 << 20
	cliKillDelay  = time.Second
	cliTempPrefix = "panewire-claude-usage-"
)

// fetchCLI is the single CLI fallback: `claude -p /usage` in a fresh private
// directory, never the caller's repository. A failure to run is probe_error;
// an unrecognised panel is parse_error. A shareable probe also strips alternate
// Claude credentials from its environment and ignores user/project/local
// settings, so the stored login is the only credential it can use.
func (c Config) fetchCLI(ctx context.Context, shareable bool) (quota.Observation, error) {
	timeout := c.CLITimeout
	if timeout <= 0 {
		timeout = cliTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dir, err := os.MkdirTemp("", cliTempPrefix)
	if err != nil {
		return quota.Observation{}, quota.Fail(quota.ErrKindProbe, "usage CLI directory unavailable")
	}
	defer os.RemoveAll(dir)
	run := c.RunCLI
	if run == nil {
		run = func(ctx context.Context, binary, dir, configDir string) (string, error) {
			return runUsageCommand(ctx, binary, dir, configDir, shareable)
		}
	}
	binary := c.Binary
	if binary == "" {
		binary = "claude"
	}
	configDir := c.ConfigDir
	text, err := run(probeCtx, binary, dir, configDir)
	if err != nil {
		return quota.Observation{}, quota.Fail(quota.ErrKindProbe, "usage CLI unavailable")
	}
	return ParseUsageScreen(text, c.now())
}

// runUsageCommand runs the real claude binary. The environment is inherited
// (the CLI needs HOME and PATH) with CLAUDE_CONFIG_DIR set from the account
// selector; the token is not passed, and stderr is discarded. A shareable probe
// also drops alternate Claude auth/routing variables and passes --restricted,
// which ignores user, project and local settings, so an API key, OAuth env
// token or apiKeyHelper from settings cannot measure under another account.
func runUsageCommand(ctx context.Context, binary, dir, configDir string, shareable bool) (string, error) {
	path, err := exec.LookPath(binary)
	if err != nil {
		return "", fmt.Errorf("claude executable unavailable")
	}
	args := []string{"-p", "/usage", "--allowed-tools", ""}
	if shareable {
		args = append(args, "--restricted")
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Dir = dir
	if shareable {
		cmd.Env = cliProbeEnv(os.Environ(), configDir)
	} else {
		cmd.Env = os.Environ()
		if configDir != "" {
			cmd.Env = append(cmd.Env, "CLAUDE_CONFIG_DIR="+configDir)
		}
	}
	out := &boundedBuffer{}
	cmd.Stdout = out
	cmd.Stdin = nil
	cmd.WaitDelay = cliKillDelay
	killGroupOnCancel(cmd)
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("claude usage command failed")
	}
	return out.String(), nil
}

// cliProbeEnv is the shareable CLI's environment: every ANTHROPIC_* and
// CLAUDE_* auth/routing variable is removed, except the config-dir selectors
// that name the stored login. configDir overrides an inherited CLAUDE_CONFIG_DIR.
func cliProbeEnv(environ []string, configDir string) []string {
	env := make([]string, 0, len(environ)+1)
	for _, entry := range environ {
		key, _, _ := strings.Cut(entry, "=")
		switch {
		case key == "CLAUDE_CONFIG_DIR":
			if configDir == "" {
				env = append(env, entry)
			}
		case key == "CLAUDE_SECURESTORAGE_CONFIG_DIR":
			env = append(env, entry)
		case strings.HasPrefix(key, "ANTHROPIC_"), strings.HasPrefix(key, "CLAUDE_"):
			continue
		default:
			env = append(env, entry)
		}
	}
	if configDir != "" {
		env = append(env, "CLAUDE_CONFIG_DIR="+configDir)
	}
	return env
}

// boundedBuffer keeps at most cliOutputCap bytes and discards the rest.
type boundedBuffer struct{ buf bytes.Buffer }

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if left := cliOutputCap - b.buf.Len(); left > 0 {
		b.buf.Write(p[:min(len(p), left)])
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string { return b.buf.String() }
