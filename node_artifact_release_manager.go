package panewire

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var errReleaseServiceProfile = errors.New("service does not match its release enrollment")

type releaseServiceManager string

const (
	releaseSystemd releaseServiceManager = "systemd"
	releaseLaunchd releaseServiceManager = "launchd"
)

var (
	releaseServiceLabel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.@-]{0,127}$`)
	releaseLaunchDomain = regexp.MustCompile(`^(?:gui/[1-9][0-9]{0,9}|system)$`)
)

type releaseServiceTarget struct {
	Manager releaseServiceManager `json:"manager"`
	Scope   string                `json:"scope"`
	Name    string                `json:"name"`
	Machine string                `json:"machine"`
	Jobs    string                `json:"jobs,omitempty"`
	Journal string                `json:"journal,omitempty"`
	Socket  string                `json:"socket,omitempty"`
}

func (t releaseServiceTarget) valid() bool {
	if !releaseServiceLabel.MatchString(t.Name) || !machineIDPattern.MatchString(t.Machine) {
		return false
	}
	switch t.Manager {
	case releaseSystemd:
		return (t.Scope == "user" || t.Scope == "system") && strings.HasSuffix(t.Name, ".service")
	case releaseLaunchd:
		return releaseLaunchDomain.MatchString(t.Scope)
	default:
		return false
	}
}

type releaseServiceProcess struct {
	PID        int    `json:"pid"`
	Generation string `json:"generation"`
	Ready      bool   `json:"ready"`
}

type releaseManagerRunner func(context.Context, string, ...string) ([]byte, error)

// releaseManagedService maps a local profile to bounded manager calls.
// Arguments come from the enrolled profile, never from the activation order.
type releaseManagedService struct {
	target   releaseServiceTarget
	selector string
	run      releaseManagerRunner
}

func (s releaseManagedService) process(ctx context.Context) (releaseServiceProcess, error) {
	if !s.target.valid() || !validNodeCommandPath(s.selector) {
		return releaseServiceProcess{}, errors.New("invalid release service target")
	}
	if s.target.Manager == releaseSystemd {
		out, err := s.run(ctx, "/usr/bin/systemctl", "--"+s.target.Scope, "show",
			"--property=Id,LoadState,ExecStart,MainPID,InvocationID,KillMode,OOMPolicy,TimeoutStopUSec,ActiveState,SubState", "--", s.target.Name)
		if err != nil {
			return releaseServiceProcess{}, err
		}
		return s.systemdProcess(string(out))
	}
	out, err := s.run(ctx, "/bin/launchctl", "print", s.target.Scope+"/"+s.target.Name)
	if err != nil {
		return releaseServiceProcess{}, err
	}
	return s.launchdProcess(string(out))
}

func (s releaseManagedService) restart(ctx context.Context) error {
	if _, err := s.process(ctx); err != nil {
		return err
	}
	if s.target.Manager == releaseSystemd {
		_, err := s.run(ctx, "/usr/bin/systemctl", "--"+s.target.Scope, "restart", "--", s.target.Name)
		return err
	}
	_, err := s.run(ctx, "/bin/launchctl", "kickstart", "-k", s.target.Scope+"/"+s.target.Name)
	return err
}

func (s releaseManagedService) systemdProcess(output string) (releaseServiceProcess, error) {
	properties := make(map[string]string)
	for line := range strings.SplitSeq(output, "\n") {
		key, value, ok := strings.Cut(line, "=")
		if ok {
			if _, repeated := properties[key]; repeated {
				return releaseServiceProcess{}, errors.New("ambiguous systemd service properties")
			}
			properties[key] = value
		}
	}
	// systemctl renders each ExecStart command as a brace-delimited record.
	// Refuse multi-command services and aliases.
	expected := "{ path=" + s.selector + " ;"
	if properties["LoadState"] != "loaded" || properties["Id"] == "" || properties["ExecStart"] == "" {
		return releaseServiceProcess{}, errors.New("systemd unit details unavailable")
	}
	if properties["Id"] != s.target.Name ||
		!strings.HasPrefix(properties["ExecStart"], expected) || strings.Count(properties["ExecStart"], "{ path=") != 1 ||
		properties["KillMode"] != "process" || properties["OOMPolicy"] != "continue" ||
		(properties["TimeoutStopUSec"] != "1min" && properties["TimeoutStopUSec"] != "60s") {
		return releaseServiceProcess{}, errReleaseServiceProfile
	}
	pid, err := strconv.Atoi(properties["MainPID"])
	if err != nil || pid < 0 || pid > 0 && properties["InvocationID"] == "" {
		return releaseServiceProcess{}, errors.New("systemd process identity unavailable")
	}
	return releaseServiceProcess{PID: pid, Generation: properties["InvocationID"],
		Ready: properties["ActiveState"] == "active" && properties["SubState"] == "running"}, nil
}

func (s releaseManagedService) launchdProcess(output string) (releaseServiceProcess, error) {
	lines := strings.Split(output, "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != s.target.Scope+"/"+s.target.Name+" = {" {
		return releaseServiceProcess{}, errReleaseServiceProfile
	}
	var program, pidText, properties, state string
	for _, line := range lines[1:] {
		if !strings.HasPrefix(line, "\t") || strings.HasPrefix(line, "\t\t") {
			continue
		}
		field, value, ok := strings.Cut(strings.TrimSpace(line), " = ")
		if !ok {
			continue
		}
		switch field {
		case "program":
			program = value
		case "pid":
			pidText = value
		case "properties":
			properties = value
		case "state":
			state = value
		}
	}
	if program != s.selector || !strings.Contains(properties, "abandon process group") {
		return releaseServiceProcess{}, errReleaseServiceProfile
	}
	if pidText == "" {
		return releaseServiceProcess{}, nil
	}
	pid, err := strconv.Atoi(pidText)
	if err != nil || pid <= 0 {
		return releaseServiceProcess{}, errors.New("launchd process identity unavailable")
	}
	return releaseServiceProcess{PID: pid, Ready: state == "running"}, nil
}

func runReleaseManager(ctx context.Context, binary string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 95*time.Second)
	defer cancel()
	out := &releaseLimitedBuffer{limit: 128 << 10}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = out, io.Discard, time.Second
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return out.buf, err
}
