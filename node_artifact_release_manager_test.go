package panewire

import (
	"context"
	"errors"
	"testing"
)

func TestReleaseManagerMissingEnrollmentIsDefinitive(t *testing.T) {
	ipc := errors.New("manager IPC unavailable")
	unit := releaseServiceTarget{Manager: releaseSystemd, Scope: "user", Name: "fixture.service", Machine: "fixture-a"}
	label := releaseServiceTarget{Manager: releaseLaunchd, Scope: "gui/501", Name: "fixture", Machine: "fixture-a"}
	for _, tc := range []struct {
		name               string
		target             releaseServiceTarget
		stdout, diagnostic string
		err                error
		refuse             bool
	}{
		{name: "systemd_not_found_property", target: unit, stdout: "Id=fixture.service\nLoadState=not-found\nExecStart=\n", refuse: true},
		{name: "systemd_not_found_exit", target: unit, diagnostic: "Unit fixture.service could not be found.", err: ipc, refuse: true},
		{name: "launchd_missing_service", target: label, diagnostic: "Bad request.\nCould not find service \"fixture\" in domain for user gui: 501", err: ipc, refuse: true},
		{name: "launchd_missing_domain", target: label, diagnostic: "Could not find domain for", err: ipc},
		{name: "launchd_invalid_output", target: label, stdout: "unparsed output"},
		{name: "systemd_temporary_incomplete_output", target: unit, stdout: "LoadState=loading\n"},
		{name: "ipc_failure", target: unit, err: ipc},
		{name: "timeout", target: label, err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := releaseManagedService{target: tc.target, selector: "/fixture/current", run: func(context.Context, string, ...string) ([]byte, error) {
				err := tc.err
				if tc.diagnostic != "" {
					err = &releaseManagerCommandError{cause: err, diagnostic: tc.diagnostic}
				}
				return []byte(tc.stdout), err
			}}
			_, err := service.process(t.Context())
			if err == nil || errors.Is(err, errReleaseServiceProfile) != tc.refuse {
				t.Fatalf("classification = %v, definitive refusal wanted %t", err, tc.refuse)
			}
		})
	}
}
