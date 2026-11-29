package fleet

import (
	"context"
	"testing"
)

// hk 7328: --wait and --wait-timeout are retired. spawn and work refuse them at
// flag parsing with exit 2, before any hk read or hub call, and the exit codes
// that only the wait ever returned are gone; spawn status keeps the rest.

func TestRetiredWaitFlagsRefusedAtParse(t *testing.T) {
	base := []string{"-c", "/r", "-p", "brief", "-w", "ws", "-l", "lab", "--t", "T1"}
	for _, arg := range []string{"--wait", "-wait", "--wait=true", "--wait-timeout", "--wait-timeout=5m", "-wait-timeout=5m"} {
		_, err := parseSpawn(append(append([]string{}, base...), arg))
		if ErrorCode(err) != exitUsage || err == nil || err.Error() != retiredWaitRule {
			t.Fatalf("%s: code=%d err=%v, want exit %d with the retired-flag rule", arg, ErrorCode(err), err, exitUsage)
		}
	}
}

func TestRetiredWaitFlagScanStopsAtDoubleDash(t *testing.T) {
	for _, args := range [][]string{{"--", "--wait"}, {"wait"}, {"-p", "brief", "--expires", "1h"}} {
		if err := refuseRetiredWaitFlags(args); err != nil {
			t.Fatalf("%q: %v", args, err)
		}
	}
}

func TestRetiredWaitFlagRefusedByWorkBeforeTheTaskRead(t *testing.T) {
	// The zero App has no hk client: a refusal that waited for the task read
	// would fail with another code, not the usage refusal.
	_, err := (&App{}).workPreset(context.Background(), []string{"42", "--wait"})
	if ErrorCode(err) != exitUsage || err == nil || err.Error() != retiredWaitRule {
		t.Fatalf("code=%d err=%v, want exit %d with the retired-flag rule", ErrorCode(err), err, exitUsage)
	}
}

func TestSpawnStatusExitByState(t *testing.T) {
	for _, tc := range []struct {
		state string
		rc    int
		want  int
	}{
		{"succeeded", 0, 0},
		{"landed", 0, 0},
		{"refused", 77, 77},
		{"failed", 81, 81},
		{"given_up", 0, exitWaitLost},
		{"cancelled", 0, exitWaitLost},
		{"deadline_exceeded", 0, exitStateConflict},
		{"parked", 0, exitWaitParked},
		{"accepted", 0, exitWaitTimeout},
		{"some_future_state", 0, exitWaitTimeout},
	} {
		if got := spawnStatusExit(SpawnStatusRecord{State: tc.state, RC: tc.rc}); got != tc.want {
			t.Fatalf("state %s rc %d: exit %d, want %d", tc.state, tc.rc, got, tc.want)
		}
	}
}

func TestRetiredWaitFlagRefusedByRunBeforeTheTrustGate(t *testing.T) {
	// With the trust gate enforced and a non-canonical HOME, the gate would
	// refuse first with the config code; the retired flag must win with usage.
	a := testApp(t)
	a.Runner = &fakeRunner{}
	a.EnforceTrust = true
	for _, args := range [][]string{{"spawn", "-c", "/r", "--wait"}, {"work", "42", "--wait-timeout", "5m"}} {
		err := a.Run(context.Background(), args)
		if ErrorCode(err) != exitUsage || err == nil || err.Error() != retiredWaitRule {
			t.Fatalf("%v: code=%d err=%v, want exit %d with the retired-flag rule", args, ErrorCode(err), err, exitUsage)
		}
	}
}
