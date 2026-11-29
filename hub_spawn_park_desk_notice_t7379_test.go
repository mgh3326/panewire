package panewire

import (
	"path/filepath"
	"testing"
	"time"
)

// A --task=... inside another flag's value must not stand in for --task: the
// desk priority read has to use the real task id (hk 7379, PR #969 review).
func TestDeskNoticePriorityReadIgnoresTaskInsideAnotherFlagValue_t7379(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	priorityServer := newParkDeskPriorityServer(t, map[string]int{"466101": 1, "999": 0})
	client := priorityServer.client(t)
	t.Setenv("HANDOFFKEEP_URL", priorityServer.server.URL)
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "park-desk-test")
	h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
	task := claimParkRequest(t, h, 1, clock)
	if !parkNow(t, h, task, spawnParkBranchInUse) {
		t.Fatal("park refused")
	}
	parked := parkedTask(t, h, task.Request.RequestID)
	// The purpose value carries a forged --task ahead of the real one.
	parked.Request.Args = append([]string{"--purpose", "--task=999"}, parked.Request.Args...)
	notifyType, skip, outage := h.parkDeskNoticeType(t.Context(), parked)
	if notifyType != "blocked" || skip || outage {
		t.Fatalf("priority read gave type=%q skip=%v outage=%v, want blocked from task 466101", notifyType, skip, outage)
	}
	if got := priorityServer.readCount("999"); got != 0 {
		t.Fatalf("--task inside --purpose was read %d times, want none", got)
	}
	if got := priorityServer.readCount("466101"); got != 1 {
		t.Fatalf("real task read %d times, want one", got)
	}
}

// A missing or unparsable --task, or no handoffkeep client, is a permanent
// condition: the row is judged non-urgent on the first pass, not after the
// bounded failure count, and hk is never asked.
func TestDeskNoticePermanentPriorityConditionsJudgeAtOnce_t7379(t *testing.T) {
	cases := []struct {
		name      string
		noClient  bool
		withoutID bool
		taskArg   string
	}{
		{name: "task absent", withoutID: true},
		{name: "task unparsable", taskArg: "not-a-number"},
		{name: "no handoffkeep client", noClient: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
			priorityServer := newParkDeskPriorityServer(t, map[string]int{"466101": 1})
			var client *handoffkeepRelayClient
			if !tc.noClient {
				client = priorityServer.client(t)
			}
			t.Setenv("HANDOFFKEEP_URL", priorityServer.server.URL)
			t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "park-desk-test")
			h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
			task := claimParkRequest(t, h, 1, clock)
			if !parkNow(t, h, task, spawnParkBranchInUse) {
				t.Fatal("park refused")
			}
			parked := parkedTask(t, h, task.Request.RequestID)
			if tc.withoutID {
				parked.Request.Args = dropFlagPairForTest(parked.Request.Args, "--task")
			} else if tc.taskArg != "" {
				parked.Request.Args = replaceFlagValueForTest(parked.Request.Args, "--task", tc.taskArg)
			}
			notifyType, skip, outage := h.parkDeskNoticeType(t.Context(), parked)
			if notifyType != "info" || skip || outage {
				t.Fatalf("first pass gave type=%q skip=%v outage=%v, want info", notifyType, skip, outage)
			}
			if got := parkedTask(t, h, task.Request.RequestID).ParkPriority; got != 0 {
				t.Fatalf("stored park priority = %d, want 0", got)
			}
			if got := priorityServer.readCount("466101"); got != 0 {
				t.Fatalf("permanent condition read hk %d times, want none", got)
			}
		})
	}
}

func dropFlagPairForTest(args []string, flag string) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		if args[i] == flag {
			i++
			continue
		}
		out = append(out, args[i])
	}
	return out
}

func replaceFlagValueForTest(args []string, flag, value string) []string {
	out := append([]string(nil), args...)
	for i := 0; i+1 < len(out); i++ {
		if out[i] == flag {
			out[i+1] = value
		}
	}
	return out
}
