package panewire

import (
	"io"
	"testing"
)

func TestQuotaStopWeeklyDevinReplacementExcludesCatalogPool(t *testing.T) {
	for _, tc := range []struct {
		name, profile, want string
	}{
		{"free rung", "devin-swe21", "devin"},
		{"paid rung", "devin-ds41", "devin-paid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQuotaReplaceFixtureLogged(t, "reviewer", "mwr-44-p1", nil, io.Discard, tc.profile)
			f.jobs.records[f.job]["pool"] = "devin"
			f.stopPool = "devin"
			f.stopWindow = "7d"
			placed := hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}
			result, _ := f.run(t, placed, 4)
			if !result.ok || result.job != "mwr-44-p1-q1" {
				t.Fatalf("replacement=%+v, want mwr-44-p1-q1", result)
			}
			args := f.successor(t, result.job).Args
			if got := hubSpawnArg(args, "--exclude-pool"); got != tc.want {
				t.Fatalf("--exclude-pool=%q, want %q", got, tc.want)
			}
		})
	}
}

// A paid Devin stop's replacement excludes the paid band, not the catalog pool:
// excluding devin would drop the six SWE-2 free rungs that cool apart from the
// paid window, so the successor could not use them (hk 4582). The stopped job's
// hk record still names the catalog pool.
func TestQuotaStopPaidDevinReplacementExcludesOnlyPaidRungs_T4582(t *testing.T) {
	f := newQuotaReplaceFixture(t, "reviewer", "mwr-42-p1")
	f.jobs.records[f.job]["pool"] = "devin"
	f.stopPool = "devin"
	placed := hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}
	result, commands := f.run(t, placed, 4)
	if !result.ok || result.job != "mwr-42-p1-q1" {
		t.Fatalf("replacement=%+v, want mwr-42-p1-q1", result)
	}
	args := f.successor(t, "mwr-42-p1-q1").Args
	if got := hubSpawnArg(args, "--exclude-pool"); got != "devin-paid" {
		t.Fatalf("a paid devin stop's replacement must exclude the paid band alone: %q (%v)", got, args)
	}
	if reason := endReasonOf(t, commands[len(commands)-1]); reason != "quota_stop pool=devin replaced_by=mwr-42-p1-q1" {
		t.Fatalf("end_reason=%q", reason)
	}
}

// A free-band stop of the same catalog pool excludes the free band, not the
// paid one. The record pool is the launch pool, devin for both bands, so the
// band must come from the stop's own pool in the job.lost payload; reading it
// from the record would spend the paid band and leave another free rung of the
// exhausted account placeable (hk 4582).
func TestQuotaStopFreeBandDevinReplacementExcludesOnlyFreeRungs_T4582(t *testing.T) {
	f := newQuotaReplaceFixture(t, "reviewer", "mwr-43-p1")
	f.jobs.records[f.job]["pool"] = "devin"
	f.stopPool = "devin-free"
	placed := hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}
	result, commands := f.run(t, placed, 4)
	if !result.ok || result.job != "mwr-43-p1-q1" {
		t.Fatalf("replacement=%+v, want mwr-43-p1-q1", result)
	}
	args := f.successor(t, "mwr-43-p1-q1").Args
	if got := hubSpawnArg(args, "--exclude-pool"); got != "devin-free" {
		t.Fatalf("a devin-free stop's replacement must exclude the free band alone: %q (%v)", got, args)
	}
	if reason := endReasonOf(t, commands[len(commands)-1]); reason != "quota_stop pool=devin replaced_by=mwr-43-p1-q1" {
		t.Fatalf("end_reason must keep the record pool: %q", reason)
	}
}

func TestQuotaStopReplacementExcludeByWindow(t *testing.T) {
	for _, tc := range []struct {
		name, pool, reason, profile, want string
		accountScoped                     bool
	}{
		{"weekly free rung", "devin", "quota_stop pool=devin window=7d", "devin-swe2", "devin", false},
		{"weekly free rung with account", "devin", "quota_stop pool=devin window=7d", "devin-swe2", "devin", true},
		{"weekly paid rung", "devin", "quota_stop pool=devin window=7d", "devin-ds41", "devin-paid", false},
		{"weekly empty profile", "devin", "quota_stop pool=devin window=7d", "", "devin-paid", false},
		{"weekly unknown profile", "devin", "quota_stop pool=devin window=7d", "devin-not-a-rung", "devin-paid", false},
		{"weekly paid rung with account", "devin", "quota_stop pool=devin window=7d", "devin-ds41", "", true},
		{"weekly empty profile with account", "devin", "quota_stop pool=devin window=7d", "", "", true},
		{"weekly unknown profile with account", "devin", "quota_stop pool=devin window=7d", "devin-not-a-rung", "", true},
		{"daily free rung", "devin", "quota_stop pool=devin window=1d", "devin-swe2", "devin-paid", false},
		{"daily paid rung with account", "devin", "quota_stop pool=devin window=1d", "devin-ds41", "", true},
		{"older node free rung", "devin", "quota_stop pool=devin", "devin-swe21", "devin-paid", false},
		{"older node paid rung with account", "devin", "quota_stop pool=devin", "devin-ds41", "", true},
		{"free model", "devin", "quota_stop pool=devin-free", "devin-swe2", "devin-free", false},
		{"another pool", "claude", "quota_stop pool=claude window=7d", "sonnet", "claude", false},
		{"another account", "commandcode", "quota_stop pool=commandcode window=7d", "sonnet", "", true},
		{"no stop pool", "devin", "quota_stop", "devin-swe2", "devin", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stopPool, _ := quotaStopReasonFields(tc.reason)
			if got := quotaReplacementExcludePool(tc.pool, stopPool, tc.reason, tc.profile, tc.accountScoped); got != tc.want {
				t.Fatalf("exclude=%q, want %q", got, tc.want)
			}
		})
	}
}
