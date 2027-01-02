package fleet

// hk 12606: the CLI prints a refused job id as one line, in the dry run and the
// submit alike, with exit 74 and no replay advice; a hub that sends none of the
// facts keeps the text it always printed.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const usedWithFreeName = `{"error":"job_already_claimed","job":"test-job","used_by_task":"7","used_state":"completed","used_at":"2027-01-01T01:00:00Z","free_job":"test-job-42","fix":"inspect the existing job; use a new job id for independent work"}`

// usedWithFreeNameLine is the one line the CLI prints for usedWithFreeName.
const usedWithFreeNameLine = "hub refused spawn: job test-job is used by task 7 (state completed, since 2027-01-01T01:00:00Z); use -l test-job-42 for the new work; the brief key, report path and branch follow the name, so rename them too"

func TestJobUsedRefusalIsOneLineInThePlanAndTheSubmit(t *testing.T) {
	for name, test := range map[string]struct {
		body string
		want string
	}{
		"free name offered": {usedWithFreeName, usedWithFreeNameLine},
		"same task, no free name": {
			`{"error":"job_already_claimed","job":"test-job","used_by_task":"42","used_state":"completed","used_at":"2027-01-01T01:00:00Z","fix":"inspect the existing job; use a new job id for independent work"}`,
			"hub refused spawn: job test-job is used by task 42 (state completed, since 2027-01-01T01:00:00Z)",
		},
	} {
		t.Run(name, func(t *testing.T) {
			plan := planClientFor(t, http.StatusConflict, json.RawMessage(test.body))
			_, err := plan.Plan(t.Context(), Submission{})
			assertUsedRefusal(t, "plan", err, test.want)

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(test.body))
			}))
			defer server.Close()
			c := hubHTTP{base: server.URL, token: "fixture", client: server.Client()}
			_, err = c.Submit(t.Context(), Submission{RequestID: "00000000-0000-4000-8000-000000000003"})
			assertUsedRefusal(t, "submit", err, test.want)
		})
	}
}

// assertUsedRefusal checks the refusal is the used-job line with exit 74, and
// that it carries neither the replay advice nor the preflight hint.
func assertUsedRefusal(t *testing.T, route string, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: no refusal", route)
	}
	if got := err.Error(); got != want {
		t.Fatalf("%s: line=%q, want %q", route, got, want)
	}
	if ErrorCode(err) != exitDuplicate {
		t.Fatalf("%s: exit=%d, want %d", route, ErrorCode(err), exitDuplicate)
	}
	for _, text := range []string{"replay", "uncertain", "preflight"} {
		if strings.Contains(err.Error(), text) {
			t.Fatalf("%s: line names %q: %v", route, text, err)
		}
	}
}

// A hub that predates the facts keeps the text it always printed.
func TestJobUsedRefusalFromAnOldHubKeepsItsText(t *testing.T) {
	const old = `{"error":"job_already_claimed","fix":"inspect the existing job; use a new job id for independent work"}`
	plan := planClientFor(t, http.StatusConflict, json.RawMessage(old))
	_, err := plan.Plan(t.Context(), Submission{})
	if err == nil || ErrorCode(err) != exitConfig || !strings.Contains(err.Error(), "hub plan refused (HTTP 409): job_already_claimed") {
		t.Fatalf("old hub plan refusal=%v (exit %d)", err, ErrorCode(err))
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(old))
	}))
	defer server.Close()
	c := hubHTTP{base: server.URL, token: "fixture", client: server.Client()}
	_, err = c.Submit(t.Context(), Submission{RequestID: "00000000-0000-4000-8000-000000000004"})
	if err == nil || ErrorCode(err) != exitDuplicate || err.Error() != "hub refused spawn: job_already_claimed; fix: inspect the existing job; use a new job id for independent work" {
		t.Fatalf("old hub submit refusal=%v (exit %d)", err, ErrorCode(err))
	}
	var used jobUsedError
	if errors.As(err, &used) {
		t.Fatalf("an old hub's refusal was taken for a used job id: %v", err)
	}
}

// jobUsedSubmitHub is a submit transport whose submit refuses a used job id, as
// the hub does, so SubmitSpawn's own handling of the refusal is what is tested.
type jobUsedSubmitHub struct{ fakeHub }

func (h *jobUsedSubmitHub) Submit(context.Context, Submission) (Accepted, error) {
	return Accepted{}, jobUsedError{fail(exitDuplicate, "%s", usedWithFreeNameLine)}
}

// SubmitSpawn returns a used-job refusal as it is: the replay advice a refused
// submit carries would send the submitter to a job id that can never be taken.
func TestSubmitSpawnReturnsTheJobUsedLineWithoutReplayAdvice(t *testing.T) {
	a, s, _ := divergedRepoFixture(t, "equal", "implementer")
	a.Hub = &jobUsedSubmitHub{fakeHub{t: t, events: &[]string{}}}
	err := a.SubmitSpawn(t.Context(), s)
	assertUsedRefusal(t, "submit spawn", err, usedWithFreeNameLine)
}

// The CLI prints the refusal table's hint under the line. Both the line's own
// words ("the brief key") and a job name can match a broader row, whose hint
// would name a repair that does not apply.
func TestJobUsedRefusalHasItsOwnFixHint(t *testing.T) {
	for name, body := range map[string]string{
		"free name offered":       usedWithFreeName,
		"no free name":            `{"error":"job_already_claimed","job":"test-job","used_state":"completed"}`,
		"name holds a row's word": `{"error":"job_already_claimed","job":"trust-workspace-brief","used_state":"completed"}`,
		"no job in the body":      `{"error":"job_already_claimed","used_state":"completed"}`,
	} {
		t.Run(name, func(t *testing.T) {
			plan := planClientFor(t, http.StatusConflict, json.RawMessage(body))
			_, err := plan.Plan(t.Context(), Submission{})
			if err == nil {
				t.Fatal("no refusal")
			}
			if fix := spawnRefusalFix(err); !strings.Contains(fix, "free name") || !strings.Contains(fix, "--job") || strings.Contains(fix, "brief file") {
				t.Fatalf("fix=%q for %q", fix, err)
			}
			if code := SpawnRefusalCode(err.Error(), exitDuplicate); code != "duplicate" {
				t.Fatalf("code=%q, want duplicate", code)
			}
		})
	}
}
