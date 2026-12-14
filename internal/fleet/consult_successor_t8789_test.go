package fleet

import (
	"context"
	"path"
	"reflect"
	"strings"
	"testing"
)

// hk 8789: a quota-stop successor's stored repository has no local root,
// because its submission names the pinned checkout and nothing else. A consult
// planned from that evidence runs in the pinned checkout with no local cwd. A
// local root keeps the plan it always had.

const consultEvidenceRefusal = "consult repository evidence is unavailable"

func successorConsultFixture(t *testing.T) *App {
	t.Helper()
	rows := []CatalogRow{consultFloorRung("opus", "high", "A+", "claude"), consultFloorRung("codex-sol", "high", "A+", "codex"), consultFloorRung("codex-astra", "high", "SS", "codex")}
	a, _, q := selFixture(t, "A", rows, map[string]PoolView{"claude": riskPool(30, 8), "codex": {Status: "ok", Class: "spend", Blocking: ptrF(40)}}, consultFloorBothPools)
	q.GateDo = gatePools(map[string]string{"opus": "claude", "codex-sol": "codex", "codex-astra": "codex"})
	serveRouting(t, routingDoc(routingBlockV1))
	useFakeHK(t).SetDoc("design/consult-q", "## Question\nWhy did the round-3 findings happen?")
	return a
}

// successorRepo is the repository evidence a quota-stop successor stores: a
// pinned checkout named by its worktree, with an empty local root.
func successorRepo(localRoot string) *Repository {
	return &Repository{
		Name:      "panewire",
		Origin:    "https://github.com/mgh3326/panewire.git",
		Worktree:  "pw-x-q1-checkout",
		LocalRoot: localRoot,
		Checkout: &HubCheckout{
			Origin: "https://github.com/mgh3326/panewire.git", Mode: "successor", Branch: "wk/x",
			Sha: strings.Repeat("a", 40), Dir: "pw-x-q1-checkout",
		},
	}
}

func successorConsultInput(repo *Repository) ConsultPlanInput {
	return ConsultPlanInput{
		Task: "42", Question: "hk:doc/design/consult-q", AuthorFamily: "anthropic",
		PR: "example/project#7", Head: strings.Repeat("b", 40), Requester: "mergewake/example/project#7",
		Owner: "operator-desk", Repository: repo,
	}
}

// A successor's evidence (no local root) plans a pinned-checkout consult: no
// local cwd, the checkout named by its dir on both the repository and the
// checkout, and a detached checkout of the requested head that validates.
func TestPlanConsultAcceptsSuccessorEvidence_t8789(t *testing.T) {
	a := successorConsultFixture(t)
	head := strings.Repeat("b", 40)

	plan, err := a.PlanConsult(context.Background(), successorConsultInput(successorRepo("")))
	if err != nil {
		t.Fatalf("plan from successor evidence: %v", err)
	}
	dir := plan.Job + "-checkout"
	s, err := ValidateSubmission(plan.Request)
	if err != nil {
		t.Fatalf("submission: %v", err)
	}
	if s.CWD != "" {
		t.Fatalf("CWD = %q, want no local cwd", s.CWD)
	}
	repo := plan.Request.Repository
	if repo.LocalRoot != "" || repo.Worktree != dir {
		t.Fatalf("repository = %+v, want empty local root and worktree %s", repo, dir)
	}
	checkout := repo.Checkout
	if checkout == nil || checkout.Mode != "detached" || checkout.Sha != head || checkout.Dir != dir || checkout.Fetch != "pull/7/head" {
		t.Fatalf("checkout = %+v, want detached %s in %s", checkout, head, dir)
	}
}

// With an absolute local root the plan is the one origin/main builds: the cwd
// is the root joined with the consult checkout, and the repository and checkout
// carry the root and the detached head.
func TestPlanConsultAbsoluteLocalRootKeepsPlan_t8789(t *testing.T) {
	a := successorConsultFixture(t)
	head := strings.Repeat("b", 40)

	plan, err := a.PlanConsult(context.Background(), successorConsultInput(successorRepo("/work")))
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	dir := plan.Job + "-checkout"
	s, err := ValidateSubmission(plan.Request)
	if err != nil {
		t.Fatalf("submission: %v", err)
	}
	if want := path.Join("/work", dir); s.CWD != want {
		t.Fatalf("CWD = %q, want %q", s.CWD, want)
	}
	want := Repository{
		Name:      "panewire",
		Origin:    "https://github.com/mgh3326/panewire.git",
		Worktree:  dir,
		LocalRoot: "/work",
		Checkout: &HubCheckout{
			Origin: "https://github.com/mgh3326/panewire.git", Mode: "detached",
			Sha: head, Fetch: "pull/7/head", Dir: dir,
		},
	}
	if !reflect.DeepEqual(plan.Request.Repository, want) {
		t.Fatalf("repository = %+v, want %+v", plan.Request.Repository, want)
	}
}

// Evidence the consult cannot place keeps the refusal: a local root that is
// not absolute, and evidence missing its repository, origin or name.
func TestPlanConsultRefusesUnplaceableEvidence_t8789(t *testing.T) {
	a := successorConsultFixture(t)
	noOrigin := successorRepo("")
	noOrigin.Origin = ""
	noName := successorRepo("")
	noName.Name = ""
	for name, repo := range map[string]*Repository{
		"relative local root": successorRepo("work"),
		"nil repository":      nil,
		"empty origin":        noOrigin,
		"empty name":          noName,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := a.PlanConsult(context.Background(), successorConsultInput(repo))
			if err == nil || !strings.Contains(err.Error(), consultEvidenceRefusal) {
				t.Fatalf("err = %v, want %q", err, consultEvidenceRefusal)
			}
		})
	}
}
