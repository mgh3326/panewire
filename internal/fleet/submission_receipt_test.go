package fleet

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSubmissionReceiptReusesKeyAfterLostHTTPResponse(t *testing.T) {
	a := &App{Jobs: t.TempDir()}
	req := Submission{RequestID: "00000000-0000-4000-8000-000000000001", Args: []string{"-c", "/work/project", "-p", "/work/brief.md", "-m", "auto", "-l", "job", "--job", "job", "--t", "T1", "--task", "42", "--owner", "parent", "--role", "implementer"}, Brief: "marker-do-the-task", Repository: Repository{Name: "project", Origin: "https://github.com/example/project.git", LocalRoot: "/work/project"}, OriginMachine: "machine-a", DeadlineSeconds: 600}
	saved, err := a.saveSubmission(req)
	if err != nil {
		t.Fatal(err)
	}
	req.RequestID = "00000000-0000-4000-8000-000000000002"
	replay, err := a.saveSubmission(req)
	if err != nil || replay.RequestID != saved.RequestID {
		t.Fatalf("lost response generated a fresh key: %+v %v", replay, err)
	}
	req.Brief = "different task"
	if _, err = a.saveSubmission(req); err == nil || !strings.Contains(err.Error(), "replay the original") {
		t.Fatalf("changed payload was not actionable: %v", err)
	}
	path := filepath.Join(a.Jobs, "job", "submission.json")
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("receipt permissions: %v %v", info, err)
	}
}

func TestNodeSpawnWorkspaceOverrideAndExecutingDefault(t *testing.T) {
	for _, test := range []struct{ requested, want string }{{"", "wDEFAULT"}, {"workers", "workers"}, {"wOTHER", "wOTHER"}} {
		bound := bindNodeSpawn(Spawn{Workspace: test.requested, Host: "untrusted-host", CWD: "/wrong", Prompt: "/wrong"}, LaunchDir{Path: "/work/project"}, "/work/brief.md", "wDEFAULT")
		if bound.Workspace != test.want || bound.CWD != "/work/project" || bound.Host != "local" || !bound.Delegated {
			t.Fatalf("node binding %+v", bound)
		}
		args, err := hubArgs("/jobs", Spawn{Workspace: test.requested})
		if err != nil {
			t.Fatal(err)
		}
		has := false
		for i := range args {
			if args[i] == "-w" {
				has = true
				if i+1 >= len(args) || args[i+1] != test.requested {
					t.Fatal(args)
				}
			}
		}
		if has != (test.requested != "") {
			t.Fatalf("workspace override dropped: %v", args)
		}
	}
}

func TestPrepareSubmissionPinsPushedCheckoutAndResolvesAlias(t *testing.T) {
	for _, pushed := range []bool{true, false} {
		t.Run(fmt.Sprint(pushed), func(t *testing.T) {
			hosts := hubHosts()
			hosts["h1"]["aliases"] = []string{"m1b"}
			a, s, runner, hub, _ := hubFixture(t, gitState{pushed: pushed}, "wk/feat", hosts)
			a.Config.Local["machine_id"] = "source-a"
			if err := os.MkdirAll(s.CWD, 0700); err != nil {
				t.Fatal(err)
			}
			s.Prompt = filepath.Join(a.Home, "submission-brief.md")
			if err := os.WriteFile(s.Prompt, []byte("brief marker"), 0600); err != nil {
				t.Fatal(err)
			}
			s.Label, s.T, s.Owner, s.Host, s.OverrideReason, s.Containment = "job-a", "T1", "parent", "m1b", "fixture", "hk:12"
			request, err := a.PrepareSubmission(t.Context(), s)
			if !pushed {
				if ErrorCode(err) != exitPlacement || !strings.Contains(err.Error(), "push") {
					t.Fatalf("unpushed branch accepted: %+v %v", request, err)
				}
				return
			}
			if err != nil || request.Repository.Checkout == nil || request.Repository.Checkout.Sha != hubHead || request.Repository.Checkout.Branch != "wk/feat" || request.Brief != "brief marker" {
				t.Fatalf("pinned request %+v %v", request, err)
			}
			parsed, err := ValidateSubmission(request)
			if err != nil || parsed.Host != "h1" {
				t.Fatalf("alias %+v %v", parsed, err)
			}
			if !strings.Contains(a.Out.(interface{ String() string }).String(), "host_alias=m1b machine=h1") {
				t.Fatal("resolved machine not printed")
			}
			if sshCalls(runner) != 0 || len(hub.spawns) != 0 {
				t.Fatal("preparation executed a spawn")
			}
		})
	}
}

func TestSubmissionReplayUnderOperationLock(t *testing.T) {
	a, s, hub, _ := briefSubmitFixture(t, "brief.md")
	dir := filepath.Join(a.Jobs, s.Job)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// This path was once reserved for a marker. It can be the only brief.
	s.Prompt = filepath.Join(dir, ".panewire-submission-pending")
	const brief = "the only copy of this brief"
	if err := os.WriteFile(s.Prompt, []byte(brief), 0600); err != nil {
		t.Fatal(err)
	}
	request, err := a.PrepareSubmission(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := a.saveSubmission(request)
	if err != nil {
		t.Fatal(err)
	}
	// A local spawn holds this for its entire run. A replay must still
	// reach the hub under the original id.
	unlock, err := a.holdJobOperation(t.Context(), s.Job)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if len(hub.got) != 1 || hub.got[0].RequestID != saved.RequestID {
		t.Fatal("expected one POST with the saved request ID")
	}
	if body, err := os.ReadFile(s.Prompt); err != nil || string(body) != brief {
		t.Fatalf("brief changed during replay: %v", err)
	}
}

func TestSubmissionRefreshRefusesReplacement(t *testing.T) {
	dir := t.TempDir()
	saved := Submission{RequestID: "first"}
	other := []byte(`{"request_id":"replacement"}`)
	file := filepath.Join(dir, "submission.json")
	if err := os.WriteFile(file, other, 0600); err != nil {
		t.Fatal(err)
	}
	if err := refreshSubmission(dir, saved); err == nil {
		t.Fatal("refreshed a different request")
	}
	if raw, err := os.ReadFile(file); err != nil || string(raw) != string(other) {
		t.Fatalf("replacement receipt changed: %v", err)
	}
}

func TestSubmissionUnsupportedExpiryKeepsReceipt(t *testing.T) {
	a, s, _, hk := briefSubmitFixture(t, "hk:doc/"+briefDocTestKey)
	hk.SetDoc(briefDocTestKey, "feature probe brief")
	s.Expires = "90m"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.URL.Path != "/v1/spawns/features" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		fmt.Fprint(w, `{"features":[]}`)
	}))
	defer srv.Close()
	a.Hub = &hubHTTP{base: srv.URL, token: "fixture", client: srv.Client()}
	refuse := func() {
		t.Helper()
		if err := a.SubmitSpawn(t.Context(), s); ErrorCode(err) != exitUsage || !strings.Contains(err.Error(), "--expires") {
			t.Fatalf("expected unsupported expiry: %v", err)
		}
	}
	refuse()
	dir := filepath.Join(a.Jobs, s.Job)
	saved, _, err := readSubmissionSpawn(dir)
	if err != nil {
		t.Fatal(err)
	}
	refuse()
	again, _, err := readSubmissionSpawn(dir)
	if err != nil || again.RequestID != saved.RequestID {
		t.Fatalf("feature refusal lost the receipt: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "submission.json" {
		t.Fatalf("feature refusal should leave only the receipt: %v %v", entries, err)
	}
}
