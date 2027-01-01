package panewire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// ciExprContext holds the values an Actions expression reads, keyed by the
// dotted path with "-" written as "_". A missing path is the empty string.
type ciExprContext map[string]string

// evalCIExpr evaluates the subset of an Actions expression that ci.yml's
// conditions use. Its operators have Go's precedence, so Go parses it.
func evalCIExpr(t *testing.T, expression string, context ciExprContext) any {
	t.Helper()
	body := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(expression), "${{"), "}}")
	body = strings.ReplaceAll(body, "needs.*.result", "needsResults()")
	var source strings.Builder
	for _, part := range regexp.MustCompile(`'[^']*'|[^']+`).FindAllString(body, -1) {
		if strings.HasPrefix(part, "'") {
			source.WriteString(strconv.Quote(strings.Trim(part, "'")))
		} else {
			source.WriteString(strings.ReplaceAll(part, "-", "_"))
		}
	}
	tree, err := parser.ParseExpr(strings.TrimSpace(source.String()))
	if err != nil {
		t.Fatalf("parsing %q: %v", expression, err)
	}
	truthy := func(value any) bool { return value != "" && value != false && value != nil }
	var eval func(ast.Expr) any
	eval = func(node ast.Expr) any {
		switch node := node.(type) {
		case *ast.ParenExpr:
			return eval(node.X)
		case *ast.BasicLit:
			if node.Kind == token.STRING {
				value, err := strconv.Unquote(node.Value)
				if err != nil {
					t.Fatal(err)
				}
				return value
			}
		case *ast.Ident:
			if node.Name == "true" || node.Name == "false" {
				return node.Name == "true"
			}
		case *ast.SelectorExpr:
			var path []string
			for current := ast.Expr(node); ; {
				switch part := current.(type) {
				case *ast.SelectorExpr:
					path = append(path, part.Sel.Name)
					current = part.X
					continue
				case *ast.Ident:
					path = append(path, part.Name)
				}
				break
			}
			slices.Reverse(path)
			return context[strings.Join(path, ".")]
		case *ast.UnaryExpr:
			if node.Op == token.NOT {
				return !truthy(eval(node.X))
			}
		case *ast.BinaryExpr:
			left := eval(node.X)
			switch node.Op {
			case token.LAND:
				if !truthy(left) {
					return left
				}
				return eval(node.Y)
			case token.LOR:
				if truthy(left) {
					return left
				}
				return eval(node.Y)
			case token.EQL, token.NEQ:
				right := eval(node.Y)
				a, aok := left.(string)
				b, bok := right.(string)
				if !aok || !bok {
					t.Fatalf("%q compares %v and %v, which are not both strings", expression, left, right)
				}
				return strings.EqualFold(a, b) == (node.Op == token.EQL)
			}
		case *ast.CallExpr:
			args := make([]any, len(node.Args))
			for i, arg := range node.Args {
				args[i] = eval(arg)
			}
			switch name := node.Fun.(*ast.Ident).Name; name {
			case "always":
				return true
			case "cancelled":
				return context["cancelled"] == "true"
			case "needsResults":
				var results []string
				for path, value := range context {
					if strings.HasPrefix(path, "needs.") && strings.HasSuffix(path, ".result") {
						results = append(results, value)
					}
				}
				return results
			case "fromJSON":
				var values []string
				if err := yaml.Unmarshal([]byte(args[0].(string)), &values); err != nil {
					t.Fatal(err)
				}
				return values
			case "contains":
				return slices.Contains(args[0].([]string), args[1].(string))
			case "format":
				out := args[0].(string)
				for i, arg := range args[1:] {
					out = strings.ReplaceAll(out, "{"+strconv.Itoa(i)+"}", arg.(string))
				}
				return out
			}
		}
		t.Fatalf("%q uses a form this test does not evaluate: %T", expression, node)
		return nil
	}
	return eval(tree)
}

type ciReuseJob struct {
	If          string            `yaml:"if"`
	Needs       []string          `yaml:"needs"`
	Permissions map[string]string `yaml:"permissions"`
	Outputs     map[string]string `yaml:"outputs"`
	Steps       []struct {
		ID       string            `yaml:"id"`
		Name     string            `yaml:"name"`
		If       string            `yaml:"if"`
		Uses     string            `yaml:"uses"`
		Run      string            `yaml:"run"`
		Env      map[string]string `yaml:"env"`
		With     map[string]any    `yaml:"with"`
		Continue bool              `yaml:"continue-on-error"`
	} `yaml:"steps"`
}

func readCIReuseJobs(t *testing.T) map[string]ciReuseJob {
	t.Helper()
	raw, err := os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var w struct {
		Jobs map[string]ciReuseJob `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &w); err != nil {
		t.Fatal(err)
	}
	return w.Jobs
}

// ciJobStarts reports whether Actions starts the job. A condition without a
// status function also requires every needed job to have succeeded.
func ciJobStarts(t *testing.T, job ciReuseJob, context ciExprContext) bool {
	t.Helper()
	if !regexp.MustCompile(`\b(always|cancelled|success|failure)\(\)`).MatchString(job.If) {
		for _, need := range job.Needs {
			if context["needs."+strings.ReplaceAll(need, "-", "_")+".result"] != "success" {
				return false
			}
		}
	}
	return evalCIExpr(t, job.If, context) == true
}

const ciReuseRepository = "owner/repo"

// ciPushContext is a direct push to main whose reuse job ended with result.
func ciPushContext(result, tests, db string) ciExprContext {
	return ciExprContext{
		"github.event_name":         "push",
		"github.ref":                "refs/heads/main",
		"github.repository":         ciReuseRepository,
		"github.workflow_ref":       ciReuseRepository + "/.github/workflows/ci.yml@refs/heads/main",
		"needs.store_paths.result":  "skipped",
		"needs.reuse.result":        result,
		"needs.reuse.outputs.tests": tests,
		"needs.reuse.outputs.db":    db,
	}
}

// TestCIWorkflowReuseJobConditions evaluates the conditions of the reuse job
// and of the four jobs its answer can skip, for every kind of run.
func TestCIWorkflowReuseJobConditions(t *testing.T) {
	jobs := readCIReuseJobs(t)
	type want struct{ reuse, post, postgres, mysql bool }
	check := func(name string, context ciExprContext, want want) {
		t.Helper()
		for job, runs := range map[string]bool{
			"reuse": want.reuse, "post-test": want.post, "post-shard": want.post,
			"postgres": want.postgres, "mysql": want.mysql,
		} {
			if got := ciJobStarts(t, jobs[job], context); got != runs {
				t.Errorf("%s: %s starts=%t, want %t", name, job, got, runs)
			}
		}
	}

	for _, tests := range []bool{false, true} {
		for _, db := range []bool{false, true} {
			name := "push tests=" + strconv.FormatBool(tests) + " db=" + strconv.FormatBool(db)
			check(name, ciPushContext("success", strconv.FormatBool(tests), strconv.FormatBool(db)),
				want{reuse: true, post: !tests, postgres: !db, mysql: !db})
		}
	}
	for _, result := range []string{"skipped", "failure", "cancelled"} {
		check("push, reuse "+result, ciPushContext(result, "true", "true"), want{true, true, true, true})
	}
	check("push, reuse answered nothing", ciPushContext("success", "", ""), want{true, true, true, true})

	for _, store := range []string{"true", "false", ""} {
		runs := store != "false"
		check("pull request store="+store, ciExprContext{
			"github.event_name":               "pull_request",
			"github.ref":                      "refs/pull/1/merge",
			"github.repository":               ciReuseRepository,
			"github.workflow_ref":             ciReuseRepository + "/.github/workflows/ci.yml@refs/pull/1/merge",
			"needs.store_paths.result":        "success",
			"needs.store_paths.outputs.store": store,
			"needs.reuse.result":              "skipped",
		}, want{postgres: runs, mysql: runs})
	}

	// A dispatch reaches ci.yml through ci-any-ref's workflow_call, and a
	// called workflow reads its caller's event, ref and workflow_ref. The
	// second caller stands for any future one that runs on a push to main.
	for _, caller := range []struct{ event, file string }{
		{"workflow_dispatch", "ci-any-ref.yml"},
		{"push", "another-caller.yml"},
	} {
		for _, suite := range []string{"all", "test", "postgres", "mysql"} {
			context := ciPushContext("skipped", "", "")
			context["github.event_name"] = caller.event
			context["github.workflow_ref"] = ciReuseRepository + "/.github/workflows/" + caller.file + "@refs/heads/main"
			context["inputs.suite"] = suite
			check(caller.event+" call, suite "+suite, context, want{
				post:     suite == "all" || suite == "test",
				postgres: suite == "all" || suite == "postgres",
				mysql:    suite == "all" || suite == "mysql",
			})
		}
	}
	branch := ciPushContext("skipped", "", "")
	branch["github.ref"] = "refs/heads/other"
	check("push to another branch", branch, want{post: true, postgres: true, mysql: true})
}

// TestCIWorkflowReuseGateJobStarts evaluates the condition of ci-ok itself:
// a cancelled test job skips it (not red, hk 2924), a cancelled reuse or
// store-paths job alone does not, and a cancelled run stays skipped.
func TestCIWorkflowReuseGateJobStarts(t *testing.T) {
	gate := readCIReuseJobs(t)["ci-ok"]
	for _, tc := range []struct {
		name      string
		results   map[string]string
		cancelled bool
		starts    bool
	}{
		{name: "everything passed", starts: true},
		{name: "reuse cancelled alone", results: map[string]string{"reuse": "cancelled"}, starts: true},
		{name: "store-paths cancelled alone", results: map[string]string{"store-paths": "cancelled"}, starts: true},
		{name: "a failure and a cancellation", results: map[string]string{"shard": "success", "test": "failure", "mysql": "cancelled"}, starts: true},
		{name: "run cancelled while reuse ran", results: map[string]string{"reuse": "cancelled", "post-test": "skipped", "post-shard": "skipped"}, cancelled: true},
		{name: "run cancelled, jobs cancelled", results: map[string]string{"post-shard": "cancelled"}, cancelled: true},
		{name: "reuse and a test job cancelled", results: map[string]string{"reuse": "cancelled", "post-shard": "cancelled"}},
		{name: "test cancelled", results: map[string]string{"test": "cancelled"}},
		{name: "post-test cancelled", results: map[string]string{"post-test": "cancelled"}},
		{name: "post-shard cancelled", results: map[string]string{"post-shard": "cancelled"}},
		{name: "postgres cancelled", results: map[string]string{"postgres": "cancelled"}},
		{name: "mysql cancelled", results: map[string]string{"mysql": "cancelled"}},
		{name: "auto-tag-test cancelled", results: map[string]string{"auto-tag-test": "cancelled"}},
	} {
		context := ciExprContext{"cancelled": strconv.FormatBool(tc.cancelled)}
		for _, need := range gate.Needs {
			result := tc.results[need]
			if result == "" {
				result = "success"
			}
			context["needs."+strings.ReplaceAll(need, "-", "_")+".result"] = result
		}
		if got := ciJobStarts(t, gate, context); got != tc.starts {
			t.Errorf("%s: ci-ok starts=%t, want %t", tc.name, got, tc.starts)
		}
	}
}

// TestCIWorkflowReuseRecordsStoreAgainstMainOnly evaluates the store value of
// ci-ok's record step: a pull request into another branch records 'true'.
func TestCIWorkflowReuseRecordsStoreAgainstMainOnly(t *testing.T) {
	var expression string
	for _, step := range readCIReuseJobs(t)["ci-ok"].Steps {
		if step.ID == "tree" {
			expression = step.Env["STORE"]
		}
	}
	for _, tc := range []struct{ base, store, want string }{
		{"main", "false", "false"},
		{"main", "true", "true"},
		// store-paths gave no answer: the lookup reads anything but 'false' alike.
		{"main", "", "true"},
		{"stacked-on", "false", "true"},
		{"stacked-on", "true", "true"},
	} {
		got := evalCIExpr(t, expression, ciExprContext{
			"github.event.pull_request.base.ref": tc.base,
			"needs.store_paths.outputs.store":    tc.store,
		})
		if got != tc.want {
			t.Errorf("base %s, store %q: records %v, want %q", tc.base, tc.store, got, tc.want)
		}
	}
}

// TestCIWorkflowReuseGateResults runs the ci-ok gate on a push, with the reuse
// values read through the gate's own env expressions.
func TestCIWorkflowReuseGateResults(t *testing.T) {
	gate := readCIReuseJobs(t)["ci-ok"].Steps[0]
	results := []string{"skipped", "success", "failure"}
	run := func(context ciExprContext, post, shard, postgres, mysql string) (bool, string) {
		t.Helper()
		cmd := exec.Command("bash", "-e", "-c", gate.Run)
		cmd.Env = append(os.Environ(), "EVENT=push", "SUITE=all", "AUTO_TAG_RESULT=success", "TEST_RESULT=skipped",
			"POST_TEST_RESULT="+post, "POST_SHARD_RESULT="+shard, "POSTGRES_RESULT="+postgres, "MYSQL_RESULT="+mysql)
		for _, name := range []string{"REUSE_TESTS", "REUSE_DB"} {
			cmd.Env = append(cmd.Env, name+"="+strconv.FormatBool(evalCIExpr(t, gate.Env[name], context) == true))
		}
		out, err := cmd.CombinedOutput()
		return err == nil, string(out)
	}
	wanted := func(skipped bool) string {
		if skipped {
			return "skipped"
		}
		return "success"
	}
	for _, tests := range []bool{false, true} {
		for _, db := range []bool{false, true} {
			context := ciPushContext("success", strconv.FormatBool(tests), strconv.FormatBool(db))
			for _, post := range results {
				for _, shard := range results {
					for _, postgres := range results {
						for _, mysql := range results {
							ok, out := run(context, post, shard, postgres, mysql)
							want := post == wanted(tests) && shard == wanted(tests) && postgres == wanted(db) && mysql == wanted(db)
							if ok != want {
								t.Errorf("tests=%t db=%t post=%s shard=%s postgres=%s mysql=%s: ok=%t, want %t: %s",
									tests, db, post, shard, postgres, mysql, ok, want, out)
							}
						}
					}
				}
			}
		}
	}
	// A reuse job that did not succeed skipped nothing, whatever it set.
	for _, result := range []string{"skipped", "failure", "cancelled"} {
		context := ciPushContext(result, "true", "true")
		if ok, out := run(context, "success", "success", "success", "success"); !ok {
			t.Errorf("reuse %s, everything ran: %s", result, out)
		}
		if ok, out := run(context, "skipped", "skipped", "skipped", "skipped"); ok {
			t.Errorf("reuse %s, everything skipped, must fail: %s", result, out)
		}
	}
}

// TestCIWorkflowReuseIsBackedByThePullRequestRun pins what a skip on main
// relies on: the pull request jobs run what the skipped jobs run, the reuse
// job cannot fail the run and alone may read runs and artifacts, and ci-ok
// records the tree only after its gate, without failing on the record.
func TestCIWorkflowReuseIsBackedByThePullRequestRun(t *testing.T) {
	jobs := readCIReuseJobs(t)
	var vet []string
	for _, step := range jobs["vet"].Steps {
		vet = append(vet, step.Run)
	}
	for _, step := range jobs["post-test"].Steps {
		if step.Run != "" && !slices.Contains(vet, step.Run) {
			t.Errorf("post-test runs a check that the pull request vet job does not: %s", step.Run)
		}
	}
	shards := func(name string) []string {
		return readCIPRJobs(t)[name].Strategy.Matrix["shard"]
	}
	if !slices.Equal(shards("shard"), shards("post-shard")) {
		t.Errorf("post-shard %v and shard %v split the root package differently", shards("post-shard"), shards("shard"))
	}

	reuse := jobs["reuse"]
	if len(reuse.Needs) != 0 {
		t.Errorf("reuse needs %v", reuse.Needs)
	}
	for i, step := range reuse.Steps {
		if !step.Continue {
			t.Errorf("reuse step %d can fail the run", i)
		}
	}
	for name, job := range jobs {
		if _, reads := job.Permissions["actions"]; reads != (name == "reuse") {
			t.Errorf("job %s permissions: %v", name, job.Permissions)
		}
	}
	if reuse.Permissions["actions"] != "read" || reuse.Permissions["contents"] != "read" {
		t.Errorf("reuse permissions: %v", reuse.Permissions)
	}
	if lookup := reuse.Steps[len(reuse.Steps)-1]; lookup.Env["BEFORE_SHA"] != "${{ github.event.before }}" {
		t.Errorf("the lookup must read main's head before the push: %v", lookup.Env)
	}
	for _, name := range []string{"tests", "db"} {
		if reuse.Outputs[name] != "${{ steps.lookup.outputs."+name+" }}" {
			t.Errorf("reuse output %s: %q", name, reuse.Outputs[name])
		}
	}

	gate := jobs["ci-ok"]
	for _, need := range []string{"store-paths", "reuse"} {
		if !slices.Contains(gate.Needs, need) {
			t.Errorf("ci-ok must need %s", need)
		}
	}
	if len(gate.Steps) != 4 || gate.Steps[0].ID != "gate" {
		t.Fatalf("ci-ok steps: %+v", gate.Steps)
	}
	onPullRequest := "${{ github.event_name == 'pull_request' }}"
	for _, step := range gate.Steps[1:] {
		// Without a status function a step also waits for the gate to pass.
		if !step.Continue || strings.Contains(step.If, "()") || !strings.Contains(step.If, "github.event_name == 'pull_request'") {
			t.Errorf("record step %q %q must run on a passed pull request only and never fail: %q", step.Name, step.Uses, step.If)
		}
	}
	checkout, record, upload := gate.Steps[1], gate.Steps[2], gate.Steps[3]
	if !strings.HasPrefix(checkout.Uses, "actions/checkout@") || checkout.With["ref"] != "${{ inputs.ref }}" || checkout.With["fetch-depth"] != 2 || checkout.If != onPullRequest {
		t.Errorf("ci-ok must check out the commit the other jobs did: %+v", checkout)
	}
	if record.ID != "tree" || record.If != onPullRequest {
		t.Errorf("record step: %+v", record)
	}
	if !strings.HasPrefix(upload.Uses, "actions/upload-artifact@") ||
		upload.If != "${{ github.event_name == 'pull_request' && steps.tree.outcome == 'success' }}" ||
		upload.With["name"] != "tested-tree-${{ steps.tree.outputs.tree }}" ||
		upload.With["path"] != "${{ runner.temp }}/tested-tree.json" ||
		upload.With["retention-days"] != 14 {
		t.Errorf("upload step: %+v", upload)
	}
}
