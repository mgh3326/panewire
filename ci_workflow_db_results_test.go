package panewire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// runCIDBResults runs the check every store step runs over its go test -v log.
func runCIDBResults(t *testing.T, database, log string, discovered ...string) (string, bool) {
	t.Helper()
	dir := t.TempDir()
	writeScratchFile(t, dir, "test.log", log)
	writeScratchFile(t, dir, "tests.txt", strings.Join(discovered, "\n")+"\n")
	out, err := exec.Command("bash", "scripts/ci-db-results.sh", database,
		filepath.Join(dir, "test.log"), filepath.Join(dir, "tests.txt")).CombinedOutput()
	return string(out), err == nil
}

func TestCIWorkflowDBTestsResultsSkipRules(t *testing.T) {
	for database, other := range map[string]string{"postgres": "mysql", "mysql": "postgres"} {
		ran := "=== RUN   TestAlpha\n--- PASS: TestAlpha (0.01s)\n    --- PASS: TestAlpha/" + database + " (0.01s)\n"
		for _, tc := range []struct {
			name, skipped string
			ok            bool
		}{
			{"the other database's subtest", "TestAlpha/" + other, true},
			{"a case of the other database's subtest", "TestAlpha/" + other + "/case", true},
			{"the other database under a case", "TestAlpha/case/" + other, true},
			{"its own database's subtest", "TestAlpha/" + database, false},
			{"a case of its own database's subtest", "TestAlpha/" + database + "/case", false},
			{"the sqlite subtest", "TestAlpha/sqlite", false},
			{"a whole test", "TestBeta", false},
			{"a whole test with MySQL in its name", "TestBetaMySQLThing", false},
			{"a whole test with Postgres in its name", "TestBetaPostgresThing", false},
			{"a whole test named as the other database", other, false},
			{"a name that only ends with the other database's", "TestAlpha/not_" + other, false},
			{"a name that only starts with the other database's", "TestAlpha/" + other + "_copy", false},
			{"a test whose own name holds the other database", "Test" + other + "/" + database, false},
		} {
			t.Run(database+"/"+tc.name, func(t *testing.T) {
				log := ran + "    --- SKIP: " + tc.skipped + " (0.00s)\n"
				out, ok := runCIDBResults(t, database, log, "TestAlpha")
				if ok != tc.ok {
					t.Errorf("skip of %s: passed=%v, want %v\n%s", tc.skipped, ok, tc.ok, out)
				}
				if !tc.ok && !strings.Contains(out, "test skipped: "+tc.skipped+"\n") {
					t.Errorf("the skip is not named:\n%s", out)
				}
			})
		}
	}
}

func TestCIWorkflowDBTestsResultsCountEveryDiscoveredTest(t *testing.T) {
	for database, other := range map[string]string{"postgres": "mysql", "mysql": "postgres"} {
		t.Run(database, func(t *testing.T) {
			alpha := "--- PASS: TestAlpha (0.01s)\n    --- PASS: TestAlpha/" + database + " (0.01s)\n"
			beta := "--- FAIL: TestBeta (0.01s)\n    --- FAIL: TestBeta/drain/" + database + " (0.01s)\n"
			count := "backend tests run on " + database + ": "
			// -count=2 prints every line twice; a test is still counted once.
			out, ok := runCIDBResults(t, database, alpha+beta+alpha+beta, "TestAlpha", "TestBeta")
			if !ok || out != count+"2\n" {
				t.Errorf("both ran: ok=%v\n%s", ok, out)
			}
			for name, log := range map[string]string{
				"removed":                  alpha,
				"only the top level":       alpha + "--- PASS: TestBeta (0.01s)\n",
				"only the other database":  alpha + "    --- PASS: TestBeta/" + other + " (0.01s)\n",
				"only a case of it":        alpha + "        --- PASS: TestBeta/" + database + "/case (0.01s)\n",
				"a longer name ran":        alpha + "    --- PASS: TestBetaMore/" + database + " (0.01s)\n",
				"the line is only printed": alpha + "    x_test.go:1: --- PASS: TestBeta/" + database + " (0.01s)\n",
			} {
				out, ok := runCIDBResults(t, database, log, "TestAlpha", "TestBeta")
				if ok || !strings.HasPrefix(out, count+"1\n") || !strings.Contains(out, ": TestBeta\n") {
					t.Errorf("%s: ok=%v\n%s", name, ok, out)
				}
			}
			if out, ok := runCIDBResults(t, database, alpha); ok {
				t.Errorf("an empty test list passed:\n%s", out)
			}
		})
	}
}

// The listed whole-test skips are tests made for the other database alone that
// the script's fixed names also select in this job, and nothing else.
func TestCIWorkflowDBTestsResultsAllowOnlyOneDatabaseTests(t *testing.T) {
	source, err := os.ReadFile("scripts/ci-db-results.sh")
	if err != nil {
		t.Fatal(err)
	}
	script, err := os.ReadFile("scripts/ci-db-tests.sh")
	if err != nil {
		t.Fatal(err)
	}
	discovered, err := discoverBackendTests(".", "race")
	if err != nil {
		t.Fatal(err)
	}
	helpers := testFunctionReferences(t)
	sections := regexp.MustCompile(`(?ms)^\t(postgres|mysql)\)$(.*?)^\t\t;;$`)
	allowed := make(map[string][]string)
	for _, section := range sections.FindAllStringSubmatch(string(source), -1) {
		for _, line := range regexp.MustCompile(`(?m)^\t\tallow (\S+)\s+# \S`).FindAllStringSubmatch(section[2], -1) {
			allowed[section[1]] = append(allowed[section[1]], line[1])
		}
	}
	for database, names := range map[string]struct{ own, other string }{
		"postgres": {"hubPostgresTestSchema", "hubMySQLTestDatabase"},
		"mysql":    {"hubMySQLTestDatabase", "hubPostgresTestSchema"},
	} {
		fixed := regexp.MustCompile(`(?m)^\t` + database + `\)\n\t\tlegacy='([^']+)'`).FindStringSubmatch(string(script))
		if fixed == nil || len(allowed[database]) == 0 {
			t.Fatalf("%s: cannot read the fixed names or the allow list", database)
		}
		for _, name := range allowed[database] {
			references, declared := helpers[name]
			switch {
			case !declared:
				t.Errorf("%s allows %s, which does not exist", database, name)
			case references[names.own] || !references[names.other]:
				t.Errorf("%s allows %s, which is not made for the other database alone", database, name)
			case !regexp.MustCompile(fixed[1]).MatchString(name):
				t.Errorf("%s allows %s, which its fixed names do not select", database, name)
			}
			for _, backend := range discovered {
				if backend == name {
					t.Errorf("%s allows the backend test %s", database, name)
				}
			}
			log := "--- SKIP: " + name + " (0.00s)\n    --- PASS: TestAlpha/" + database + " (0.00s)\n"
			if out, ok := runCIDBResults(t, database, log, "TestAlpha"); !ok {
				t.Errorf("%s refuses the listed skip of %s:\n%s", database, name, out)
			}
			// In its own database's job the same skip fails.
			own := map[string]string{"postgres": "mysql", "mysql": "postgres"}[database]
			log = "--- SKIP: " + name + " (0.00s)\n    --- PASS: TestAlpha/" + own + " (0.00s)\n"
			if out, ok := runCIDBResults(t, own, log, "TestAlpha"); ok {
				t.Errorf("%s accepts a skip of %s:\n%s", own, name, out)
			}
		}
	}
}

// testFunctionReferences maps each function of the root test files to the
// identifiers its body uses.
func testFunctionReferences(t *testing.T) map[string]map[string]bool {
	t.Helper()
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	references := make(map[string]map[string]bool)
	for _, path := range files {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil {
				continue
			}
			used := make(map[string]bool)
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				if ident, ok := node.(*ast.Ident); ok {
					used[ident.Name] = true
				}
				return true
			})
			references[fn.Name.Name] = used
		}
	}
	return references
}
