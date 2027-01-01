package panewire

import (
	"os/exec"
	"path/filepath"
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

// A skip of any kind fails the step: MySQL is the only server database, and the
// job has it.
func TestCIWorkflowDBTestsResultsRefuseEverySkip(t *testing.T) {
	ran := "=== RUN   TestAlpha\n--- PASS: TestAlpha (0.01s)\n    --- PASS: TestAlpha/mysql (0.01s)\n"
	if out, ok := runCIDBResults(t, "mysql", ran, "TestAlpha"); !ok {
		t.Fatalf("a log without a skip failed:\n%s", out)
	}
	for name, skipped := range map[string]string{
		"its own database's subtest":           "TestAlpha/mysql",
		"a case of its own database's subtest": "TestAlpha/mysql/case",
		"the sqlite subtest":                   "TestAlpha/sqlite",
		"a subtest of another name":            "TestAlpha/other",
		"a whole test":                         "TestBeta",
		"a whole test with MySQL in its name":  "TestBetaMySQLThing",
	} {
		t.Run(name, func(t *testing.T) {
			log := ran + "    --- SKIP: " + skipped + " (0.00s)\n"
			out, ok := runCIDBResults(t, "mysql", log, "TestAlpha")
			if ok || !strings.Contains(out, "test skipped: "+skipped+"\n") {
				t.Errorf("skip of %s: passed=%v\n%s", skipped, ok, out)
			}
		})
	}
}

func TestCIWorkflowDBTestsResultsCountEveryDiscoveredTest(t *testing.T) {
	for database, other := range map[string]string{"mysql": "sqlite"} {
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
