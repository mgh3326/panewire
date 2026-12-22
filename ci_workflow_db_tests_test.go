package panewire

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestCIWorkflowDBTestsCoverEveryBackendTest(t *testing.T) {
	names, err := discoverBackendTests(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) < 84 {
		t.Fatalf("found %d backend tests, fewer than the 84 on the base", len(names))
	}
	jobs := readCIPRJobs(t)
	for _, database := range []string{"postgres", "mysql"} {
		t.Run(database, func(t *testing.T) {
			pattern := readCIDBTestsPattern(t, ".", database)
			for _, name := range names {
				if !pattern.MatchString(name) {
					t.Errorf("%s misses %s", database, name)
				}
			}

			// Other selectors belong to the dedicated migration, copy, and
			// dual-database obligation steps. The PR and main store steps
			// must both use the discovered pattern.
			dedicated := map[string]string{
				"postgres-migrate":    "'HubServerOpensPostgresInbox|HubDatabaseURL'",
				"store-copy":          "'^TestHubStoreCopy(RoundTrips|MySQLFreshStats|FromOlderSourceWithoutDeliveryTables_t6486|HighWaterSkipsMissingOlderSourceTables_t6507|FromOlderSourceWithoutNoticeColumns_t6821)$'",
				"obligation-contract": "'ObligationStoreContract'",
			}
			storeSteps := map[string]int{
				database + "-test":  0,
				database + "-store": 0,
			}
			for _, step := range jobs[database].Steps {
				lines := strings.Split(step.Run, "\n")
				for i, line := range lines {
					if !strings.Contains(line, "go test ") || !strings.Contains(line, "-run") {
						continue
					}
					for log, selector := range dedicated {
						if strings.HasSuffix(line, `"$RUNNER_TEMP/`+log+`.log"`) &&
							strings.Contains(line, " -run "+selector+" . ") {
							line = ""
							break
						}
					}
					if line == "" {
						continue
					}
					for log := range storeSteps {
						if strings.HasSuffix(line, `"$RUNNER_TEMP/`+log+`.log"`) &&
							strings.Contains(line, ` -run "$pattern" . `) &&
							i > 0 && lines[i-1] == "pattern=$(scripts/ci-db-tests.sh "+database+")" {
							storeSteps[log]++
							line = ""
							break
						}
					}
					if line != "" {
						t.Errorf("unexpected -run selection in %s: %s", database, line)
					}
				}
			}
			for log, count := range storeSteps {
				if count != 1 {
					t.Errorf("%s must use ci-db-tests.sh exactly once, found %d", log, count)
				}
			}
		})
	}
}

func TestDBTestsScriptDiscoversNewTestsAndRejectsEmptySource(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "scripts"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"ci_db_tests_discovery_test.go", "scripts/ci-db-tests.sh"} {
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), source, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	for _, database := range []string{"postgres", "mysql"} {
		cmd := exec.Command("bash", "scripts/ci-db-tests.sh", database)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "no backend tests discovered") {
			t.Fatalf("%s accepted empty discovery or failed unexpectedly: %v\n%s", database, err, out)
		}
	}

	fixtures := map[string]string{
		"backend_test.go": `package panewire
import "testing"
func TestBanana(t *testing.T) { laneInboxBackends() }
func TestPear(t *testing.T) { t.Run("case", orchard) }
func TestOrange(t *testing.T) { laneInboxBackends := func() {}; laneInboxBackends() }
func TestPeach(t *testing.T) { orchard := struct{ laneInboxBackends func() }{}; orchard.laneInboxBackends() }
`,
		"helpers_test.go": `package panewire
import "testing"
func orchard(t *testing.T) { fruit(t) }
func fruit(t *testing.T) { forEachLaneInboxBackend(t) }
func forEachLaneInboxBackend(t *testing.T) { laneInboxBackends() }
func laneInboxBackends() {}
`,
	}
	for path, source := range fixtures {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(source), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, database := range []string{"postgres", "mysql"} {
		pattern := readCIDBTestsPattern(t, dir, database)
		for _, name := range []string{"TestBanana", "TestPear"} {
			if !pattern.MatchString(name) || pattern.MatchString("Before"+name) || pattern.MatchString(name+"After") {
				t.Errorf("%s fails exact selection for %s: %s", database, name, pattern)
			}
		}
		for _, name := range []string{"TestOrange", "TestPeach"} {
			if pattern.MatchString(name) {
				t.Errorf("%s unexpectedly selects %s: %s", database, name, pattern)
			}
		}
	}
}

func readCIDBTestsPattern(t *testing.T, dir, database string) *regexp.Regexp {
	t.Helper()
	cmd := exec.Command("bash", "scripts/ci-db-tests.sh", database)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ci-db-tests.sh %s: %v\n%s", database, err, out)
	}
	pattern, err := regexp.Compile(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("ci-db-tests.sh %s produced an invalid pattern: %v", database, err)
	}
	return pattern
}
