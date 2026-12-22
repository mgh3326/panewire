package panewire

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestCIWorkflowDBTestsCoverEveryBackendTest(t *testing.T) {
	jobs := readCIPRJobs(t)
	for _, database := range []string{"postgres", "mysql"} {
		t.Run(database, func(t *testing.T) {
			// The PR steps run with -race and the main steps without, and
			// each discovers with its own build tags.
			for _, tags := range [][]string{nil, {"race"}} {
				names, err := discoverBackendTests(".", tags...)
				if err != nil {
					t.Fatal(err)
				}
				pattern := readCIDBTestsPattern(t, ".", database, tags...)
				for _, name := range names {
					if !pattern.MatchString(name) {
						t.Errorf("%s %v misses %s", database, tags, name)
					}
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
						logFile := `"$RUNNER_TEMP/` + log + `.log"`
						if !strings.Contains(line, ` -run "$pattern" . `) ||
							!strings.HasSuffix(line, "| tee "+logFile+" || status=$?") {
							continue
						}
						tags := ""
						if strings.Contains(line, " -race ") {
							tags = " race"
							// go test's default 10m is too short for two
							// race runs of this set on a slow runner.
							if !strings.Contains(line, " -timeout 20m ") {
								t.Errorf("%s race step has no 20m timeout: %s", database, line)
							}
						}
						const testsFile = `"$RUNNER_TEMP/backend-tests.txt"`
						before := []string{
							"pattern=$(scripts/ci-db-tests.sh " + database + tags + ")",
							"scripts/ci-db-tests.sh names" + tags + " > " + testsFile,
							"status=0",
						}
						after := []string{
							"scripts/ci-db-results.sh " + database + " " + logFile + " " + testsFile,
							`exit "$status"`,
						}
						if i >= len(before) && i+len(after) < len(lines) &&
							slices.Equal(lines[i-len(before):i], before) &&
							slices.Equal(lines[i+1:i+1+len(after)], after) {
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
					t.Errorf("%s must discover, run and check exactly once, found %d", log, count)
				}
			}
		})
	}
}

// The names the finder returned at 032a3982, kept as a file so that this check
// does not depend on the finder. A renamed or deleted test needs no edit.
func TestCIWorkflowDBTestsKeepTheBaseBackendTests(t *testing.T) {
	raw, err := os.ReadFile("testdata/ci_db_backend_tests_032a3982.txt")
	if err != nil {
		t.Fatal(err)
	}
	names := strings.Fields(string(raw))
	if len(names) != 85 {
		t.Fatalf("the fixed list holds %d names, want 85", len(names))
	}

	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	declaration := regexp.MustCompile(`(?m)^func (Test\w*)\(`)
	declared := make(map[string]bool)
	for _, file := range files {
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range declaration.FindAllStringSubmatch(string(source), -1) {
			declared[match[1]] = true
		}
	}
	missing := func(pattern *regexp.Regexp) []string {
		var missed []string
		for _, name := range names {
			if declared[name] && !pattern.MatchString(name) {
				missed = append(missed, name)
			}
		}
		return missed
	}

	// A name only discovery selects, not one of the fixed names of the script.
	const removed = "TestSpawnQueueRetryable_t6084"
	if !slices.Contains(names, removed) || !declared[removed] {
		t.Fatalf("pick another test for the removal check: %s is gone", removed)
	}
	for _, database := range []string{"postgres", "mysql"} {
		for _, tags := range [][]string{nil, {"race"}} {
			pattern := readCIDBTestsPattern(t, ".", database, tags...)
			if missed := missing(pattern); len(missed) > 0 {
				t.Errorf("%s %v misses %v", database, tags, missed)
			}
			without := strings.Replace(pattern.String(), "|"+removed+"|", "|", 1)
			if missed := missing(regexp.MustCompile(without)); !slices.Equal(missed, []string{removed}) {
				t.Errorf("%s %v without %s: check reported %v", database, tags, removed, missed)
			}
		}
	}
}

func TestCIWorkflowDBTestsDiscoveryFollowsMethodsAndBuildTags(t *testing.T) {
	dir := scratchDBTestsTree(t, map[string]string{
		"backend_test.go": `package panewire
import "testing"
func TestThroughMethod(t *testing.T) { var f orchard; f.seed(t) }
func TestThroughMethodValue(t *testing.T) { var f orchard; t.Run("case", f.seed) }
func TestThroughTwoMethods(t *testing.T) { (&grove{}).plant(t) }
func TestSameMethodName(t *testing.T) { var f meadow; f.seed(t) }
func TestNoMethod(t *testing.T) { var f meadow; f.mow(t) }
`,
		"helpers_test.go": `package panewire
import "testing"
type orchard struct{}
func (orchard) seed(t *testing.T) { forEachLaneInboxBackend(t) }
type grove struct{ trees orchard }
func (g *grove) plant(t *testing.T) { g.trees.seed(t) }
type meadow struct{}
func (meadow) seed(t *testing.T) {}
func (meadow) mow(t *testing.T) {}
func forEachLaneInboxBackend(t *testing.T) { laneInboxBackends() }
func laneInboxBackends() {}
`,
		"race_only_test.go": `//go:build race

package panewire
import "testing"
func TestRaceOnly(t *testing.T) { laneInboxBackends() }
`,
	})
	// TestSameMethodName calls a seed that reaches no helper: methods are
	// matched by name, so it is listed too.
	want := []string{"TestSameMethodName", "TestThroughMethod", "TestThroughMethodValue", "TestThroughTwoMethods"}
	if got := strings.Fields(runDBTestsScript(t, dir, "names")); !slices.Equal(got, want) {
		t.Errorf("without tags: %v, want %v", got, want)
	}
	want = append([]string{"TestRaceOnly"}, want...)
	if got := strings.Fields(runDBTestsScript(t, dir, "names", "race")); !slices.Equal(got, want) {
		t.Errorf("with race: %v, want %v", got, want)
	}
	for _, database := range []string{"postgres", "mysql"} {
		if !readCIDBTestsPattern(t, dir, database, "race").MatchString("TestRaceOnly") {
			t.Errorf("%s race pattern misses the race-only test", database)
		}
		if readCIDBTestsPattern(t, dir, database).MatchString("TestRaceOnly") {
			t.Errorf("%s pattern without tags lists the race-only test", database)
		}
	}
}

// scratchDBTestsTree is a source tree holding the discovery script and files.
func scratchDBTestsTree(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for _, path := range []string{"ci_db_tests_discovery_test.go", "scripts/ci-db-tests.sh"} {
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		writeScratchFile(t, dir, path, string(source))
	}
	for path, source := range files {
		writeScratchFile(t, dir, path, source)
	}
	return dir
}

func writeScratchFile(t *testing.T, dir, path, source string) {
	t.Helper()
	full := filepath.Join(dir, path)
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatal(err)
	}
	mode := os.FileMode(0o600)
	if strings.HasSuffix(path, ".sh") {
		mode = 0o700
	}
	if err := os.WriteFile(full, []byte(source), mode); err != nil {
		t.Fatal(err)
	}
}

func TestDBTestsScriptDiscoversNewTestsAndRejectsEmptySource(t *testing.T) {
	dir := scratchDBTestsTree(t, nil)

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
		writeScratchFile(t, dir, path, source)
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

func runDBTestsScript(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("bash", append([]string{"scripts/ci-db-tests.sh"}, args...)...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ci-db-tests.sh %v: %v\n%s", args, err, out)
	}
	return string(out)
}

func readCIDBTestsPattern(t *testing.T, dir, database string, tags ...string) *regexp.Regexp {
	t.Helper()
	out := runDBTestsScript(t, dir, append([]string{database}, tags...)...)
	pattern, err := regexp.Compile(strings.TrimSpace(out))
	if err != nil {
		t.Fatalf("ci-db-tests.sh %s produced an invalid pattern: %v", database, err)
	}
	return pattern
}
