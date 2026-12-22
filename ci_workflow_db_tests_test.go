package panewire

import (
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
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
				"store-copy":          "'^TestHubStoreCopy(RoundTrips|MySQLFreshStats|FromOlderSourceWithoutDeliveryTables_t6486|HighWaterSkipsMissingOlderSourceTables_t6507|FromOlderSourceWithoutNoticeColumns_t6821|KeepsBackfilledNoticeMarks_t6326|RefusesUnbackfilledSource_t6326)$|^TestObligationStoreContractCopyCarriesMarking$'",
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

// The variables that hand a test its CI database. They are declared outside any
// function, and not as constants, so that the check does not find itself.
var (
	ciDatabaseURLs = map[string]string{
		"postgres": "PANEWIRE_TEST_HUB_DATABASE_URL",
		"mysql":    "PANEWIRE_TEST_HUB_MYSQL_URL",
	}
	ciSchemaDocURL = "PANEWIRE_SCHEMA_DOC_MYSQL_URL"
)

// ciRunStep is one go test -run command of a workflow step.
type ciRunStep struct {
	name     string
	selector *regexp.Regexp
	env      map[string]string
}

// ciRunSteps lists a job's unconditional go test commands with a fixed -run
// selector; the "$pattern" runs are the script's selection.
func ciRunSteps(t *testing.T, job ciPRJob) []ciRunStep {
	t.Helper()
	command := regexp.MustCompile(`(?m)go test .*-run '([^']+)' \.(?: |$)`)
	var steps []ciRunStep
	for _, step := range job.Steps {
		if step.If != "" {
			continue
		}
		for _, match := range command.FindAllStringSubmatch(step.Run, -1) {
			steps = append(steps, ciRunStep{step.Name, regexp.MustCompile(match[1]), step.Env})
		}
	}
	return steps
}

func ciTestsReaching(t *testing.T, dir, env string, tags ...string) map[string]string {
	t.Helper()
	found, err := discoverTestFilesReaching(dir, tags, strconv.Quote(env))
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// ciUnrunDBTests lists the tests under dir that open a CI database and that the
// job for it does not run. A test that reaches both databases without a backend
// helper may need both at once, so the mysql job's store copy step, which has
// both, must select it: the postgres job has no MySQL.
func ciUnrunDBTests(t *testing.T, dir string) []string {
	t.Helper()
	postgresURL, mysqlURL := ciDatabaseURLs["postgres"], ciDatabaseURLs["mysql"]
	var storeCopy []ciRunStep
	for _, step := range ciRunSteps(t, readCIPRJobs(t)["mysql"]) {
		if step.name == "store copy round trips" && step.env[postgresURL] != "" && step.env[mysqlURL] != "" {
			storeCopy = append(storeCopy, step)
		}
	}
	// The store copy and schema doc steps build without tags.
	untagged := ciTestsReaching(t, dir, postgresURL)
	unrun := make(map[string]bool)
	for _, tags := range [][]string{nil, {"race"}} {
		backend, err := discoverBackendTestFiles(dir, tags...)
		if err != nil {
			t.Fatal(err)
		}
		reached := map[string]map[string]string{
			"postgres": ciTestsReaching(t, dir, postgresURL, tags...),
			"mysql":    ciTestsReaching(t, dir, mysqlURL, tags...),
		}
		for database, other := range map[string]string{"postgres": "mysql", "mysql": "postgres"} {
			pattern := readCIDBTestsPattern(t, dir, database, tags...)
			for name := range reached[database] {
				_, reachesOther := reached[other][name]
				if _, isBackend := backend[name]; reachesOther && !isBackend {
					_, built := untagged[name]
					if !built || !slices.ContainsFunc(storeCopy, func(step ciRunStep) bool { return step.selector.MatchString(name) }) {
						unrun[name+" does not run in the store copy step, which has both databases"] = true
					}
				} else if !pattern.MatchString(name) {
					unrun[name+" does not run in the "+database+" job"] = true
				}
			}
		}
	}
	// The schema doc workflow has a MySQL of its own.
	schemaDoc := ciRunSteps(t, readWorkflowJobs(t, ".github/workflows/schema-doc.yml")["schema-doc"])
	for name := range ciTestsReaching(t, dir, ciSchemaDocURL) {
		if !slices.ContainsFunc(schemaDoc, func(step ciRunStep) bool {
			return step.env[ciSchemaDocURL] != "" && step.selector.MatchString(name)
		}) {
			unrun[name+" does not run in the schema-doc job"] = true
		}
	}
	return slices.Sorted(maps.Keys(unrun))
}

func TestCIWorkflowDBTestsRunEveryTestThatOpensADatabase(t *testing.T) {
	// A renamed variable would leave the check with nothing to look at.
	for _, env := range []string{ciDatabaseURLs["postgres"], ciDatabaseURLs["mysql"], ciSchemaDocURL} {
		if len(ciTestsReaching(t, ".", env)) == 0 {
			t.Errorf("no test reads %s", env)
		}
	}
	if unrun := ciUnrunDBTests(t, "."); len(unrun) > 0 {
		t.Errorf("add a helper with a subtest per database to discoverBackendTestFiles; else name a one-database test in scripts/ci-db-tests.sh and a two-database test in the store copy step:\n%s", strings.Join(unrun, "\n"))
	}
}

func TestCIWorkflowDBTestsCheckNamesTestsNoJobRuns(t *testing.T) {
	dir := scratchDBTestsTree(t, map[string]string{
		"helpers_test.go": `package panewire
import ("os"; "testing")
const orchardURL = "PANEWIRE_TEST_HUB_DATABASE_URL"
func hubPostgresTestSchema(t *testing.T) { os.Getenv(orchardURL) }
func hubMySQLTestDatabase(t *testing.T) { os.Getenv("PANEWIRE_TEST_HUB_MYSQL_URL") }
func laneInboxBackends(t *testing.T) { hubPostgresTestSchema(t); hubMySQLTestDatabase(t) }
func orchard(t *testing.T) { hubPostgresTestSchema(t) }
func grove(t *testing.T) { hubMySQLTestDatabase(t) }
func meadow(t *testing.T) { os.LookupEnv(orchardURL) }
`,
		"backend_test.go": `package panewire
import "testing"
func TestBackend(t *testing.T) { laneInboxBackends(t) }
func TestThroughOrchard(t *testing.T) { orchard(t) }
func TestThroughGrove(t *testing.T) { grove(t) }
func TestThroughBoth(t *testing.T) { orchard(t); grove(t) }
func TestOpensItself(t *testing.T) { meadow(t) }
func TestHubStoreCopyRoundTrips(t *testing.T) { orchard(t); grove(t) }
func TestMustAckThroughBoth(t *testing.T) { orchard(t); grove(t) }
`,
	})
	// TestBackend is in both patterns and the copy test in the store copy step.
	// Both patterns select TestMustAckThroughBoth, but each job has one URL.
	want := []string{
		"TestMustAckThroughBoth does not run in the store copy step, which has both databases",
		"TestOpensItself does not run in the postgres job",
		"TestThroughBoth does not run in the store copy step, which has both databases",
		"TestThroughGrove does not run in the mysql job",
		"TestThroughOrchard does not run in the postgres job",
	}
	if got := ciUnrunDBTests(t, dir); !slices.Equal(got, want) {
		t.Errorf("unrun tests:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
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
func TestKiwi(t *testing.T) { forEachHubInboxStorage(t) }
`,
		"helpers_test.go": `package panewire
import "testing"
func orchard(t *testing.T) { fruit(t) }
func fruit(t *testing.T) { forEachLaneInboxBackend(t) }
func forEachLaneInboxBackend(t *testing.T) { laneInboxBackends() }
func laneInboxBackends() {}
func forEachHubInboxStorage(t *testing.T) {}
`,
	}
	for path, source := range fixtures {
		writeScratchFile(t, dir, path, source)
	}
	for _, database := range []string{"postgres", "mysql"} {
		pattern := readCIDBTestsPattern(t, dir, database)
		for _, name := range []string{"TestBanana", "TestPear", "TestKiwi"} {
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
