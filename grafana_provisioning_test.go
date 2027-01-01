package panewire

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
)

// fleetEventLabels are the only labels the Alloy pipeline puts on fleet
// events (plus source and the external machine_id/env); a query that selects
// on job, reason or detail as a stream label would match nothing.
var fleetEventStreamSelector = regexp.MustCompile(`\{([^{}]*source="fleet_events"[^{}]*)\}`)

func checkFleetEventQuery(t *testing.T, where, expr string) {
	t.Helper()
	selector := fleetEventStreamSelector.FindStringSubmatch(expr)
	if selector == nil {
		t.Fatalf("%s: query does not select source=\"fleet_events\": %s", where, expr)
	}
	for _, matcher := range strings.Split(selector[1], ",") {
		name, _, _ := strings.Cut(strings.TrimSpace(matcher), "=")
		name = strings.TrimRight(name, "!~")
		switch name {
		case "source", "host", "os_host", "tool", "kind", "outcome":
		default:
			t.Fatalf("%s: selects on %q, which is not a fleet event label: %s", where, name, expr)
		}
	}
	if strings.Count(expr, "(") != strings.Count(expr, ")") || strings.Count(expr, "[") != strings.Count(expr, "]") {
		t.Fatalf("%s: unbalanced query: %s", where, expr)
	}
}

func fleetEventQuerySelects(expr string, labels map[string]string) bool {
	selector := fleetEventStreamSelector.FindStringSubmatch(expr)
	if selector == nil {
		return false
	}
	for _, matcher := range strings.Split(selector[1], ",") {
		matcher = strings.TrimSpace(matcher)
		name, value, isRegexp := strings.Cut(matcher, "=~")
		if !isRegexp {
			name, value, _ = strings.Cut(matcher, "=")
		}
		name, value = strings.TrimSpace(name), strings.Trim(value, `"`)
		if isRegexp {
			pattern, err := regexp.Compile(value)
			if err != nil || !pattern.MatchString(labels[name]) {
				return false
			}
		} else if labels[name] != value {
			return false
		}
	}
	if strings.Contains(expr, `request_id="request_id"`) {
		if strings.Contains(expr, `request_id != ""`) && labels["request_id"] == "" {
			return false
		}
		if strings.Contains(expr, `request_id = ""`) && labels["request_id"] != "" {
			return false
		}
	}
	return true
}

func TestGrafanaRefusalQueriesSelectOneEmitterPerAttempt(t *testing.T) {
	dashboardRaw, err := os.ReadFile("deploy/grafana/fleet-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var dashboard struct {
		Panels []struct {
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(dashboardRaw, &dashboard); err != nil {
		t.Fatal(err)
	}
	var panelExpr string
	for _, panel := range dashboard.Panels {
		if panel.Title == "Spawn refusals by host and reason" && len(panel.Targets) > 0 {
			panelExpr = panel.Targets[0].Expr
		}
	}
	alertRaw, err := os.ReadFile("deploy/grafana/fleet-alert-rules.json")
	if err != nil {
		t.Fatal(err)
	}
	var alertGroup grafanaRuleGroup
	if err := json.Unmarshal(alertRaw, &alertGroup); err != nil {
		t.Fatal(err)
	}
	var alertExpr string
	for _, rule := range alertGroup.Rules {
		if rule.Title == "Repeated spawn refusals" && len(rule.Data) > 0 {
			alertExpr, _ = rule.Data[0].Model["expr"].(string)
		}
	}
	queries := map[string]string{"refusal panel": panelExpr, "refusal alert": alertExpr}
	fixtures := []struct {
		name   string
		labels map[string]string
		want   bool
	}{
		{"hub final refusal", map[string]string{"source": "fleet_events", "host": "ncp", "tool": "panewire", "kind": "spawn", "outcome": "refused", "request_id": "r-1"}, true},
		{"same-host node intermediate spawn refusal", map[string]string{"source": "fleet_events", "host": "ncp", "tool": "panewire", "kind": "spawn", "outcome": "refused"}, false},
		{"legacy hub refusal with request id", map[string]string{"source": "fleet_events", "host": "ncp", "tool": "runtug", "kind": "spawn", "outcome": "failed", "request_id": "r-2"}, true},
		{"node_spawn refusal", map[string]string{"source": "fleet_events", "host": "ncp", "tool": "panewire", "kind": "node_spawn", "outcome": "refused"}, false},
		{"successful spawn", map[string]string{"source": "fleet_events", "host": "ncp", "tool": "panewire", "kind": "spawn", "outcome": "ok"}, false},
	}
	for queryName, expr := range queries {
		for _, fixture := range fixtures {
			if got := fleetEventQuerySelects(expr, fixture.labels); got != fixture.want {
				t.Errorf("%s selected %s=%v, want %v; query=%s", queryName, fixture.name, got, fixture.want, expr)
			}
		}
	}
}

func TestGrafanaDashboardIsValidAndUsesTheLabelContract(t *testing.T) {
	raw, err := os.ReadFile("deploy/grafana/fleet-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var dashboard struct {
		UID    string `json:"uid"`
		Panels []struct {
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dashboard); err != nil {
		t.Fatal(err)
	}
	titles := map[string]bool{}
	for _, panel := range dashboard.Panels {
		titles[panel.Title] = true
		if len(panel.Targets) == 0 {
			t.Fatalf("panel %q has no query", panel.Title)
		}
		for _, target := range panel.Targets {
			checkFleetEventQuery(t, panel.Title, target.Expr)
		}
	}
	for _, want := range []string{"Spawn refusals by host and reason", "Request-ID-less node-side spawn refusals", "Review outcomes", "Node spawn refusals by reason", "Quota observation age (minutes) at refusal", "Placements by chosen host", "Placement decisions: placed vs final refusals by host", "Fleet events by host"} {
		if !titles[want] {
			t.Fatalf("dashboard lacks panel %q", want)
		}
	}
	panelsByTitle := map[string]string{}
	for _, panel := range dashboard.Panels {
		if len(panel.Targets) > 0 {
			panelsByTitle[panel.Title] = panel.Targets[0].Expr
		}
	}
	placement := panelsByTitle["Placements by chosen host"]
	if !strings.Contains(placement, `outcome="placed"`) || !strings.Contains(placement, `request_id = ""`) || strings.Contains(placement, `request_id != ""`) {
		t.Errorf("placements must count node placed lines without a request_id: %s", placement)
	}
	refusals := panelsByTitle["Spawn refusals by host and reason"]
	if strings.Contains(refusals, `host="ncp"`) || !strings.Contains(refusals, `kind="spawn"`) || strings.Contains(refusals, `node_spawn`) || !strings.Contains(refusals, `tool=~"runtug|panewire"`) || !strings.Contains(refusals, `request_id != ""`) {
		t.Errorf("refusal panel must count only coordinator spawn results and retain legacy tool events: %s", refusals)
	}
	localSpawnRefusals := panelsByTitle["Request-ID-less node-side spawn refusals"]
	if !strings.Contains(localSpawnRefusals, `kind="spawn"`) || !strings.Contains(localSpawnRefusals, `request_id = ""`) {
		t.Errorf("node-side spawn refusal panel must select request-ID-less records: %s", localSpawnRefusals)
	}
	nodeRefusals := panelsByTitle["Node spawn refusals by reason"]
	if !strings.Contains(nodeRefusals, `outcome=~"refused|failed"`) {
		t.Errorf("node refusal panel must filter outcomes: %s", nodeRefusals)
	}
	for title, kind := range map[string]string{
		"Placement refusals by reason":                          "kind=\"placement\"",
		"Quota shadow agreement by kind":                        "kind=~\"quota_gate_shadow|quota_pools_shadow\"",
		"Placement candidate exclusion records":                 "kind=\"placement\"",
		"Placement decisions: placed vs final refusals by host": "kind=\"placement\"",
	} {
		if !strings.Contains(panelsByTitle[title], kind) {
			t.Errorf("dashboard lacks a query for %q with %s: %s", title, kind, panelsByTitle[title])
		}
	}
	if !strings.Contains(panelsByTitle["Placement refusals by reason"], `request_id="request_id"`) || !strings.Contains(panelsByTitle["Placement refusals by reason"], `request_id != ""`) {
		t.Errorf("placement refusals must select hub records by request_id: %s", panelsByTitle["Placement refusals by reason"])
	}
	for _, panel := range dashboard.Panels {
		if panel.Title != "Placement decisions: placed vs final refusals by host" {
			continue
		}
		if len(panel.Targets) != 2 || !strings.Contains(panel.Targets[0].Expr, `outcome="placed"`) || !strings.Contains(panel.Targets[0].Expr, `request_id = ""`) || !strings.Contains(panel.Targets[1].Expr, `outcome="refused"`) || !strings.Contains(panel.Targets[1].Expr, `request_id != ""`) {
			t.Errorf("placement decisions must count node placed lines without a request_id and hub refusals with one: %+v", panel.Targets)
		}
	}
	if !strings.Contains(panelsByTitle["Spawn stuck and held by branch"], `kind="spawn"`) || !strings.Contains(panelsByTitle["Spawn stuck and held by branch"], `outcome="stuck"`) {
		t.Errorf("stuck series must select spawn outcome=stuck: %s", panelsByTitle["Spawn stuck and held by branch"])
	}
	for _, panel := range dashboard.Panels {
		if panel.Title == "Spawn stuck and held by branch" && (len(panel.Targets) != 2 || !strings.Contains(panel.Targets[1].Expr, `kind="spawn_held"`)) {
			t.Errorf("held series must separately select spawn_held: %+v", panel.Targets)
		}
	}
	if strings.Contains(strings.ToLower(panelsByTitle["Placement decisions: placed vs final refusals by host"]), "completed") {
		t.Error("placement decision panel must not claim completion")
	}
	if dashboard.UID != "fleet-observability" {
		t.Fatalf("uid %q", dashboard.UID)
	}
}

// gridFixtureLine is one fleet-event line as the Alloy pipeline sees it: host
// is its stream label, and fields are the JSON keys that | json reads.
type gridFixtureLine struct {
	host   string
	fields map[string]string
}

var (
	fleetCountQuery  = regexp.MustCompile(`^sum by \(([^)]*)\) \(count_over_time\(\{([^}]*)\}(.*)\s\[\$__auto\]\)\)$`)
	fleetFieldFilter = regexp.MustCompile(`^(\w+) (=|!=) "([^"]*)"$`)
)

// evalFleetCountQuery counts the fixture lines a dashboard count query selects,
// grouped by its sum by labels. It evaluates only the shapes the dashboard uses
// (an equality stream selector, | json, and request_id presence filters) and
// fails on any other stage, so a query the table cannot read cannot pass.
func evalFleetCountQuery(t *testing.T, expr string, lines []gridFixtureLine) map[string]int {
	t.Helper()
	parts := fleetCountQuery.FindStringSubmatch(expr)
	if parts == nil {
		t.Fatalf("not a sum-by count over a stream selector: %s", expr)
	}
	matchers := map[string]string{}
	for _, matcher := range strings.Split(parts[2], ",") {
		name, value, ok := strings.Cut(strings.TrimSpace(matcher), "=")
		if !ok {
			t.Fatalf("stream matcher %q is not name=value: %s", matcher, expr)
		}
		matchers[name] = strings.Trim(value, `"`)
	}
	var stages []string
	for _, stage := range strings.Split(parts[3], "|") {
		if stage = strings.TrimSpace(stage); stage != "" {
			stages = append(stages, stage)
		}
	}
	var groupBy []string
	for _, name := range strings.Split(parts[1], ",") {
		groupBy = append(groupBy, strings.TrimSpace(name))
	}
	counts := map[string]int{}
	for _, line := range lines {
		labels := map[string]string{"source": "fleet_events", "host": line.host, "tool": line.fields["tool"], "kind": line.fields["kind"], "outcome": line.fields["outcome"]}
		selected := true
		for name, want := range matchers {
			if labels[name] != want {
				selected = false
			}
		}
		if !selected {
			continue
		}
		for _, stage := range stages {
			if strings.HasPrefix(stage, "json ") {
				continue
			}
			filter := fleetFieldFilter.FindStringSubmatch(stage)
			if filter == nil {
				t.Fatalf("unsupported stage %q: %s", stage, expr)
			}
			got := line.fields[filter[1]]
			if (filter[2] == "=" && got != filter[3]) || (filter[2] == "!=" && got == filter[3]) {
				selected = false
			}
		}
		if !selected {
			continue
		}
		key := make([]string, 0, len(groupBy))
		for _, name := range groupBy {
			if name == "host" {
				key = append(key, line.host)
			} else {
				key = append(key, line.fields[name])
			}
		}
		counts[strings.Join(key, "/")]++
	}
	return counts
}

// TestGrafanaPlacementPanelsCountWhatIsWritten feeds fixture lines through the
// placement panels' queries. The hub writes a placement line with a request_id
// only for a final refusal, and the executing node writes a success without
// one, so the panels must count each kind of line exactly where it belongs.
func TestGrafanaPlacementPanelsCountWhatIsWritten(t *testing.T) {
	raw, err := os.ReadFile("deploy/grafana/fleet-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var dashboard struct {
		Panels []struct {
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dashboard); err != nil {
		t.Fatal(err)
	}
	exprs := map[string][]string{}
	for _, panel := range dashboard.Panels {
		for _, target := range panel.Targets {
			exprs[panel.Title] = append(exprs[panel.Title], target.Expr)
		}
	}
	placed := exprs["Placements by chosen host"]
	decisions := exprs["Placement decisions: placed vs final refusals by host"]
	fleetEvents := exprs["Fleet events by host"]
	if len(placed) != 1 || len(decisions) != 2 || len(fleetEvents) != 1 {
		t.Fatalf("panels have %d, %d and %d queries, want 1, 2 and 1", len(placed), len(decisions), len(fleetEvents))
	}

	lines := []gridFixtureLine{
		// A node's success: placed, no request_id, chosen host set.
		{host: "node-b", fields: map[string]string{"tool": "panewire", "kind": "placement", "outcome": "placed", "chosen": "node-b", "reason": "forced"}},
		// A node's refusal with no request_id: counts nowhere in the two panels.
		{host: "node-b", fields: map[string]string{"tool": "panewire", "kind": "placement", "outcome": "refused", "reason": "no_rung"}},
		// The hub's final refusal: counts once as refused, under the hub's name.
		{host: "hub-a", fields: map[string]string{"tool": "panewire", "kind": "placement", "outcome": "refused", "reason": "no_rung", "request_id": "r-1"}},
		// A placed line that carries a request_id is not a node success.
		{host: "hub-a", fields: map[string]string{"tool": "panewire", "kind": "placement", "outcome": "placed", "chosen": "node-b", "reason": "policy_order", "request_id": "r-2"}},
		// Other kinds count only in the fleet events panel.
		{host: "node-b", fields: map[string]string{"tool": "panewire", "kind": "spawn", "outcome": "ok"}},
	}
	rows := []struct {
		name     string
		expr     string
		want     map[string]int
		filtered bool
	}{
		{"placements by chosen host", placed[0], map[string]int{"node-b": 1}, true},
		{"decisions, placed", decisions[0], map[string]int{"node-b": 1}, true},
		{"decisions, refused", decisions[1], map[string]int{"hub-a": 1}, true},
		{"fleet events by host", fleetEvents[0], map[string]int{"node-b": 3, "hub-a": 2}, false},
	}
	for _, row := range rows {
		checkFleetEventQuery(t, row.name, row.expr)
		if got := evalFleetCountQuery(t, row.expr, lines); !reflect.DeepEqual(got, row.want) {
			t.Errorf("%s counted %v, want %v; query: %s", row.name, got, row.want, row.expr)
		}
		if !row.filtered {
			continue
		}
		// Without its request_id filter the row must count a line it should not:
		// the fixtures have to catch the filter being taken out.
		unfiltered := strings.NewReplacer(`| request_id != ""`, "", `| request_id = ""`, "").Replace(row.expr)
		if unfiltered == row.expr {
			t.Fatalf("%s has no request_id filter to take out: %s", row.name, row.expr)
		}
		if got := evalFleetCountQuery(t, unfiltered, lines); reflect.DeepEqual(got, row.want) {
			t.Errorf("%s still counts %v without its request_id filter; the fixtures do not catch it", row.name, got)
		}
	}
}

type grafanaRuleGroup struct {
	Title     string `json:"title"`
	FolderUID string `json:"folderUid"`
	Interval  int    `json:"interval"`
	Rules     []struct {
		UID                  string `json:"uid"`
		Title                string `json:"title"`
		Condition            string `json:"condition"`
		FolderUID            string `json:"folderUID"`
		RuleGroup            string `json:"ruleGroup"`
		NotificationSettings *struct {
			Receiver string `json:"receiver"`
		} `json:"notification_settings"`
		Data []struct {
			RefID         string         `json:"refId"`
			DatasourceUID string         `json:"datasourceUid"`
			Model         map[string]any `json:"model"`
		} `json:"data"`
	} `json:"rules"`
}

func TestGrafanaAlertRulesAreValid(t *testing.T) {
	raw, err := os.ReadFile("deploy/grafana/fleet-alert-rules.json")
	if err != nil {
		t.Fatal(err)
	}
	var group grafanaRuleGroup
	if err := json.Unmarshal(raw, &group); err != nil {
		t.Fatal(err)
	}
	if group.Interval <= 0 || group.FolderUID == "" || group.Title == "" {
		t.Fatalf("group: %+v", group)
	}
	titles := map[string]bool{}
	for _, rule := range group.Rules {
		titles[rule.Title] = true
		// Only fleet-review-missing routes to the "empty" receiver (dashboard
		// only); every other rule must keep its routing, with no override.
		if rule.Title == "Review missing" {
			if rule.NotificationSettings == nil || rule.NotificationSettings.Receiver != "empty" {
				t.Fatalf("rule %q must notify the empty receiver", rule.Title)
			}
		} else if rule.NotificationSettings != nil {
			t.Fatalf("rule %q must keep its routing; it has notification_settings %+v", rule.Title, *rule.NotificationSettings)
		}
		if rule.UID == "" || rule.Condition != "C" || rule.FolderUID != group.FolderUID || rule.RuleGroup != group.Title || len(rule.Data) != 2 {
			t.Fatalf("rule %q is incomplete", rule.Title)
		}
		query, threshold := rule.Data[0], rule.Data[1]
		if query.RefID != "A" || query.DatasourceUID != "${LOKI_DATASOURCE_UID}" || threshold.RefID != "C" || threshold.DatasourceUID != "__expr__" || threshold.Model["expression"] != "A" {
			t.Fatalf("rule %q data wiring", rule.Title)
		}
		expr, _ := query.Model["expr"].(string)
		checkFleetEventQuery(t, rule.Title, expr)
		// Count rules see "no data" when healthy; only the heartbeat may
		// stand in for a dead pipeline, through absent_over_time.
		if rule.Title == "Fleet events pipeline silent" && !strings.HasPrefix(expr, "absent_over_time(") {
			t.Fatalf("heartbeat must use absent_over_time: %s", expr)
		}
		if strings.Contains(expr, "by (host, reason)") && !strings.Contains(expr, "unspecified") {
			t.Fatalf("%s: a missing reason must group as unspecified", rule.Title)
		}
		if rule.Title == "Repeated spawn refusals" && (strings.Contains(expr, `host="ncp"`) || !strings.Contains(expr, `kind="spawn"`) || strings.Contains(expr, "node_spawn") || !strings.Contains(expr, `tool=~"runtug|panewire"`) || !strings.Contains(expr, `request_id != ""`)) {
			t.Errorf("refusal alert must count only coordinator spawn results and retain legacy tool events: %s", expr)
		}
	}
	for _, want := range []string{"Repeated spawn refusals", "Review missing", "Reviewer failing repeatedly", "Quota observation stale", "Fleet events pipeline silent"} {
		if !titles[want] {
			t.Fatalf("alert rules lack %q", want)
		}
	}
}

// grafanaApplyRequests splits apply.sh --dry-run output into requests.
func grafanaApplyRequests(t *testing.T, output string) map[string]string {
	t.Helper()
	requests := map[string]string{}
	for _, part := range strings.Split(output, "### ")[1:] {
		head, body, _ := strings.Cut(part, "\n")
		if strings.HasPrefix(head, "GET ") {
			requests[head] = ""
			continue
		}
		var value any
		if err := json.Unmarshal([]byte(body), &value); err != nil {
			t.Fatalf("dry-run body for %s is not JSON: %v", head, err)
		}
		requests[head] = body
	}
	return requests
}

func TestGrafanaApplyDryRunNeedsNoCredentials(t *testing.T) {
	command := exec.Command("sh", "deploy/grafana/apply.sh", "--dry-run")
	command.Env = []string{"PATH=" + os.Getenv("PATH")}
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("dry run: %v\n%s", err, output)
	}
	requests := grafanaApplyRequests(t, string(output))
	for _, want := range []string{
		"GET https://grafana.invalid/api/datasources",
		"POST https://grafana.invalid/api/folders",
		"POST https://grafana.invalid/api/dashboards/db",
		"PUT https://grafana.invalid/api/v1/provisioning/folder/fleet-observability/rule-groups/fleet-observability",
	} {
		if _, ok := requests[want]; !ok {
			t.Fatalf("dry run lacks %s:\n%s", want, output)
		}
	}
	if strings.Contains(string(output), "Authorization") || strings.Contains(string(output), "${LOKI_DATASOURCE_UID}") {
		t.Fatalf("dry run leaks a header or an unsubstituted uid:\n%s", output)
	}
	missing := exec.Command("sh", "deploy/grafana/apply.sh")
	missing.Env = []string{"PATH=" + os.Getenv("PATH")}
	if output, err := missing.CombinedOutput(); err == nil || !strings.Contains(string(output), "GRAFANA_CLOUD_URL is required") {
		t.Fatalf("a real run without credentials must refuse: %v %s", err, output)
	}
}

func TestGrafanaApplySendsIdempotentRequests(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("curl is not installed")
	}
	var mu sync.Mutex
	seen := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen[r.Method+" "+r.URL.Path] = r.Header.Get("Authorization") + "\n" + string(body)
		mu.Unlock()
		if r.URL.Path == "/api/datasources" {
			_, _ = w.Write([]byte(`[{"uid":"prom-uid","type":"prometheus","name":"grafanacloud-x-prom"},{"uid":"loki-uid-1","type":"loki","name":"grafanacloud-x-logs"},{"uid":"loki-other","type":"loki","name":"scratch-loki"}]`))
			return
		}
		if r.URL.Path == "/api/folders" {
			w.WriteHeader(http.StatusConflict) // the folder already exists
			return
		}
		if r.URL.Path == "/api/v1/provisioning/policies" {
			_, _ = w.Write([]byte(`{"receiver":"grafana-default-email","routes":[{"receiver":"empty"}]}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	command := exec.Command("sh", "deploy/grafana/apply.sh")
	command.Env = []string{"PATH=" + os.Getenv("PATH"), "GRAFANA_CLOUD_URL=" + server.URL + "/", "GRAFANA_CLOUD_SA_TOKEN=fake-token-0123"}
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("apply: %v\n%s", err, output)
	}
	mu.Lock()
	defer mu.Unlock()
	rules := seen["PUT /api/v1/provisioning/folder/fleet-observability/rule-groups/fleet-observability"]
	if strings.Contains(string(output), "no receiver") {
		t.Fatalf("apply warned about a policy that has the empty receiver:\n%s", output)
	}
	if len(seen) != 5 || !strings.HasPrefix(seen["GET /api/datasources"], "Bearer fake-token-0123\n") || !strings.HasPrefix(rules, "Bearer fake-token-0123\n") || !strings.Contains(rules, `"datasourceUid": "loki-uid-1"`) {
		t.Fatalf("requests: %v", seen)
	}
	if strings.Contains(string(output), "fake-token-0123") {
		t.Fatal("apply printed the token")
	}
}

func TestGrafanaApplyReportsAMissingEditorRole(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("curl is not installed")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/datasources" {
			_, _ = w.Write([]byte(`[{"uid":"loki-uid-1","type":"loki","name":"grafanacloud-x-logs"}]`))
			return
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	command := exec.Command("sh", "deploy/grafana/apply.sh")
	command.Env = []string{"PATH=" + os.Getenv("PATH"), "GRAFANA_CLOUD_URL=" + server.URL, "GRAFANA_CLOUD_SA_TOKEN=fake-token-0123"}
	output, err := command.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "needs Editor") {
		t.Fatalf("a viewer token must fail with the role named: %v %s", err, output)
	}
}

func TestGrafanaApplyRefusesAMalformedDatasourceUID(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("curl is not installed")
	}
	var writes int
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/datasources" {
			_, _ = w.Write([]byte(`[{"uid":"../x y","type":"loki","name":"grafanacloud-x-logs"}]`))
			return
		}
		mu.Lock()
		writes++
		mu.Unlock()
	}))
	defer server.Close()
	command := exec.Command("sh", "deploy/grafana/apply.sh")
	command.Env = []string{"PATH=" + os.Getenv("PATH"), "GRAFANA_CLOUD_URL=" + server.URL, "GRAFANA_CLOUD_SA_TOKEN=fake-token-0123"}
	output, err := command.CombinedOutput()
	mu.Lock()
	defer mu.Unlock()
	if err == nil || !strings.Contains(string(output), "unexpected Loki data source uid") || writes != 0 {
		t.Fatalf("a malformed uid must stop before any write: %v writes=%d %s", err, writes, output)
	}
}
