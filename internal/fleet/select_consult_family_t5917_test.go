package fleet

import (
	"context"
	"strings"
	"testing"
)

// Consult seats exclude a known asker's family independently of the routing
// table's family_rule. The reviewer role (decision 462) keeps its own rule.

// consultBlock is routingBlockV1 with the consult role's family_rule set to
// rule ("" leaves it unset).
func consultBlock(rule string) string {
	old := `"consult":     {"allowed": ["opus", "fable", "codex-sol", "codex-astra"], "effort": "high", "on_exhaustion": "wait", "family_rule": "not_author"}`
	repl := strings.Replace(old, `, "family_rule": "not_author"`, "", 1)
	if rule != "" {
		repl = strings.Replace(old, "not_author", rule, 1)
	}
	if !strings.Contains(routingBlockV1, old) {
		panic("routingBlockV1 consult rule moved; update consultBlock")
	}
	return strings.Replace(routingBlockV1, old, repl, 1)
}

func consultFamilyRows() []CatalogRow {
	return []CatalogRow{consultFloorRung("opus", "high", "S+", "claude"), consultFloorRung("codex-sol", "high", "S+", "codex")}
}

func consultFamilySelect(t *testing.T, rule, family string, claude, codex PoolView, exclude ...string) (*selPlan, error) {
	t.Helper()
	o := consultFloorOpts{block: consultBlock(rule), pools: map[string]PoolView{"claude": claude, "codex": codex}, excludeFamilies: exclude}
	return consultFloorSelectWith(t, o, consultFamilyRows(), consultFloorBothPools, "S", family)
}

// A known author family is excluded under every consult family_rule.
func TestConsultExcludesKnownFamilyT5917(t *testing.T) {
	for _, rule := range []string{"prefer_other", ""} {
		t.Run("rule="+rule, func(t *testing.T) {
			sel, e := consultFamilySelect(t, rule, "anthropic", spendPool(5), spendPool(90))
			if e != nil || sel.chosen.seat.Canon != "codex-sol" {
				t.Fatalf("chosen=%v err=%v, want codex-sol outside the author's family", sel.chosen, e)
			}
			if got := candOutcome(sel.record(), "opus", "high")["reason"]; got != "family_excluded" {
				t.Fatalf("same-family consult seat reason = %v under %q, want family_excluded", got, rule)
			}
		})
	}
}

func TestConsultExcludesOpenAIAndAnthropicAuthorsT7758(t *testing.T) {
	for _, tc := range []struct {
		family, want  string
		claude, codex PoolView
	}{
		{"openai", "opus", spendPool(90), spendPool(5)},
		{"anthropic", "codex-sol", spendPool(5), spendPool(90)},
	} {
		t.Run(tc.family, func(t *testing.T) {
			sel, err := consultFamilySelect(t, "prefer_other", tc.family, tc.claude, tc.codex)
			if err != nil {
				t.Fatalf("select: %v", err)
			}
			if sel.chosen.seat.Family == tc.family || sel.chosen.seat.Canon != tc.want {
				t.Fatalf("seat=%s family=%s, want %s outside %s", sel.chosen.seat.Canon, sel.chosen.seat.Family, tc.want, tc.family)
			}
		})
	}
}

func TestConsultUnknownFamilyKeepsChoiceAndStampT7758(t *testing.T) {
	sel, err := consultFamilySelect(t, "prefer_other", "", spendPool(5), spendPool(90))
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	if sel.chosen.seat.Canon != "opus" {
		t.Fatalf("unknown family choice = %s, want today's opus choice", sel.chosen.seat.Canon)
	}
	if got := consultFloorStamp(t, sel)["asker_family"]; got != "unknown" {
		t.Fatalf("asker_family = %v, want unknown", got)
	}
}

func TestConsultFallsBackWhenOtherFamilyGateRefusesT7758(t *testing.T) {
	a, s, q := selFixture(t, "S", consultFamilyRows(), map[string]PoolView{"claude": spendPool(40), "codex": spendPool(40)}, consultFloorBothPools)
	serveRouting(t, routingDoc(consultBlock("prefer_other")))
	codexCalls := 0
	q.GateDo = func(r QuotaRequest) (string, error) {
		if r.Profile == "codex-sol" {
			codexCalls++
			if codexCalls == 1 {
				return "", fail(3, "quota exhausted")
			}
		}
		return gatePools(map[string]string{"opus": "claude", "codex-sol": "codex"})(r)
	}
	route, err := a.routeFor(context.Background(), "implementer", "consult")
	if err != nil {
		t.Fatalf("route: %v", err)
	}
	s.Role, s.RoutingRole = "implementer", "consult"
	req := selReq{grade: "S", t: "T1", role: "implementer", authorFamily: "anthropic", route: route, urgency: urgencyNormal, urgencySource: "default"}
	sel, err := a.selectFor(context.Background(), s, req)
	if err != nil {
		t.Fatalf("select with same-family fallback: %v", err)
	}
	if sel.chosen.seat.Canon != "opus" || sel.chosen.seat.Family != "anthropic" {
		t.Fatalf("fallback seat = %s/%s, want same-family opus", sel.chosen.seat.Canon, sel.chosen.seat.Family)
	}
	if got := consultFloorStamp(t, sel)["fallback"]; got != "same_family_no_other_admitted" {
		t.Fatalf("fallback stamp = %v", got)
	}
	if codexCalls != 1 {
		t.Fatalf("other-family quota gate called %d times during fallback, want only the initial pass", codexCalls)
	}
}

func TestConsultFallsBackWhenOtherFamilyRoleGateDeniesT7758(t *testing.T) {
	a, s, q := selFixture(t, "S", consultFamilyRows(), map[string]PoolView{"claude": spendPool(40), "codex": spendPool(40)}, consultFloorBothPools)
	serveRouting(t, routingDoc(consultBlock("prefer_other")))
	q.GateDo = func(r QuotaRequest) (string, error) {
		if r.Profile == "codex-sol" {
			return "", &gateRefusal{cause: fail(exitSeatRefused, "role_restricted: consult denied"), outcome: outcomeNoRoleCandidate}
		}
		return gatePools(map[string]string{"opus": "claude"})(r)
	}
	route, err := a.routeFor(context.Background(), "implementer", "consult")
	if err != nil {
		t.Fatalf("route: %v", err)
	}
	s.Role, s.RoutingRole = "implementer", "consult"
	req := selReq{grade: "S", t: "T1", role: "implementer", authorFamily: "anthropic", route: route, urgency: urgencyNormal, urgencySource: "default"}
	sel, err := a.selectFor(context.Background(), s, req)
	if err != nil || sel.chosen.seat.Canon != "opus" {
		t.Fatalf("typed role-gate fallback = %v err=%v, want opus", sel, err)
	}
	if got := consultFloorStamp(t, sel)["fallback"]; got != "same_family_no_other_admitted" {
		t.Fatalf("fallback stamp = %v", got)
	}
}

// Equal band and room: the other family is selected, and the author's family
// is excluded from the candidate record.
func TestConsultOtherFamilyWinsTieT5917(t *testing.T) {
	sel, e := consultFamilySelect(t, "prefer_other", "anthropic", spendPool(40), spendPool(40))
	if e != nil || sel.chosen.seat.Canon != "codex-sol" {
		t.Fatalf("chosen=%v err=%v, want codex-sol on the tie", sel.chosen, e)
	}
	if got := candOutcome(sel.record(), "opus", "high")["reason"]; got != "family_excluded" {
		t.Fatalf("same-family seat reason = %v, want family_excluded", got)
	}
}

// The hard drop stays for rollback: even with the most room.
func TestConsultNotAuthorStillDropsT5917(t *testing.T) {
	sel, e := consultFamilySelect(t, "not_author", "anthropic", spendPool(5), spendPool(90))
	if e != nil || sel.chosen.seat.Canon != "codex-sol" {
		t.Fatalf("chosen=%v err=%v, want codex-sol", sel.chosen, e)
	}
	if got := candOutcome(sel.record(), "opus", "high")["reason"]; got != "family_excluded" {
		t.Fatalf("not_author must drop the asker's family: %v", got)
	}
}

// An explicit --exclude-family is the caller's choice and stays a hard drop
// under prefer_other.
func TestConsultExcludeFamilyStillDropsT5917(t *testing.T) {
	sel, e := consultFamilySelect(t, "prefer_other", "anthropic", spendPool(5), spendPool(90), "anthropic")
	if e != nil || sel.chosen.seat.Canon != "codex-sol" {
		t.Fatalf("chosen=%v err=%v, want codex-sol", sel.chosen, e)
	}
	if got := candOutcome(sel.record(), "opus", "high")["reason"]; got != "family_excluded" {
		t.Fatalf("--exclude-family must drop: %v", got)
	}
}

// Judge keeps its hard drop of the parent's family when the consult and the
// reviewer rules are both prefer_other.
func TestJudgeKeepsFamilyDropUnderConsultPreferOtherT5917(t *testing.T) {
	block := strings.Replace(consultBlock("prefer_other"), `"family_rule": "not_author"`, `"family_rule": "prefer_other"`, 1)
	a, s, q := selFixture(t, "S", reviewerRows(), map[string]PoolView{"claude": spendPool(5), "codex": spendPool(90)}, []string{"claude", "codex"})
	serveRouting(t, routingDoc(block))
	q.GateDo = gatePools(map[string]string{"opus": "claude", "codex-terra61": "codex"})
	route, e := a.routeFor(context.Background(), "reviewer", "judge")
	if e != nil {
		t.Fatal(e)
	}
	s.Role, s.RoutingRole = "reviewer", "judge"
	req := selReq{grade: "S", t: "T1", role: "reviewer", authorFamily: "anthropic", urgency: urgencyNormal, urgencySource: "default", route: route}
	sel, e := a.selectFor(context.Background(), s, req)
	if e != nil || sel.chosen.seatName != "codex-terra61" {
		t.Fatalf("chosen=%v err=%v, want codex-terra61", sel.chosen, e)
	}
	if got := candOutcome(sel.record(), "opus", "high")["outcome"]; got != "dropped:family_excluded" {
		t.Fatalf("judge must drop the parent's family: %v", got)
	}
}

// An unknown consult family_rule is a config error naming the key.
func TestConsultFamilyRuleValidationT5917(t *testing.T) {
	if _, e := parseRoutingJSON([]byte(consultBlock("anyone"))); e == nil || !strings.Contains(e.Error(), "family_rule") {
		t.Fatalf("err=%v, want a family_rule config error", e)
	}
	for _, rule := range []string{"", "prefer_other", "not_author"} {
		if _, e := parseRoutingJSON([]byte(consultBlock(rule))); e != nil {
			t.Fatalf("rule %q refused: %v", rule, e)
		}
	}
}

func TestSameFamilyOKConsultT5917(t *testing.T) {
	for _, tc := range []struct {
		r    *routing
		want bool
	}{
		{&routing{role: "consult"}, true},
		{&routing{role: "consult", rule: &RoutingRule{}}, true},
		{&routing{role: "consult", rule: &RoutingRule{FamilyRule: "prefer_other"}}, true},
		{&routing{role: "consult", rule: &RoutingRule{FamilyRule: "not_author"}}, false},
		{&routing{role: "judge", rule: &RoutingRule{FamilyRule: "prefer_other"}}, false},
	} {
		if got := tc.r.sameFamilyOK(); got != tc.want {
			t.Errorf("%+v: %v, want %v", tc.r, got, tc.want)
		}
	}
}
