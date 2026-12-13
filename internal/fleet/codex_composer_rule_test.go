package fleet

import (
	"path/filepath"
	"strings"
	"testing"
)

const codexRuleFixtureDivider = "───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────"

const codexRuleFixtureHeader = "  >_ OpenAI Codex (v0.177.4)\n" +
	"     ~/work/factortrail.fthk8883-chart-direct\n" +
	"  permissions: YOLO mode\n"

const codexRuleFixtureFooter = "  GPT-6.2-Sol medium · ~/work/factortrail.fthk8883-chart-direct\n" +
	"  ← for agents · ? for shortcuts                                                             ⚠ 3 warnings · f2 to view"

const codexRuleFixtureComposer = "› Ask Codex to do anything"

var (
	codexRuleM1BFixture     = codexRuleFixtureHeader + codexRuleFixtureDivider + "\n" + codexRuleFixtureComposer + "\n" + codexRuleFixtureDivider + "\n" + codexRuleFixtureFooter
	codexRuleDesktopFixture = codexRuleFixtureHeader + codexRuleFixtureComposer + "\n" + codexRuleFixtureFooter
)

func TestCodexComposerRuleLayouts(t *testing.T) {
	a := testApp(t)
	cwd := filepath.Join(a.Home, "work", "factortrail.fthk8883-chart-direct")
	launch := Launch{ModelID: "gpt-6.2-sol", Effort: "medium"}
	for _, tc := range []struct {
		name, screen string
		ready        bool
	}{
		{"m1b dividers", codexRuleM1BFixture, true},
		{"desktop no dividers", codexRuleDesktopFixture, true},
		{"queued above divider", strings.Replace(codexRuleM1BFixture, codexRuleFixtureDivider, "• Queued follow-up inputs\n  ↳ queued message\n"+codexRuleFixtureDivider, 1), false},
		{"typed composer", strings.Replace(codexRuleM1BFixture, codexRuleFixtureComposer, "› hello", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := a.codexComposerReady(tc.screen, cwd, launch); got != tc.ready {
				t.Fatalf("codexComposerReady = %v, want %v", got, tc.ready)
			}
		})
	}
}

// codexIndentedRuleBrief is a brief whose own rule row is drawn as an indented
// continuation row inside the composer. Only a column-0 rule ends the composer.
const codexIndentedRuleBrief = "first line\n────────────────\nremaining instructions"

const codexIndentedRuleComposer = "› first line\n  ────────────────\n  remaining instructions\n"

func codexBriefComposerScreen(divider bool) string {
	if divider {
		return codexRuleFixtureHeader + codexRuleFixtureDivider + "\n" + codexIndentedRuleComposer + codexRuleFixtureDivider + "\n" + codexRuleFixtureFooter
	}
	return codexRuleFixtureHeader + codexIndentedRuleComposer + codexRuleFixtureFooter
}

func codexSubmittedBriefScreen(divider bool) string {
	composer := "› Ask Codex to do anything\n"
	if divider {
		return codexIndentedRuleComposer + "• Done\n\n" + codexRuleFixtureDivider + "\n" + composer + codexRuleFixtureDivider + "\n" + codexRuleFixtureFooter
	}
	return codexIndentedRuleComposer + "• Done\n\n" + composer + codexRuleFixtureFooter
}

func TestCodexBriefIndentedRuleIsPayload(t *testing.T) {
	for _, tc := range []struct {
		name, screen string
	}{
		{"dividers", codexBriefComposerScreen(true)},
		{"no dividers", codexBriefComposerScreen(false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !briefInComposer("codex", tc.screen, codexIndentedRuleBrief) {
				t.Fatal("briefInComposer cut the composer at the brief's indented rule row")
			}
			if !briefReadyToReturn("codex", tc.screen, codexIndentedRuleBrief) {
				t.Fatal("briefReadyToReturn rejected a complete brief with an indented rule row")
			}
		})
	}
}

func TestCodexSubmittedBriefIndentedRule(t *testing.T) {
	for _, tc := range []struct {
		name, screen string
	}{
		{"dividers", codexSubmittedBriefScreen(true)},
		{"no dividers", codexSubmittedBriefScreen(false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !submittedBrief("codex", tc.screen, codexIndentedRuleBrief) {
				t.Fatal("submittedBrief dropped the payload after the brief's indented rule row")
			}
		})
	}
}

func TestCodexBriefParsersStopAtDivider(t *testing.T) {
	brief := "Please inspect the parser"
	composerScreen := "› " + brief + "\n" + codexRuleFixtureDivider + "\n" + codexRuleFixtureFooter
	if !briefInComposer("codex", composerScreen, brief) {
		t.Fatal("briefInComposer did not find the brief before the divider")
	}
	if !briefReadyToReturn("codex", composerScreen, brief) {
		t.Fatal("briefReadyToReturn did not accept the complete brief before the divider")
	}

	submittedScreen := "› " + brief + "\n" + codexRuleFixtureDivider + "\n" + codexRuleFixtureFooter + "\n• Done"
	if !submittedBrief("codex", submittedScreen, brief) {
		t.Fatal("submittedBrief did not find the submitted brief before the divider")
	}
	if submittedBrief("codex", strings.Replace(submittedScreen, brief, brief+" extra", 1), brief) {
		t.Fatal("submittedBrief included text outside the submitted payload")
	}
}
