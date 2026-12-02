package panewire

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// The 19 rows of the original decision table (consult-7762-split, PR 3; the
// table is linked from docs/escalate-author.md) and the tests that exercise
// each row's close decision AND its event or silence. A row owned by PR A
// (#1016) names the PR A test that still pins it; a row PR B settles names the
// bound-settlement tests. TestLadderDecisionTableRowsNameRealTests fails when a
// named test is renamed or removed, so the map cannot drift from the suite.
var ladderDecisionTableRows = []struct {
	row   int
	about string
	tests []string
}{
	{1, "at or past the owed cutoff, unbound or no stage: zero close, one deferred_expired info",
		[]string{"TestLadderDecisionAtCutoffNoStage", "TestLadderOwedCloseIsRefusedAtTheCutoff", "TestLadderOwedCommitCrossingTheCutoffBindsNothing"}},
	{2, "stage expired, owed open, unbound: withdrawal returns owed with the same cutoff, silent",
		[]string{"TestLadderDecisionStageExpiredUnboundReturnsOwed"}},
	{3, "owner proof unavailable: no binding or acting command, pending",
		[]string{"TestLadderCloseAuthorityUsesOnlyDurableOwnerEvidence", "TestEscalateAuthorLadderCloseRequiresAvailableOwnership"}},
	{4, "missing attempt or unreadable status: no usable K, pending",
		[]string{"TestLadderDecisionUnreadableStatusStaysPending"}},
	{5, "disconnected, no base capability, or an owed step missing either extension: no bind, no fallback",
		[]string{"TestLadderOwedCloseNeedsBothExtensionsOnTheExactConnection", "TestEscalateAuthorNodeWithoutCapabilityGetsNoCloseAndRetries", "TestLadderAdmissionRechecksBaseCapability", "TestLadderOwedPaneCloseStaysUnbound"}},
	{6, "capture and checks, locked validation, bind: silent unless a pre-bind guard refuses",
		[]string{"TestLadderOwedCloseRunsOnACapableNode", "TestEscalateAuthorLadderCloseOnACapableNode", "TestLadderDecisionCaptureFailureBindsNothing"}},
	{7, "owed extension lost, no live agent or writer cutoff reached after the bind: withhold the first dispatch, recover through the fence",
		[]string{"TestLadderOwedExtensionLostAfterBindWithholdsTheFirstDispatch", "TestLadderOwedHeldWriterPastTheCutoffSendsNoFrame"}},
	{8, "the K has a verdict or an interrupted intent: the verdict wins, zero new close",
		[]string{"TestLadderOwedClosedBeforeTheCutoffIsRecoveredAfterIt", "TestEscalateAuthorLadderCloseCompletedAfterHubRestart"}},
	{9, "a request tombstone or a K-wide tombstone: zero close, the recorded scope is honored",
		[]string{"TestLadderOwedRequestTombstoneReplayAfterNodeRestartIsClassifiedByAFreshProbe", "TestLadderOwedLegacyKTombstoneWithoutScopeIsFinal", "TestLadderOwedDelayedOldCloseFindsTheFence"}},
	{10, "receipt mismatch or revoked grant: zero close, a known refusal settled once",
		[]string{"TestLadderOwedRevokedGrantIsAKnownRefusal"}},
	{11, "unreadable proof or a busy lock: zero first close, the verdict stays unresolved with one decision",
		[]string{"TestLadderOwedBusyOwnerLockIsUnresolved", "TestLadderCompetingBindingCannotSend"}},
	{12, "at or past the cutoff at the node: zero runner calls, a known refusal, bound settlement once",
		[]string{"TestLadderOwedLateDeliveryIsRefusedAtTheNodeGate"}},
	{13, "open at admission and at the final guard: one guarded close, verdict persisted and reconciled",
		[]string{"TestLadderOwedCloseRunsThroughTheRealNodeJournal", "TestEscalateAuthorLadderCloseOnACapableNode"}},
	{14, "no readable answer, unknown or closing: only the nonacting fence, unresolved, one decision",
		[]string{"TestEscalateAuthorLadderCloseUnknownKeepsTheStage", "TestLadderReplayFencesBeforeLookingAtInventory", "TestBoundSettlementIsOneDecisionForEveryCaller"}},
	{15, "closed: zero additional close, retain for the predecessor-end and task checks, activate once, or settle a moved task without placing",
		[]string{"TestBoundSettlementIsOneDecisionForEveryCaller", "TestBoundSettlementSurvivesChangesAtEachBarrier", "TestLadderReconcilerEveryVerdictEveryCaller"}},
	{16, "gone: a live predecessor proceeds, a completed one yields parent_ended",
		[]string{"TestBoundSettlementIsOneDecisionForEveryCaller", "TestLadderReconcilerEveryVerdictEveryCaller"}},
	{17, "request-only fence, owed open, stage expired: release and restore atomically, restage under a fresh id, silent",
		[]string{"TestLadderOwedRequestFenceRestagesUnderAFreshRequestWithTheSameCutoff", "TestBoundSettlementCrashDuringARecoverableDeferralKeepsTheWindow"}},
	{18, "request-only fence, owed open, stage current: withdraw to the existing owed reason and cutoff",
		[]string{"TestLadderOwedRequestFenceOfACurrentStageKeepsTheOwedReason"}},
	{19, "a known refusal or a conclusive fence, cutoff reached while bound: settled release, no fresh request, one final notice or silence",
		[]string{"TestLadderOwedConclusiveFenceAfterTheCutoffEndsTheStepWithoutAFreshRequest", "TestBoundSettlementCrashBeforeNoticeDeliveryIsRetriedOnce", "TestLadderOwedLegacyKTombstoneWithoutScopeIsFinal"}},
}

func TestLadderDecisionTableRowsNameRealTests(t *testing.T) {
	declared := map[string]bool{}
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, pkg := range pkgs {
		for name, file := range pkg.Files {
			if !strings.HasSuffix(name, "_test.go") {
				continue
			}
			for _, decl := range file.Decls {
				if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") {
					declared[fn.Name.Name] = true
				}
			}
		}
	}
	if len(ladderDecisionTableRows) != 19 {
		t.Fatalf("the original decision table has 19 rows, mapped %d", len(ladderDecisionTableRows))
	}
	for i, row := range ladderDecisionTableRows {
		if row.row != i+1 || len(row.tests) == 0 {
			t.Fatalf("row %d is not mapped in order to at least one test: %+v", i+1, row)
		}
		for _, name := range row.tests {
			if !declared[name] {
				t.Errorf("row %d (%s) names %s, which is not a test in this package", row.row, row.about, name)
			}
		}
	}
}
