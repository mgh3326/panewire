package quotastop

import (
	"testing"
	"time"
)

func TestDevinSessionLogFreeLimit300015T7448(t *testing.T) {
	got := parseDevinSessionLog(readFixture(t, "devin_session_free_limit_3000_15.log"), "rich-noodle", false, time.UTC)
	if got.State != DevinSessionFreeLimit {
		t.Fatalf("evidence = %+v, want a 3000.15 free-limit stop", got)
	}
	wantAt := time.Date(2026, 11, 30, 0, 37, 53, 425539000, time.UTC)
	if !got.At.Equal(wantAt) {
		t.Fatalf("At = %v, want %v", got.At, wantAt)
	}
	wantReset := wantAt.Add(6 * time.Second)
	if !got.Reset.Equal(wantReset) {
		t.Fatalf("Reset = %v, want %v", got.Reset, wantReset)
	}
}

func TestDevinSessionMessageLessErrorWithoutOutcomeIsUnknownT7448(t *testing.T) {
	got := parseDevinSessionLog(readFixture(t, "devin_session_message_less_error_3000_15.log"), "rich-noodle", false, time.UTC)
	if got.State != DevinSessionUnknown {
		t.Fatalf("evidence = %+v, want unknown for an unreadable outcome", got)
	}
}

func TestDevinSessionLogWithoutPromptOrOutcomeIsUnknownT7448(t *testing.T) {
	body := []byte("2026-11-30T00:37:45.000000Z  INFO session_db_call:session_db_job: chisel_agent::session_db: Saved 3 message nodes for session rich-noodle\n")
	got := parseDevinSessionLog(body, "rich-noodle", false, time.UTC)
	if got.State != DevinSessionUnknown {
		t.Fatalf("evidence = %+v, want unknown without a recognized prompt or outcome", got)
	}
}

func TestDetectDevin300015ScreenWithStructuredRecordT7448(t *testing.T) {
	cli := t.TempDir()
	start := time.Date(2026, 11, 30, 0, 37, 0, 0, time.UTC)
	writeDevinSessionLog(t, cli, "rich-noodle", 7448, start, readFixture(t, "devin_session_free_limit_3000_15.log"), start.Add(time.Second))
	evidence := ReadDevinSessionEvidence(cli, "rich-noodle", time.UTC)
	screen := " ▲ Something went wrong\n   Reached free model rate limit. Upgrade to Max for higher limits, or switch to a different model. Your limit will\n   reset in 6 seconds (at 00:39 UTC). Send a message to retry\n"
	now := time.Date(2026, 11, 30, 0, 38, 0, 0, time.UTC)
	stop, basis, ok := Detect(screen, "devin", "", evidence, now, time.UTC)
	if !ok || basis != BasisStructured || stop.Pool != "devin-free" || !stop.Reset.Equal(evidence.Reset) {
		t.Fatalf("Detect = (%+v, %q, %v), evidence=%+v; want structured devin-free stop", stop, basis, ok, evidence)
	}
}

func TestDetectDevin300015OldOutcomeDoesNotStopHealthyScreenT7448(t *testing.T) {
	cli := t.TempDir()
	start := time.Date(2026, 11, 30, 0, 37, 0, 0, time.UTC)
	writeDevinSessionLog(t, cli, "rich-noodle", 7449, start, readFixture(t, "devin_session_free_limit_3000_15.log"), start.Add(time.Second))
	evidence := ReadDevinSessionEvidence(cli, "rich-noodle", time.UTC)
	if evidence.State != DevinSessionFreeLimit {
		t.Fatalf("evidence = %+v, want the old 3000.15 free-limit outcome", evidence)
	}
	screen := "⏺ Retry completed successfully.\n\n❭ Ask Devin to build features, fix bugs, or work on your code\n"
	now := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	if _, basis, ok := Detect(screen, "devin", "", evidence, now, time.UTC); ok || basis != BasisClassifier {
		t.Fatalf("Detect = (%q, %v), want a healthy screen to invalidate the stale 3000.15 outcome", basis, ok)
	}
}
