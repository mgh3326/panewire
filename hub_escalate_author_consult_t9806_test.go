package panewire

import (
	"strings"
	"testing"
)

// The spawn preamble forbids a worker to open a consult itself, so the ladder
// brief may only name the seat and point at the same ESC route.
func TestEscalateAuthorBriefRoutesTheConsultThroughAnESC(t *testing.T) {
	request := hubEscalateAuthorRequest{Task: "1", Job: "job", PR: "https://example.test/pr/1", Round: 5, Findings: "[]", Profile: "next", ConsultSeat: "seat@high"}
	brief := escalateAuthorBrief("old brief", request, nil)
	for _, want := range []string{"Consult seat: seat@high.", "Never call it", "ESC --type decision to your owner lane", "ONE hk doc"} {
		if !strings.Contains(brief, want) {
			t.Errorf("ladder brief lacks %q:\n%s", want, brief)
		}
	}
	request.ConsultSeat = ""
	if brief := escalateAuthorBrief("old brief", request, nil); strings.Contains(brief, "Consult seat") {
		t.Errorf("ladder brief names a consult seat that was not resolved:\n%s", brief)
	}
}

// The consult line takes its bytes from the author's brief once the whole
// reaches the hub's bound, so it may not grow past the first released wording.
func TestEscalateAuthorBriefConsultLineKeepsTheOriginalBrief(t *testing.T) {
	const released = "\nConsult seat: seat@high (one grade above your seat, another family). Ask it for the root cause and give it every finding above.\n"
	request := hubEscalateAuthorRequest{Task: "1", Job: "job", PR: "https://example.test/pr/1", Round: 5, Findings: "[]", Profile: "next"}
	suffix := len(escalateAuthorBrief("", request, nil)) + len(released)
	const sentinel = "LAST INSTRUCTION"
	old := strings.Repeat("x", hubSpawnMaxBriefBytes-suffix-len(sentinel)) + sentinel
	request.ConsultSeat = "seat@high"
	brief := escalateAuthorBrief(old, request, nil)
	if !strings.HasPrefix(brief, old) {
		t.Error("a brief that fitted with the released consult line lost its end")
	}
	if len(brief) > hubSpawnMaxBriefBytes {
		t.Errorf("ladder brief is %d bytes, above the bound %d", len(brief), hubSpawnMaxBriefBytes)
	}
}
