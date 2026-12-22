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
	for _, want := range []string{"Suggested consult seat: seat@high.", "ESC --type decision to your owner lane", "Do not call the seat yourself."} {
		if !strings.Contains(brief, want) {
			t.Errorf("ladder brief lacks %q:\n%s", want, brief)
		}
	}
	request.ConsultSeat = ""
	if brief := escalateAuthorBrief("old brief", request, nil); strings.Contains(brief, "consult seat") {
		t.Errorf("ladder brief names a consult seat that was not resolved:\n%s", brief)
	}
}
