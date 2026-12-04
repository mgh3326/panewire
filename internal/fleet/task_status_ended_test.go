package fleet

import "testing"

func TestTaskStatusEndedKeepsLegacyCategorylessStates(t *testing.T) {
	for _, state := range []string{"completed", "duplicate"} {
		t.Run(state, func(t *testing.T) {
			if !(TaskStatus{State: state}).Ended() {
				t.Fatalf("category-less state %q was not classified as ended", state)
			}
		})
	}
}
