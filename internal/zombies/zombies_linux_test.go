package zombies

import "testing"

func TestParseProcStatSurvivesOddCommNames(t *testing.T) {
	state, ppid, ok := parseProcStat([]byte("123 (a) Z (b) c) Z 456 1 1 0"))
	if !ok || state != 'Z' || ppid != 456 {
		t.Fatalf("parseProcStat = %c, %d, %v; want Z, 456, true", state, ppid, ok)
	}
}
