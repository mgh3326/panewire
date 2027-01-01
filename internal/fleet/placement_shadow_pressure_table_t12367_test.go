package fleet

import (
	"context"
	"testing"

	"github.com/mgh3326/panewire/internal/fleetevent"
)

// pressureCellTerms are the hub terms the pressure arm scores a host with:
// 0.8 × 0.5 × power 100 = 40 at term 1, 20 at term 0.5.
func pressureCellTerms() PlacementSignals {
	return PlacementSignals{Power: ptrF(100), LiveJobs: ptrI(0), BridgedJobs: ptrI(0), MemAvailable: ptrF(0.8), Load1PerCore: ptrF(0.1),
		Terms: &PlacementTerms{CPU: 0.8, Jobs: 0.5, Mem: 0.2, IO: 0.2, Load: 0.2}}
}

// pressureCellRank runs the real selection over the host-first fixture with the
// target host reporting reason and pressure level, and returns the target's
// entry in the pressure arm. local makes the target the local host, a Mac
// carrying the macos tag; a remote target is the fixture's own host.
func pressureCellRank(t *testing.T, local bool, target, reason string, level *float64) (fleetevent.ShadowHostRank, bool) {
	t.Helper()
	a, s, src := workerFleet(t, map[string]float64{"mac-b": 100, "cloud-small": 50, "cloud-tiny": 40, "pi": 30})
	if local {
		a.Config.Local["spawn"] = true
		a.Config.Local["machine_id"] = target
		a.Config.Local["tags"] = []any{"macos"}
		src.hosts = append(src.hosts, HostView{Name: target, Connected: true, LoadRatio: ptrF(0.1), Score: ptrF(100)})
	}
	for i := range src.hosts {
		if src.hosts[i].Name == target {
			src.hosts[i].Reason = reason
			src.hosts[i].Signals = pressureCellTerms()
			src.hosts[i].Extra = HostExtra{Pressure: level}
		}
	}
	events := shadowEvents(a)
	if _, err := a.selectProfile(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	for _, r := range shadowEventOf(t, *events).Shadow.Arms[shadowArmPressure].Order {
		if r.Host == target {
			return r, true
		}
	}
	return fleetevent.ShadowHostRank{}, false
}

// pressureCell is one cell of the pressure table: the target's pressure
// reading and hub reason, and whether the pressure arm admits it (at score).
type pressureCell struct {
	name   string
	reason string
	level  *float64
	fits   bool
	score  float64
}

const pressureMemoryReason = "not_accepting(memory_pressure)"

func pressureLevel(v float64) *float64 { return &v }

// pressureTableCells: a host that fits, and a host the hub refused for memory
// only, at each reading the table names.
func pressureTableCells() []pressureCell {
	fits := []pressureCell{
		{name: "fits at level 0", level: pressureLevel(0), fits: true, score: 40},
		{name: "fits at level 1 with term one half", level: pressureLevel(1), fits: true, score: 20},
		{name: "fits refused at level 2", level: pressureLevel(2), fits: false},
		{name: "fits with no reading", fits: true, score: 40},
		{name: "fits at 0.5 as term one", level: pressureLevel(0.5), fits: true, score: 40},
		{name: "fits at 1.5 as term one", level: pressureLevel(1.5), fits: true, score: 40},
		{name: "fits at 3 as term one", level: pressureLevel(3), fits: true, score: 40},
		{name: "fits at -1 as term one", level: pressureLevel(-1), fits: true, score: 40},
	}
	memory := []pressureCell{
		{name: "memory only at level 0 fits again", reason: pressureMemoryReason, level: pressureLevel(0), fits: true, score: 40},
		{name: "memory only at level 1 fits with term one half", reason: pressureMemoryReason, level: pressureLevel(1), fits: true, score: 20},
		{name: "memory only at level 2 stays refused", reason: pressureMemoryReason, level: pressureLevel(2)},
		{name: "memory only with no reading stays refused", reason: pressureMemoryReason},
		{name: "memory only at 0.5 stays refused", reason: pressureMemoryReason, level: pressureLevel(0.5)},
		{name: "memory only at 1.5 stays refused", reason: pressureMemoryReason, level: pressureLevel(1.5)},
		{name: "memory only at 3 stays refused", reason: pressureMemoryReason, level: pressureLevel(3)},
		{name: "memory only at -1 stays refused", reason: pressureMemoryReason, level: pressureLevel(-1)},
	}
	second := []pressureCell{
		{name: "memory and another refusal stay out at level 0", reason: pressureMemoryReason + ",not_accepting", level: pressureLevel(0)},
		{name: "memory and a job cap stay out at level 0", reason: pressureMemoryReason + ",active_jobs>=max", level: pressureLevel(0)},
		{name: "another refusal and memory stay out at level 0", reason: "not_accepting,not_accepting(memory_pressure)", level: pressureLevel(0)},
	}
	return append(append(fits, memory...), second...)
}

// TestPlacementShadowPressureCells_T12367 drives every cell of the pressure
// table through the real selection, once for a remote Mac and once for the
// local Mac.
func TestPlacementShadowPressureCells_T12367(t *testing.T) {
	for _, local := range []bool{false, true} {
		target, where := "mac-b", "remote "
		if local {
			target, where = "local-box", "local "
		}
		for _, c := range pressureTableCells() {
			t.Run(where+c.name, func(t *testing.T) {
				r, ok := pressureCellRank(t, local, target, c.reason, c.level)
				if ok != c.fits {
					t.Fatalf("admitted=%v, want %v (rank %+v)", ok, c.fits, r)
				}
				if c.fits && (r.Score == nil || *r.Score != c.score) {
					t.Fatalf("score %v, want %v", r.Score, c.score)
				}
			})
		}
	}
}

// TestPlacementShadowPressureOtherHosts_T12367 covers the hosts the table does
// not: a host with no macos tag has no pressure reading, so a memory-only
// refusal stays and a fitting host is not refused at level 2.
func TestPlacementShadowPressureOtherHosts_T12367(t *testing.T) {
	cells := []pressureCell{
		{name: "linux host at level 2 fits", level: pressureLevel(2), fits: true, score: 40},
		{name: "linux host memory only at level 0 stays refused", reason: pressureMemoryReason, level: pressureLevel(0)},
		{name: "linux host memory only at level 2 stays refused", reason: pressureMemoryReason, level: pressureLevel(2)},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			r, ok := pressureCellRank(t, false, "pi", c.reason, c.level)
			if ok != c.fits {
				t.Fatalf("admitted=%v, want %v (rank %+v)", ok, c.fits, r)
			}
			if c.fits && (r.Score == nil || *r.Score != c.score) {
				t.Fatalf("score %v, want %v", r.Score, c.score)
			}
		})
	}
}
