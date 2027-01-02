package fleet

import (
	"context"
	"testing"
)

// A takeover spawn a node executes registers its lane after job.spawned. When
// both the takeover write and the own-label fallback fail, the spawn sends no
// notice at the spawn; the job's ledger records the failure for the node's pass.
func TestNodeTakeoverLaneFailureLeavesNoticeToPass(t *testing.T) {
	fx := newRebindFixture(t, "spawned", rebindParent)
	t.Setenv("PANEWIRE_LANE_STRICT", "")
	recordLaneAdds(fx, func([]string) Result { return Result{Code: 6, Err: "lanes rejected"} })
	emits := 0
	original := fx.f.Do
	fx.f.Do = func(c Command) Result {
		if c.Name == "panewire" && len(c.Args) > 0 && c.Args[0] == "emit" {
			emits++
		}
		return original(c)
	}
	ctx := WithSpawnNodeRequestID(context.Background(), "node-request-3")
	if err := fx.a.Spawn(ctx, fx.s); err != nil {
		t.Fatal(err)
	}
	if emits != 0 {
		t.Fatalf("node takeover announced at the spawn: %d emits", emits)
	}
	if jobEvent(t, fx, "job.lane_registration_failed") == nil {
		t.Fatal("the takeover's own-lane failure is not in the ledger for the node's pass")
	}
}
