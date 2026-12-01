package panewire

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testReleaseActivationPermit(machine, attempt string) ActivationPermit {
	return ActivationPermit{
		Order: NodeReleaseOrder{
			Machine: machine, Release: "v1.20.0", Platform: "darwin/arm64",
			Digest: strings.Repeat("a", 64), Generation: 12, Attempt: attempt,
		},
		Session: "session-current", GrantedAt: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC), Incumbent: "v1.19.0",
	}
}

func TestReleaseActivationPermitSurvivesHubRestartWithoutACK(t *testing.T) {
	path := filepath.Join(t.TempDir(), "release-activation")
	first, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	grant := testReleaseActivationPermit("first-node", "attempt-a")
	if err := first.reserve(grant); err != nil {
		t.Fatal(err)
	}

	// The grant was persisted, but there is no connection or delivery
	// receipt to reconstruct when the hub comes back.
	restarted, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	other := testReleaseActivationPermit("second-node", "attempt-b")
	other.GrantedAt = grant.GrantedAt.Add(24 * time.Hour)
	if err := restarted.reserve(other); !errors.Is(err, errReleasePermitBusy) {
		t.Fatalf("second grant after restart and lost ACK = %v, want occupied permit", err)
	}
	got, err := restarted.active()
	if err != nil || got == nil || *got != grant {
		t.Fatalf("active permit = %+v, %v, want %+v", got, err, grant)
	}
}

func TestReleaseActivationPermitConcurrentReservations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "release-activation")
	a, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	b, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	firstResult := make(chan error, 1)
	go func() {
		<-start
		firstResult <- a.reserve(testReleaseActivationPermit("first-node", "attempt-a"))
	}()
	close(start)
	secondResult := b.reserve(testReleaseActivationPermit("second-node", "attempt-b"))
	one, two := <-firstResult, secondResult
	if !(one == nil && errors.Is(two, errReleasePermitBusy) || two == nil && errors.Is(one, errReleasePermitBusy)) {
		t.Fatalf("two reservations = %v, %v, want one grant and one occupied permit", one, two)
	}
}

func TestReleaseActivationPermitRejectsSecondNodeWhileOccupied(t *testing.T) {
	store, err := openReleaseActivationStore(filepath.Join(t.TempDir(), "release-activation"))
	if err != nil {
		t.Fatal(err)
	}
	first := testReleaseActivationPermit("first-node", "attempt-a")
	if err := store.reserve(first); err != nil {
		t.Fatal(err)
	}
	second := testReleaseActivationPermit("second-node", "attempt-b")
	if err := store.reserve(second); !errors.Is(err, errReleasePermitBusy) {
		t.Fatalf("second node gained a grant while occupied: %v", err)
	}
	if active, err := store.active(); err != nil || active == nil || *active != first {
		t.Fatalf("first trial lost its grant: %+v %v", active, err)
	}
}

func TestReleaseActivationPermitCorruptionFencesFleet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "release-activation")
	store, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	permit := filepath.Join(path, releasePermitRecord)
	const corrupt = "{"
	if err := os.WriteFile(permit, []byte(corrupt), 0600); err != nil {
		t.Fatal(err)
	}
	if err := store.reserve(testReleaseActivationPermit("second-node", "attempt-b")); !errors.Is(err, errReleasePermitInvalid) {
		t.Fatalf("reservation with corrupt record = %v, want invalid permit", err)
	}
	raw, err := os.ReadFile(permit)
	if err != nil || string(raw) != corrupt {
		t.Fatalf("record after refusal = %q, %v, want corrupt evidence retained", raw, err)
	}
}

func TestReleaseOrderRequiresEveryBinding(t *testing.T) {
	order := testReleaseActivationPermit("first-node", "attempt-a").Order
	if !order.valid() {
		t.Fatal("valid order refused")
	}
	for name, clear := range map[string]func(*NodeReleaseOrder){
		"machine":    func(o *NodeReleaseOrder) { o.Machine = "" },
		"release":    func(o *NodeReleaseOrder) { o.Release = "" },
		"platform":   func(o *NodeReleaseOrder) { o.Platform = "" },
		"digest":     func(o *NodeReleaseOrder) { o.Digest = "" },
		"generation": func(o *NodeReleaseOrder) { o.Generation = 0 },
		"attempt":    func(o *NodeReleaseOrder) { o.Attempt = "" },
	} {
		t.Run(name, func(t *testing.T) {
			unset := order
			clear(&unset)
			if unset.valid() {
				t.Fatalf("order with missing %s admitted", name)
			}
		})
	}
}

func TestReleaseActivationPermitAcceptsOnlySealedPreSwitchResults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "release-activation")
	store, err := openReleaseActivationStore(path)
	if err != nil {
		t.Fatal(err)
	}
	grant := testReleaseActivationPermit("first-node", "attempt-a")
	if err := store.reserve(grant); err != nil {
		t.Fatal(err)
	}
	result := releasePermitReceipt{
		Order: grant.Order, GrantSession: grant.Session, Event: "node.release.current",
		EventID: "attempt-a.2", Sealed: true, Version: grant.Order.Release,
	}
	proof := releasePermitPeer{
		Machine: grant.Order.Machine, Session: "session-new", Current: true,
		Version: grant.Order.Release, ConnectedAt: grant.GrantedAt.Add(time.Second),
	}
	for _, tc := range []struct {
		name string
		edit func(*releasePermitReceipt, *releasePermitPeer)
	}{
		{"old version even on grant session", func(_ *releasePermitReceipt, p *releasePermitPeer) {
			p.Session, p.Version, p.ConnectedAt = grant.Session, grant.Incumbent, grant.GrantedAt
		}},
		{"lost session", func(_ *releasePermitReceipt, p *releasePermitPeer) { p.Current = false }},
		{"installed", func(r *releasePermitReceipt, _ *releasePermitPeer) { r.Event = "node.release.installed" }},
		{"rolled back", func(r *releasePermitReceipt, p *releasePermitPeer) {
			r.Event, r.Version, p.Version = "node.release.rolled_back", grant.Incumbent, grant.Incumbent
		}},
		{"unsealed defer", func(r *releasePermitReceipt, _ *releasePermitPeer) {
			r.Event, r.Sealed = "node.release.deferred", false
		}},
		{"unsealed result", func(r *releasePermitReceipt, _ *releasePermitPeer) { r.Sealed = false }},
		{"wrong attempt", func(r *releasePermitReceipt, _ *releasePermitPeer) { r.Order.Attempt = "attempt-other" }},
		{"wrong digest", func(r *releasePermitReceipt, _ *releasePermitPeer) { r.Order.Digest = strings.Repeat("b", 64) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, p := result, proof
			tc.edit(&r, &p)
			ok, err := store.settle(r, p)
			if ok || err != nil {
				t.Fatalf("unqualified settlement = %v, %v", ok, err)
			}
			if active, err := store.active(); err != nil || active == nil || *active != grant {
				t.Fatalf("active grant = %+v, %v, want original grant", active, err)
			}
		})
	}
	for range 2 {
		if ok, err := store.settle(result, proof); !ok || err != nil {
			t.Fatalf("verified settlement = %v, %v", ok, err)
		}
	}
	next := testReleaseActivationPermit("second-node", "attempt-b")
	if err := store.reserve(next); err != nil {
		t.Fatal(err)
	}
	if ok, err := store.settle(result, proof); ok || err != nil {
		t.Fatalf("old receipt settled next grant: %v, %v", ok, err)
	}
	if active, err := store.active(); err != nil || active == nil || *active != next {
		t.Fatalf("active grant = %+v, %v, want second grant", active, err)
	}
}

func TestReleaseGrantRequiresActiveCommittedBuildAndCurrentNode(t *testing.T) {
	grant := testReleaseActivationPermit("first-node", "attempt-a")
	commit := committedNodeRelease{Tag: grant.Order.Release, Generation: grant.Order.Generation, Digests: map[string]string{grant.Order.Platform: grant.Order.Digest}}
	target := releaseGrantTarget{
		Machine: grant.Order.Machine, Session: grant.Session, Platform: grant.Order.Platform, RunningTag: grant.Incumbent,
		Capable: true, Current: true, Withdrawn: true,
	}
	for _, tc := range []struct {
		name    string
		enabled bool
		build   string
		commit  *committedNodeRelease
		change  func(*releaseGrantTarget)
	}{
		{"default off", false, commit.Tag, &commit, nil},
		{"missing commit", true, commit.Tag, nil, nil},
		{"different running hub build", true, "v1.21.0", &commit, nil},
		{"old node", true, commit.Tag, &commit, func(n *releaseGrantTarget) { n.Capable = false }},
		{"stale session", true, commit.Tag, &commit, func(n *releaseGrantTarget) { n.Current = false }},
		{"downgrade", true, commit.Tag, &commit, func(n *releaseGrantTarget) { n.RunningTag = "v1.21.0" }},
		{"still available for placement", true, commit.Tag, &commit, func(n *releaseGrantTarget) { n.Withdrawn = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := target
			if tc.change != nil {
				tc.change(&n)
			}
			_, err := admitReleaseGrant(tc.enabled, tc.build, tc.commit, n, grant.Order.Attempt, grant.GrantedAt, func(ActivationPermit) error {
				t.Fatal("ineligible grant reached reserve")
				return nil
			})
			if !errors.Is(err, errReleaseAdmission) {
				t.Fatalf("invalid admission = %v", err)
			}
		})
	}
	var written ActivationPermit
	result, err := admitReleaseGrant(true, commit.Tag, &commit, target, grant.Order.Attempt, grant.GrantedAt, func(permit ActivationPermit) error {
		written = permit
		return nil
	})
	if err != nil || written != grant || result != grant {
		t.Fatalf("admitted result=%+v written=%+v error=%v, want %+v", result, written, err, grant)
	}
}
