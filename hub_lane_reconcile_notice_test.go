package panewire

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// laneNoticeState scripts one job's lane for laneReconciler: what the lane list
// answers, whether a registration works, what the receipt says, and whether the
// notice goes out. It records each notice the reconciler sends.
type laneNoticeState struct {
	listErr   error
	lanes     map[string]hubLaneProjection
	regErr    error
	pending   bool
	noticeErr error
	registers int
	notices   []laneNoticeCall
}

type laneNoticeCall struct {
	passes int
	cause  error
}

func newLaneNoticeReconciler(s *laneNoticeState) *laneReconciler {
	return &laneReconciler{
		list: func(context.Context) (map[string]hubLaneProjection, error) {
			if s.listErr != nil {
				return nil, s.listErr
			}
			if s.lanes == nil {
				return map[string]hubLaneProjection{}, nil
			}
			return s.lanes, nil
		},
		pending: func(HubActiveJob) bool { return s.pending },
		register: func(context.Context, HubActiveJob) error {
			s.registers++
			return s.regErr
		},
		notify: func(_ context.Context, _ HubActiveJob, passes int, cause error) error {
			s.notices = append(s.notices, laneNoticeCall{passes: passes, cause: cause})
			return s.noticeErr
		},
	}
}

// laneNoticeJob is the live job of these tests: a pane and a lane named "lane".
var laneNoticeJob = []HubActiveJob{{JobID: "job", AgentLabel: "lane", Pane: "pane"}}

// laneNoticeAt returns the pass times five minutes apart, inside the back-off's
// first 30 minutes after the third failed registration.
func laneNoticeAt(pass int) time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(pass) * laneReconcileInterval)
}

func TestLaneNoticeNeedsTwoFailedPasses(t *testing.T) {
	regErr := errors.New("registration refused")
	s := &laneNoticeState{pending: true, regErr: regErr}
	r := newLaneNoticeReconciler(s)
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(0))
	if len(s.notices) != 0 {
		t.Fatalf("one failed pass sent %d notices, want none", len(s.notices))
	}
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(1))
	if len(s.notices) != 1 || s.notices[0].passes != 2 || !errors.Is(s.notices[0].cause, regErr) {
		t.Fatalf("second failed pass notices=%+v, want one with passes=2 and the last cause", s.notices)
	}
}

func TestLaneNoticeCountStartsAgainAfterGoodPass(t *testing.T) {
	s := &laneNoticeState{pending: true, regErr: errors.New("refused")}
	r := newLaneNoticeReconciler(s)
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(0))
	s.lanes = map[string]hubLaneProjection{"lane": {Pane: "pane"}}
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(1))
	s.lanes = nil
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(2))
	if len(s.notices) != 0 {
		t.Fatalf("failed, good, failed sent %d notices, want none", len(s.notices))
	}
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(3))
	if len(s.notices) != 1 || s.notices[0].passes != 2 {
		t.Fatalf("two failures after a good pass notices=%+v, want one with passes=2", s.notices)
	}
}

func TestLaneNoticeSentOnceAndNeverRepeated(t *testing.T) {
	s := &laneNoticeState{pending: true, regErr: errors.New("refused")}
	r := newLaneNoticeReconciler(s)
	for pass := 0; pass < 2; pass++ {
		r.pass(context.Background(), laneNoticeJob, laneNoticeAt(pass))
	}
	if len(s.notices) != 1 {
		t.Fatalf("notices after two failed passes = %d, want exactly one", len(s.notices))
	}
	// The third and fourth passes fail too (the third starts the back-off, so the
	// fourth makes no attempt); neither sends another notice.
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(2))
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(3))
	if len(s.notices) != 1 {
		t.Fatalf("notices after four failed passes = %d, want still one", len(s.notices))
	}
}

func TestLaneNoticeFailedSendIsTriedAgainAtNextPass(t *testing.T) {
	s := &laneNoticeState{pending: true, regErr: errors.New("refused"), noticeErr: errors.New("socket down")}
	r := newLaneNoticeReconciler(s)
	for pass := 0; pass < 3; pass++ {
		r.pass(context.Background(), laneNoticeJob, laneNoticeAt(pass))
	}
	if len(s.notices) != 2 || s.notices[0].passes != 2 || s.notices[1].passes != 3 {
		t.Fatalf("failed sends notices=%+v, want one try at pass 2 and another at pass 3", s.notices)
	}
	// Later passes are inside the back-off and the list is readable, so no
	// registration is attempted; the unsent notice still goes out on the first.
	s.noticeErr = nil
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(4))
	if len(s.notices) != 3 {
		t.Fatalf("notice after the send recovered: %d calls, want 3", len(s.notices))
	}
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(5))
	if len(s.notices) != 3 {
		t.Fatalf("delivered notice was sent again: %d calls", len(s.notices))
	}
}

func TestLaneNoticeNoneWhenRegistrationWorks(t *testing.T) {
	s := &laneNoticeState{pending: true, listErr: errors.New("hub lanes unavailable")}
	r := newLaneNoticeReconciler(s)
	for pass := 0; pass < 3; pass++ {
		r.pass(context.Background(), laneNoticeJob, laneNoticeAt(pass))
	}
	if s.registers != 3 || len(s.notices) != 0 {
		t.Fatalf("registrations=%d notices=%d, want 3 and none: the loop registered the lane", s.registers, len(s.notices))
	}
}

func TestLaneNoticeNoneWhenReceiptSaysRegistered(t *testing.T) {
	s := &laneNoticeState{pending: false, regErr: errors.New("refused")}
	r := newLaneNoticeReconciler(s)
	for pass := 0; pass < 3; pass++ {
		r.pass(context.Background(), laneNoticeJob, laneNoticeAt(pass))
	}
	if len(s.notices) != 0 {
		t.Fatalf("receipt not unregistered, notices=%d, want none", len(s.notices))
	}
}

func TestLaneNoticeNoneWhenJobEndsOrPaneIsGone(t *testing.T) {
	s := &laneNoticeState{pending: true, regErr: errors.New("refused")}
	r := newLaneNoticeReconciler(s)
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(0))
	r.pass(context.Background(), nil, laneNoticeAt(1))
	r.pass(context.Background(), []HubActiveJob{{JobID: "job", AgentLabel: "lane"}}, laneNoticeAt(2))
	if len(s.notices) != 0 {
		t.Fatalf("ended or paneless job sent %d notices, want none", len(s.notices))
	}
	if len(r.retries) != 0 {
		t.Fatalf("state of an ended job kept: %+v", r.retries)
	}
}

func TestLaneNoticeAfterListFailureAndRefusedRegistration(t *testing.T) {
	regErr := errors.New("lanes rejected by hub")
	s := &laneNoticeState{pending: true, listErr: errors.New("hub lanes unavailable"), regErr: regErr}
	r := newLaneNoticeReconciler(s)
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(0))
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(1))
	if len(s.notices) != 1 || !errors.Is(s.notices[0].cause, regErr) {
		t.Fatalf("notices=%+v, want one carrying the registration refusal", s.notices)
	}
}

// The notice's reason is the pass's last cause, passed through unchanged; the
// fleet package redacts it before it leaves the node (noticeNodeLaneUnregistered).
func TestLaneNoticeCarriesLastPassCause(t *testing.T) {
	first := errors.New("first refusal")
	last := errors.New("last refusal")
	s := &laneNoticeState{pending: true, regErr: first}
	r := newLaneNoticeReconciler(s)
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(0))
	s.regErr = last
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(1))
	if len(s.notices) != 1 || !errors.Is(s.notices[0].cause, last) {
		t.Fatalf("notice cause=%+v, want the last failure", s.notices)
	}
}

// A takeover's own-lane registration runs after job.spawned, so the receipt
// keeps no flag; its failure is the ledger's job.lane_registration_failed. The
// notice gate reads that failure as pending until job.lane_registered retires it.
func TestLaneNoticePendingFromTakeoverLaneFailure(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("000001.json", `{"kind":"job.spawned","payload":{"pane_id":"w:p1"}}`)
	if pendingLaneRegistration(dir) {
		t.Fatal("a spawn that registered nothing after job.spawned is pending: no failure is recorded yet")
	}
	write("000002.json", `{"kind":"job.lane_registration_failed","payload":{"lane":"worker-a","lane_error":"refused"}}`)
	if !pendingLaneRegistration(dir) {
		t.Fatal("a recorded takeover lane failure is not pending: the notice could never go out")
	}
	write("000003.json", `{"kind":"job.lane_registered","payload":{"hub_lane":"worker-a"}}`)
	if pendingLaneRegistration(dir) {
		t.Fatal("a later registration did not retire the failure")
	}
}

// A same-name row that another pane holds is not this job's route: the pass
// registers nothing over it, and the job's notice goes out after the usual two
// passes, with the cause saying so.
func TestLaneNoticeSameNameRowOnOtherPaneIsNotRegistered(t *testing.T) {
	s := &laneNoticeState{pending: true, lanes: map[string]hubLaneProjection{"lane": {Pane: "old-pane"}}}
	r := newLaneNoticeReconciler(s)
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(0))
	r.pass(context.Background(), laneNoticeJob, laneNoticeAt(1))
	if s.registers != 0 {
		t.Fatalf("registrations over another pane's route = %d, want none", s.registers)
	}
	if len(s.notices) != 1 || s.notices[0].passes != 2 || !errors.Is(s.notices[0].cause, errLaneHeldByOtherPane) {
		t.Fatalf("notices=%+v, want one after two passes naming the other pane", s.notices)
	}
}
