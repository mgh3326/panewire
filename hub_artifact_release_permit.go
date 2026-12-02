package panewire

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	releasePermitRecord = "active.json"
	releasePermitLock   = "permit.lock"
	releasePermitLimit  = 4096
)

var (
	errReleasePermitBusy    = errors.New("fleet activation permit is occupied")
	errReleasePermitInvalid = errors.New("fleet activation permit is invalid")
	errReleasePermitSettled = errors.New("release already settled or in backoff")
)

// ActivationPermit records the hub's grant before authorization can be sent.
// It has no expiry. Uncertain delivery leaves this record in force.
type ActivationPermit struct {
	Order     NodeReleaseOrder `json:"order"`
	Session   string           `json:"session"`
	GrantedAt time.Time        `json:"granted_at"`
	Incumbent string           `json:"incumbent"`
	Machines  string           `json:"machines,omitempty"`
	Sessions  string           `json:"sessions,omitempty"`
}

type releasePermitRecordState struct {
	Permit      ActivationPermit      `json:"permit"`
	Disposition *releasePermitReceipt `json:"disposition,omitempty"`
}

type releaseOrderDisposition struct {
	Permit    ActivationPermit     `json:"permit"`
	Receipt   releasePermitReceipt `json:"receipt"`
	SettledAt time.Time            `json:"settled_at"`
}

const releaseReissueBackoff = time.Minute

type releasePermitReceipt struct {
	Order        NodeReleaseOrder `json:"order"`
	GrantSession string           `json:"grant_session"`
	Event        string           `json:"event"`
	EventID      string           `json:"event_id"`
	Version      string           `json:"version,omitempty"`
	Reason       string           `json:"reason,omitempty"`
	Sealed       bool             `json:"sealed"`
}

// releasePermitPeer is the hub's observation of the authenticated result
// sender. The receipt cannot supply its own registration time or version.
type releasePermitPeer struct {
	Machine, Session, Version string
	ConnectedAt               time.Time
	ObservedAt                time.Time
	Current                   bool
	// Roster reports whether every node of the permit's roster is still on a
	// fresh session at the receipt's version. It is required to settle
	// installed and rolled_back, and the hub answers it under its own lock
	// without writing to disk inside it.
	Roster func() bool
}

func (r releasePermitReceipt) binds(permit ActivationPermit) bool {
	if r.Order != permit.Order || r.GrantSession != permit.Session || !validHubRequestID(r.EventID) || !r.Sealed {
		return false
	}
	switch r.Event {
	case "node.release.refused", "node.release.deferred":
		return true
	case "node.release.current", "node.release.installed":
		return r.Version == permit.Order.Release
	case "node.release.rolled_back":
		return r.Version == permit.Incumbent
	}
	return false
}

func (r releasePermitReceipt) authorizesSettlement(permit ActivationPermit, peer releasePermitPeer) bool {
	if !r.binds(permit) || !peer.Current || peer.Machine != permit.Order.Machine || !validHubRequestID(peer.Session) {
		return false
	}
	switch r.Event {
	case "node.release.refused", "node.release.deferred":
		// The node sealed an immutable result for this exact attempt.
		return true
	case "node.release.current":
		return (peer.Session == permit.Session || peer.ConnectedAt.After(permit.GrantedAt)) && peer.Version == r.Version
	case "node.release.installed", "node.release.rolled_back":
		// The node restarted: its authenticated session must be new, at the
		// version it reports, and so must every other node of the roster.
		return peer.ConnectedAt.After(permit.GrantedAt) && peer.Session != permit.Session &&
			peer.Version == r.Version && peer.Roster != nil && peer.Roster()
	}
	return false
}

func (p ActivationPermit) valid() bool {
	if !(p.Order.valid() && validHubRequestID(p.Session) && !p.GrantedAt.IsZero() &&
		len(p.Incumbent) <= releaseStampMaxBytes && releaseTagPattern.MatchString(p.Incumbent) &&
		compareNodeReleaseTags(p.Order.Release, p.Incumbent) >= 0) {
		return false
	}
	if p.Machines == "" {
		return p.Sessions == ""
	}
	machines, sessions := strings.Split(p.Machines, ","), strings.Split(p.Sessions, ",")
	if len(machines) > 8 || len(machines) != len(sessions) || !slices.IsSorted(machines) {
		return false
	}
	primary := false
	for i, machine := range machines {
		if !machineIDPattern.MatchString(machine) || i > 0 && machines[i-1] == machine || !validHubRequestID(sessions[i]) {
			return false
		}
		if machine == p.Order.Machine {
			primary = sessions[i] == p.Session
		}
	}
	return primary
}

// releaseActivationStore is opened on the hub's durable state volume. The
// private directory keeps the OS file lock stable across hub processes.
type releaseActivationStore struct {
	dir              string
	beforeEventWrite func()
	// beforeSettleWrite runs before each record settle writes after its
	// history event; tests use it to observe the hub's locks during I/O.
	beforeSettleWrite func()
}

func openReleaseActivationStore(dir string) (releaseActivationStore, error) {
	if !filepath.IsAbs(dir) {
		return releaseActivationStore{}, errReleasePermitInvalid
	}
	dir = filepath.Clean(dir)
	if err := makePrivateArtifactDir(dir); err != nil {
		return releaseActivationStore{}, err
	}
	return releaseActivationStore{dir: dir}, nil
}

func (s releaseActivationStore) reserve(permit ActivationPermit) error {
	if s.dir == "" || !permit.valid() {
		return errReleasePermitInvalid
	}
	_, unlock, err := tryArtifactStoreLock(filepath.Join(s.dir, releasePermitLock))
	if errors.Is(err, errNodeGitOpBusy) {
		return errReleasePermitBusy
	}
	if err != nil {
		return err
	}
	defer unlock()

	current, err := s.active()
	if err != nil {
		return err
	}
	if current != nil {
		return errReleasePermitBusy
	}
	if prior, err := s.disposition(permit.Order); err != nil {
		return err
	} else if prior != nil && (prior.Receipt.Event != "node.release.deferred" || permit.GrantedAt.Before(prior.SettledAt.Add(releaseReissueBackoff))) {
		return errReleasePermitSettled
	}
	return writeArtifactRecord(filepath.Join(s.dir, releasePermitRecord), releasePermitRecordState{Permit: permit})
}

func releaseOrderDispositionName(order NodeReleaseOrder) string {
	return filepath.Join("dispositions", order.Machine+"-"+order.Digest+".json")
}

func (s releaseActivationStore) disposition(order NodeReleaseOrder) (*releaseOrderDisposition, error) {
	dir, err := os.OpenRoot(s.dir)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	var result releaseOrderDisposition
	ok, err := readPrivateReleaseRecord(dir, releaseOrderDispositionName(order), releasePermitLimit, &result)
	if err != nil || !ok {
		return nil, err
	}
	if !result.Permit.valid() || !result.Receipt.binds(result.Permit) || result.Permit.Order.Machine != order.Machine || result.Permit.Order.Digest != order.Digest {
		return nil, errReleasePermitInvalid
	}
	return &result, nil
}

// active performs a bounded read of an atomically published record. An
// unreadable or corrupt record fences the fleet instead of looking vacant.
func (s releaseActivationStore) active() (*ActivationPermit, error) {
	record, err := s.load()
	if err != nil || record == nil || record.Disposition != nil {
		return nil, err
	}
	return &record.Permit, nil
}

func (s releaseActivationStore) load() (*releasePermitRecordState, error) {
	if s.dir == "" {
		return nil, errReleasePermitInvalid
	}
	dir, err := os.OpenRoot(s.dir)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	var record releasePermitRecordState
	found, err := readPrivateReleaseRecord(dir, releasePermitRecord, releasePermitLimit, &record)
	if err != nil {
		return nil, errors.Join(errReleasePermitInvalid, err)
	}
	if !found {
		return nil, nil
	}
	if !record.Permit.valid() || record.Disposition != nil && !record.Disposition.binds(record.Permit) {
		return nil, errReleasePermitInvalid
	}
	return &record, nil
}

// settle only frees a slot by publishing a validated receipt on disk while
// still holding the same file lock used to authorize another node.
func (s releaseActivationStore) settle(receipt releasePermitReceipt, peer releasePermitPeer) (bool, error) {
	if s.dir == "" {
		return false, errReleasePermitInvalid
	}
	_, unlock, err := tryArtifactStoreLock(filepath.Join(s.dir, releasePermitLock))
	if err != nil {
		return false, err
	}
	defer unlock()
	record, err := s.load()
	if err != nil || record == nil {
		return false, err
	}
	if !receipt.authorizesSettlement(record.Permit, peer) {
		return false, nil
	}
	if record.Disposition != nil {
		return *record.Disposition == receipt, nil
	}
	if err := s.queueReleaseEvent(receipt); err != nil {
		return false, err
	}
	at := peer.ObservedAt
	if at.IsZero() {
		at = record.Permit.GrantedAt
	}
	outcome := releaseOrderDisposition{Permit: record.Permit, Receipt: receipt, SettledAt: at}
	if s.beforeSettleWrite != nil {
		s.beforeSettleWrite()
	}
	if err := writeArtifactRecord(filepath.Join(s.dir, releaseOrderDispositionName(receipt.Order)), outcome); err != nil {
		return false, err
	}
	// The writes above take time. The roster is asked once more immediately
	// before the record that frees the permit.
	if !receipt.authorizesSettlement(record.Permit, peer) {
		return false, nil
	}
	record.Disposition = &receipt
	if s.beforeSettleWrite != nil {
		s.beforeSettleWrite()
	}
	if err := writeArtifactRecord(filepath.Join(s.dir, releasePermitRecord), record); err != nil {
		return false, err
	}
	return true, nil
}
