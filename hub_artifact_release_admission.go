package panewire

import (
	"errors"
	"time"
)

// committedNodeRelease is the input supplied by the release-bound rollout
// authority. A hub version string or a node report cannot supply this proof.
type committedNodeRelease struct {
	Tag        string
	Generation uint64
	Digests    map[string]string
}

type releaseGrantTarget struct {
	Machine, Session, Platform, RunningTag string
	Capable, Current, Withdrawn            bool
	Machines                               string
	Sessions                               string
}

var errReleaseAdmission = errors.New("node release grant admission failed")

// admitReleaseGrant must run with the current registration and committed
// release pinned until the admission callback has durably reserved the slot.
// A nil commit source is the production state until hk 7813's successor lands.
func admitReleaseGrant(enabled bool, runningHub string, committed *committedNodeRelease, target releaseGrantTarget, attempt string, now time.Time, reserve func(ActivationPermit) error) (ActivationPermit, error) {
	if !enabled || committed == nil || committed.Tag != runningHub ||
		!target.Capable || !target.Current || !target.Withdrawn ||
		len(target.RunningTag) > releaseStampMaxBytes || !releaseTagPattern.MatchString(target.RunningTag) {
		return ActivationPermit{}, errReleaseAdmission
	}
	grant := ActivationPermit{
		Order: NodeReleaseOrder{
			Machine: target.Machine, Release: committed.Tag, Platform: target.Platform,
			Digest: committed.Digests[target.Platform], Generation: committed.Generation, Attempt: attempt,
		},
		Session: target.Session, GrantedAt: now, Incumbent: target.RunningTag, Machines: target.Machines, Sessions: target.Sessions,
	}
	if !grant.valid() {
		return ActivationPermit{}, errReleaseAdmission
	}
	if err := reserve(grant); err != nil {
		return ActivationPermit{}, err
	}
	return grant, nil
}
