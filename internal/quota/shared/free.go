package shared

import "time"

// A pool with a free tier (devin) publishes the tier's availability next to its
// paid windows. These are pacelever's rules for that state (shared_devin.go),
// so a reading either writer publishes is read the same by both.

// NormalizeFree is b as a reader sees it at now, and whether it is well formed.
// An exhausted state needs a reset; one whose reset has passed reads as
// available; available and unknown carry no reset. Nil is valid and absent.
func NormalizeFree(b *FreeBucket, now time.Time) (*FreeBucket, bool) {
	if b == nil {
		return nil, true
	}
	switch b.State {
	case FreeAvailable, FreeUnknown:
		return &FreeBucket{State: b.State, Contributions: b.Contributions}, b.ResetsAt == nil
	case FreeExhausted:
		if b.ResetsAt == nil || b.ResetsAt.IsZero() {
			return nil, false
		}
		if !b.ResetsAt.After(now) {
			return &FreeBucket{State: FreeAvailable, Contributions: b.Contributions}, true
		}
		return &FreeBucket{State: b.State, ResetsAt: b.ResetsAt, Contributions: b.Contributions}, true
	}
	return nil, false
}

// freeNeedsPublish reports whether this host's own free state must reach the
// store although the stored reading is fresh: a locally recorded exceed must
// not wait for the reading to age, and a host without that record must not
// clear another host's active hold.
func freeNeedsPublish(stored, local *FreeBucket, now time.Time) bool {
	prior, ok := NormalizeFree(stored, now)
	if !ok || prior == nil {
		return true
	}
	if localContributionsNeedPublish(prior.Contributions, local.Contributions) {
		return true
	}
	if local.State == FreeUnknown {
		return prior.State != FreeUnknown && prior.State != FreeExhausted
	}
	return local.State == FreeExhausted && (prior.State != FreeExhausted || local.ResetsAt.After(*prior.ResetsAt))
}

// mergeFree is the state to publish: another host's active, later hold wins
// over this host's weaker record.
func mergeFree(stored, local *FreeBucket, now time.Time) *FreeBucket {
	prior, ok := NormalizeFree(stored, now)
	contributions := map[string]FreeContribution{}
	if ok && prior != nil {
		for id, contribution := range prior.Contributions {
			contributions[id] = contribution
		}
		if len(prior.Contributions) == 0 && prior.State == FreeExhausted {
			contributions["legacy-aggregate"] = FreeContribution{ResetAt: prior.ResetsAt}
		}
	}
	for id, contribution := range local.Contributions {
		previous, exists := contributions[id]
		if !exists || contribution.ObservedAt.After(previous.ObservedAt) || contribution.ObservedAt.Equal(previous.ObservedAt) && previous.Retracted && !contribution.Retracted {
			contributions[id] = contribution
		}
	}
	if legacy, exists := contributions["legacy-aggregate"]; exists && legacy.ResetAt != nil {
		for id, contribution := range local.Contributions {
			if id != "legacy-aggregate" && contribution.Retracted && contribution.ResetAt != nil && contribution.ResetAt.Equal(*legacy.ResetAt) && contribution.ObservedAt.After(time.Time{}) {
				delete(contributions, "legacy-aggregate")
				break
			}
		}
	}
	if len(contributions) > 0 {
		var latest *time.Time
		for _, contribution := range contributions {
			if contribution.Retracted || contribution.ResetAt == nil || !contribution.ResetAt.After(now) {
				continue
			}
			if latest == nil || contribution.ResetAt.After(*latest) {
				latest = contribution.ResetAt
			}
		}
		if latest != nil {
			return &FreeBucket{State: FreeExhausted, ResetsAt: latest, Contributions: contributions}
		}
		return &FreeBucket{State: FreeAvailable, Contributions: contributions}
	}
	// Older shared readings carry only the aggregate. Keep them conservative
	// until a host-keyed contribution can account for the hold.
	if ok && prior != nil && prior.State == FreeExhausted {
		if local.State != FreeExhausted || local.ResetsAt == nil || prior.ResetsAt.After(*local.ResetsAt) {
			return prior
		}
	}
	return &FreeBucket{State: local.State, ResetsAt: local.ResetsAt, Contributions: contributions}
}

func localContributionsNeedPublish(stored, local map[string]FreeContribution) bool {
	for id, contribution := range local {
		other, ok := stored[id]
		if !ok || contribution.Retracted != other.Retracted || !contribution.ObservedAt.Equal(other.ObservedAt) || !sameReset(contribution.ResetAt, other.ResetAt) {
			return true
		}
	}
	return false
}

func sameReset(left, right *time.Time) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return left.Equal(*right)
}
