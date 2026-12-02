package shared

import (
	"slices"
	"strings"
	"time"
)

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
// store although the stored reading is fresh.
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

// mergeFree upserts this host's latest contribution and recomputes the
// aggregate explicitly. The store preserves, but does not derive, this field.
func mergeFree(stored, local *FreeBucket, now time.Time) *FreeBucket {
	prior, ok := NormalizeFree(stored, now)
	byHost := make(map[string]FreeContribution)
	priorLatest := activeContributionReset(prior, now)
	unattributedAggregate := ok && prior != nil && prior.State == FreeExhausted &&
		(priorLatest == nil || prior.ResetsAt.After(*priorLatest))
	if ok && prior != nil {
		for _, contribution := range prior.Contributions {
			byHost[contribution.Host] = contribution
		}
	}
	for _, contribution := range local.Contributions {
		previous, exists := byHost[contribution.Host]
		if !exists || !contribution.ObservedAt.Before(previous.ObservedAt) {
			byHost[contribution.Host] = contribution
		}
	}
	contributions := make([]FreeContribution, 0, len(byHost))
	for _, contribution := range byHost {
		contributions = append(contributions, contribution)
	}
	slices.SortFunc(contributions, func(left, right FreeContribution) int {
		return strings.Compare(left.Host, right.Host)
	})

	var latest *time.Time
	unknown := local.State == FreeUnknown
	for _, contribution := range contributions {
		if contribution.State == FreeUnknown {
			unknown = true
		}
		if contribution.State != FreeExhausted || contribution.ResetsAt == nil || !contribution.ResetsAt.After(now) {
			continue
		}
		if latest == nil || contribution.ResetsAt.After(*latest) {
			latest = contribution.ResetsAt
		}
	}
	if local.State == FreeExhausted && local.ResetsAt != nil && local.ResetsAt.After(now) && (latest == nil || local.ResetsAt.After(*latest)) {
		latest = local.ResetsAt
	}
	if latest != nil {
		return &FreeBucket{State: FreeExhausted, ResetsAt: latest, Contributions: contributions}
	}
	// Preserve an aggregate that was not covered by the previously stored
	// contribution list. A reset match by itself cannot identify its writer.
	if unattributedAggregate {
		return &FreeBucket{State: prior.State, ResetsAt: prior.ResetsAt, Contributions: contributions}
	}
	if unknown || ok && prior != nil && len(prior.Contributions) == 0 && prior.State == FreeUnknown {
		return &FreeBucket{State: FreeUnknown, Contributions: contributions}
	}
	return &FreeBucket{State: FreeAvailable, Contributions: contributions}
}

func activeContributionReset(bucket *FreeBucket, now time.Time) *time.Time {
	if bucket == nil {
		return nil
	}
	var latest *time.Time
	for _, contribution := range bucket.Contributions {
		if contribution.State != FreeExhausted || contribution.ResetsAt == nil || !contribution.ResetsAt.After(now) {
			continue
		}
		if latest == nil || contribution.ResetsAt.After(*latest) {
			latest = contribution.ResetsAt
		}
	}
	return latest
}

func localContributionsNeedPublish(stored, local []FreeContribution) bool {
	for _, contribution := range local {
		var other *FreeContribution
		for i := range stored {
			if stored[i].Host == contribution.Host {
				other = &stored[i]
				break
			}
		}
		if other == nil || contribution.State != other.State || !contribution.ObservedAt.Equal(other.ObservedAt) || !sameReset(contribution.ResetsAt, other.ResetsAt) {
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
