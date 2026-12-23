package panewire

import (
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const quotaUnreadReason = "spawn_failed:quota_unread"

func spawnQuotaUnread(result hubSpawnResult) (string, bool) {
	if result.RC != 4 || result.Error != "spawn_failed" {
		return "", false
	}
	return fleet.QuotaUnreadRefusal(spawnResultRefusal(result.StdoutTail))
}

// quotaUnreadSeat matches only the refused host, then the account when the
// bind recorded it or the profile when the account was unknown.
func quotaUnreadSeat(exclusions []hubSpawnExclusion, now time.Time, host, profile, account string) (hubSpawnExclusion, bool) {
	for _, excluded := range exclusions {
		if excluded.Reason != quotaUnreadReason || excluded.Machine != host || !excluded.liveAt(now) {
			continue
		}
		if excluded.Account != "" && excluded.Account == account || excluded.Account == "" && excluded.Profile == profile {
			return excluded, true
		}
	}
	return hubSpawnExclusion{}, false
}

// quotaUnreadPlacementSeat also applies full-quota seat exclusions during
// a mixed request's re-selection, so a full seat cannot mask an alternative
// pool while an unread seat is backing off.
func quotaUnreadPlacementSeat(exclusions []hubSpawnExclusion, now time.Time, host, profile, account string) bool {
	if _, excluded := quotaUnreadSeat(exclusions, now, host, profile, account); excluded {
		return true
	}
	for _, excluded := range exclusions {
		if excluded.Machine == host && excluded.Profile == profile && spawnReasonQuotaFull(excluded.Reason) && excluded.liveAt(now) {
			return true
		}
	}
	return false
}

func quotaUnreadNextCheck(task hubSpawnTask, now time.Time) time.Time {
	var next time.Time
	for _, excluded := range task.Exclusions {
		if excluded.Reason != quotaUnreadReason || excluded.ExpiresMS == 0 || !excluded.liveAt(now) {
			continue
		}
		expiry := time.UnixMilli(excluded.ExpiresMS).UTC()
		if next.IsZero() || expiry.Before(next) {
			next = expiry
		}
	}
	return next
}

// quotaUnreadTried keeps account detail even if the display reason reaches its
// text limit. Entries include expired exclusions so the outcome names each
// host and account that refused during this request.
func quotaUnreadTried(exclusions []hubSpawnExclusion) []hubSpawnTried {
	var tried []hubSpawnTried
	seen := map[hubSpawnTried]bool{}
	for _, excluded := range exclusions {
		if excluded.Reason != quotaUnreadReason {
			continue
		}
		reason := "account=" + excluded.Account
		if excluded.Account == "" {
			reason = "profile=" + excluded.Profile + " account=unknown"
		}
		entry := hubSpawnTried{Host: excluded.Machine, Reason: reason}
		if !seen[entry] {
			seen[entry] = true
			tried = append(tried, entry)
		}
	}
	return tried
}
