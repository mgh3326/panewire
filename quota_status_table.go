package panewire

import (
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// quotaStatusRow is one printed line of the status table before alignment.
type quotaStatusRow struct {
	window, used, resets string
}

// writeQuotaStatusTable prints `quota status` for people: one row per pool and
// window, with the account id as the status JSON carries it. `--json` is the
// machine contract (writeQuotaStatusJSON); this text may change freely. classes
// is each pool's admission class (fleet.StatusPoolClass), the class the band
// is judged under, so the table cannot disagree with placement
// (fleet.StatusBand). A credit pool's row carries its credit entry's used share
// (when recorded) and expiry, not a reading's windows.
func writeQuotaStatusTable(out io.Writer, now time.Time, host quotaStatusHost, credit map[string]fleet.CreditWindow, classes map[string]string, policy fleet.PoolPolicy) {
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "HOST\tPOOL\tACCOUNT\tWINDOW\tUSED\tRESETS IN\tFRESHNESS\tBAND")
	for _, r := range host.Readings {
		freshness := "fresh"
		if r.Stale {
			freshness = "stale"
		}
		if r.Pool == "commandcode" && r.AgeSeconds != nil {
			// omp serves a cached report, so the age is part of the reading
			// (hk 4707): the time since omp fetched it.
			freshness += " " + quotaAge(time.Duration(*r.AgeSeconds*float64(time.Second)))
		}
		account := r.Account
		if account == "" {
			account = "-"
		}
		var rows []quotaStatusRow
		var band string
		if r.Credit != "" {
			band = fleet.StatusBand(policy, r.Pool, classes[r.Pool], r.Stale, nil, now)
			row := quotaStatusRow{window: "credit", used: "-", resets: "-"}
			if w := credit[r.Pool]; !w.ExpiresAt.IsZero() {
				if w.UsedPct != nil {
					row.used = fmt.Sprintf("%.1f%%", *w.UsedPct)
				}
				row.resets = quotaResetsIn(w.ExpiresAt.Sub(now))
			}
			rows = append(rows, row)
		} else {
			windows := r.statusWindows()
			band = fleet.StatusBand(policy, r.Pool, classes[r.Pool], r.Stale, windows, now, r.AnnouncedReset.Standing())
			announcedRow := fleet.AnnouncedResetWindow(windows)
			for i, b := range r.Buckets {
				row := quotaStatusRow{window: b.Window, used: "-", resets: "-"}
				if b.UsedPct != nil {
					row.used = fmt.Sprintf("%.1f%%", *b.UsedPct)
				}
				if reset, err := time.Parse(time.RFC3339Nano, b.ResetsAt); err == nil {
					row.resets = quotaResetsIn(reset.Sub(now))
				}
				if a := r.AnnouncedReset; a != nil && i == announcedRow {
					row.resets += " " + quotaAnnounced(a, now)
				}
				rows = append(rows, row)
			}
			if len(rows) == 0 {
				rows = append(rows, quotaStatusRow{window: "-", used: "-", resets: "-"})
			}
			// A reading that carries a provider-credit balance (commandcode)
			// gets one more row for it; a balance that alone refuses the
			// account shows the gate's refusal beside the number.
			if r.Balance != nil {
				row := quotaStatusRow{window: "balance", used: fmt.Sprintf("%g", *r.Balance), resets: "-"}
				if r.Refused != "" {
					row.resets = r.Refused
				}
				rows = append(rows, row)
			}
		}
		for _, row := range rows {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", host.Host, r.Pool, account, row.window, row.used, row.resets, freshness, band)
		}
	}
	_ = tw.Flush()
}

// quotaAnnounced names an announced reset beside the measured one.
func quotaAnnounced(a *fleet.AnnouncedResetStatus, now time.Time) string {
	at := a.At.UTC().Format("2006-01-02T15:04Z")
	if a.Standing() == nil {
		return fmt.Sprintf("(announced reset %s ended: %s)", at, a.Why)
	}
	pace := fmt.Sprintf("line %.1f%% pace %s", *a.LinePct, a.Pace)
	if !now.Before(a.At) {
		return fmt.Sprintf("(announced reset %s passed %s ago, not seen yet, %s)", at, quotaResetsIn(now.Sub(a.At)), pace)
	}
	return fmt.Sprintf("(announced reset %s, in %s, %s)", at, quotaResetsIn(a.At.Sub(now)), pace)
}

// quotaAge is how old a reading is, for people: "<1m" under a minute, then
// whole minutes, hours and days.
func quotaAge(age time.Duration) string {
	switch {
	case age < time.Minute:
		return "<1m"
	case age < time.Hour:
		return fmt.Sprintf("%dm", int(age/time.Minute))
	case age < 24*time.Hour:
		return fmt.Sprintf("%dh", int(age/time.Hour))
	}
	return fmt.Sprintf("%dd", int(age/(24*time.Hour)))
}

// quotaResetsIn is the time left until a window resets, for people: "passed"
// once it has, "<1m" under a minute, then the two most significant units.
func quotaResetsIn(left time.Duration) string {
	if left <= 0 {
		return "passed"
	}
	if left < time.Minute {
		return "<1m"
	}
	minutes := int(left / time.Minute)
	days, hours, mins := minutes/(24*60), minutes/60%24, minutes%60
	switch {
	case days > 0:
		return fmt.Sprintf("%dd %dh", days, hours)
	case hours > 0:
		return fmt.Sprintf("%dh %dm", hours, mins)
	}
	return fmt.Sprintf("%dm", mins)
}
