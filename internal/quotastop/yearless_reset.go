package quotastop

import (
	"strconv"
	"time"
)

// yearlessResetHorizon bounds how far the reset of another year may lie from
// the observation: the window is 7d, with a day to spare.
const yearlessResetHorizon = 8 * 24 * time.Hour

// yearlessReset reads a limit screen's reset written without a year: date is
// "Jan 6", clock is in clockLayout, both local to zone. It is this year's such
// date, ahead or passed. Next year's is read only when it is at most the horizon
// ahead, so a passed reset still on the screen stays passed and holds nothing.
// Last year's is read likewise, when this year's is further out than the horizon
// and last year's passed within it (a December reset seen in January). Zero when
// the text is no date.
func yearlessReset(date, clock, clockLayout string, now time.Time, zone *time.Location) time.Time {
	year := now.In(zone).Year()
	read := func(y int) (time.Time, bool) {
		at, err := time.ParseInLocation("Jan 2 2006 "+clockLayout, date+" "+strconv.Itoa(y)+" "+clock, zone)
		return at.UTC(), err == nil
	}
	current, ok := read(year)
	if ok && !current.Before(now) {
		if previous, read := read(year - 1); read && current.Sub(now) > yearlessResetHorizon && now.Sub(previous) <= yearlessResetHorizon {
			return previous
		}
		return current
	}
	if next, read := read(year + 1); read && next.Sub(now) <= yearlessResetHorizon {
		return next
	}
	if ok {
		return current
	}
	return time.Time{}
}
