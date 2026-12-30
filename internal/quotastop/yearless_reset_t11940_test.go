package quotastop

// hk 11940: a reset written without a year is never read as next year once it
// has passed, in both readers that take one.

import (
	"testing"
	"time"
)

func TestYearlessResetInBothReaders_t11940(t *testing.T) {
	at := func(year int, month time.Month, day, hour, minute int) time.Time {
		return time.Date(year, month, day, hour, minute, 0, 0, t11936Zone)
	}
	readers := []struct {
		name string
		read func(date string, now time.Time) (Stop, bool)
	}{
		{"agy", func(date string, now time.Time) (Stop, bool) {
			screen := "⚠ You've reached your Antigravity Starter Quota limit. Resets " + date + ".\n" + t11936Advert + t11936Composer
			return ClassifyAgent(screen, "agy", now, t11936Zone)
		}},
		{"dated", func(date string, now time.Time) (Stop, bool) {
			return Classify("You've hit your weekly limit · resets "+date+"\nChoose an option: wait or upgrade", now, t11936Zone)
		}},
	}
	jan6 := "Jan 6 at 12:07 PM"
	for _, tc := range []struct {
		name, date string
		now, want  time.Time
	}{
		{"next year", jan6, at(2026, 12, 30, 12, 0), at(2027, 1, 6, 12, 7)},
		{"same year", jan6, at(2027, 1, 5, 12, 0), at(2027, 1, 6, 12, 7)},
		{"a minute passed", jan6, at(2027, 1, 6, 12, 8), at(2027, 1, 6, 12, 7)},
		{"two weeks passed", jan6, at(2027, 1, 20, 12, 0), at(2027, 1, 6, 12, 7)},
		{"next year, 8 days ahead", jan6, at(2026, 12, 29, 12, 7), at(2027, 1, 6, 12, 7)},
		{"next year, past 8 days", jan6, at(2026, 12, 29, 12, 6), at(2026, 1, 6, 12, 7)},
		{"December seen in January", "Dec 31 at 11:00 PM", at(2027, 1, 1, 0, 30), at(2026, 12, 31, 23, 0)},
		{"December ahead", "Dec 31 at 11:00 PM", at(2026, 12, 30, 12, 0), at(2026, 12, 31, 23, 0)},
		{"no such date", "Feb 30 at 12:07 PM", at(2027, 1, 5, 12, 0), time.Time{}},
	} {
		for _, reader := range readers {
			got, ok := reader.read(tc.date, tc.now)
			if !ok || !got.Reset.Equal(tc.want) {
				t.Errorf("%s, %s at %s: reset=%s ok=%t, want %s", reader.name, tc.name, tc.now, got.Reset, ok, tc.want)
			}
		}
	}
}
