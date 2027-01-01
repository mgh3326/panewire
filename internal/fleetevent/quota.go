package fleetevent

// Quota is the object of a panewire quota_reading or quota_reset line: one
// account window (panewire docs/quota-history.md). A value that was not
// measured is absent, never 0. Account is a fleet account key, never a name
// or an address.
type Quota struct {
	Pool    string `json:"pool"`
	Account string `json:"account"`
	// Window is absent on the one line of a stale account.
	Window     string   `json:"window,omitempty"`
	UsedPct    *float64 `json:"used_pct,omitempty"`
	ResetsAt   string   `json:"resets_at,omitempty"`
	MeasuredAt string   `json:"measured_at,omitempty"`
	// The rest is set on quota_reset lines only.
	ClosedAt        string   `json:"closed_at,omitempty"`
	UnusedPct       *float64 `json:"unused_pct,omitempty"`
	HoursAt100      *float64 `json:"hours_at_100,omitempty"`
	LastReadingAgeS *int64   `json:"last_reading_age_s,omitempty"`
	Early           *bool    `json:"early,omitempty"`
}

// Bounded is a normalised copy: codes for the pool and window, the account
// key and times redacted and bounded, and no figure JSON cannot write.
func (q *Quota) Bounded() *Quota {
	if q == nil {
		return nil
	}
	out := *q
	out.Pool, out.Window = Code(q.Pool), Code(q.Window)
	out.Account = Bound(Redact(q.Account), maxAccountKey)
	out.ResetsAt, out.MeasuredAt, out.ClosedAt = Bound(Redact(q.ResetsAt), maxCode), Bound(Redact(q.MeasuredAt), maxCode), Bound(Redact(q.ClosedAt), maxCode)
	out.UsedPct, out.UnusedPct, out.HoursAt100 = finiteOrNil(q.UsedPct), finiteOrNil(q.UnusedPct), finiteOrNil(q.HoursAt100)
	return &out
}
