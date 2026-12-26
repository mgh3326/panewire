package panewire

import (
	"context"
	"log/slog"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The node's job dir listing (hk 10937, docs/job-dir-ttl.md "Kept listing").
// After an hourly TTL pass that ran, the node writes the pass's listing to the
// hk document ops/job-dirs/<machine>. The write happens once the pass has
// returned, with none of its locks held, and a failed write changes nothing
// the pass did.

// jobDirListingEvery is how long after its last successful write the node
// writes the listing again. The first pass of the process always writes.
const jobDirListingEvery = 24 * time.Hour

// jobDirListingTimeout bounds one listing write.
const jobDirListingTimeout = 30 * time.Second

// jobDirListingKind is the hk document kind of the listing.
const jobDirListingKind = "note"

// jobDirListingWriter is the node's listing write state. Only the TTL loop
// touches it. put is nil in production, where fleet.PutHKDocument writes; a
// test sets it.
type jobDirListingWriter struct {
	// last is the time of the last successful write; zero before the first.
	last time.Time
	// failing is whether the current failure streak has logged its WARN.
	failing bool
	put     func(ctx context.Context, key, kind, job, body string) error
}

// writeJobDirListing writes listing when this process has not written one yet,
// or 24 h have passed since its last successful write, on the node's clock.
// A failed write logs one WARN per failure streak; the next pass tries again,
// because the last write is not moved.
func (client *HubClient) writeJobDirListing(ctx context.Context, listing fleet.JobDirListing) {
	w := &client.jobDirListing
	now := client.nowUTC()
	if !w.last.IsZero() && now.Sub(w.last) < jobDirListingEvery {
		return
	}
	machine := client.machineID
	if machine == "" {
		return
	}
	if err := client.putJobDirListing(ctx, listing, machine); err != nil {
		if !w.failing {
			slog.Warn("job dir listing write failed", "reason", fleet.HKReadErrorKind(err))
		}
		w.failing = true
		return
	}
	w.last, w.failing = now, false
}

// putJobDirListing sends the listing's body under jobDirListingTimeout.
func (client *HubClient) putJobDirListing(ctx context.Context, listing fleet.JobDirListing, machine string) error {
	body, err := fleet.JobDirListingBody(listing, machine)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, jobDirListingTimeout)
	defer cancel()
	put := client.jobDirListing.put
	if put == nil {
		put = fleet.PutHKDocument
	}
	return put(ctx, fleet.JobDirListingKey(machine), jobDirListingKind, "", string(body))
}
