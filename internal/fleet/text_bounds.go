package fleet

import "github.com/mgh3326/panewire/internal/textbound"

// The bounded-text rules this package owns. The root package's text_bounds.go
// cannot be imported from here (internal packages never import the root), so a
// variant that only fleet callers share lives beside them, under the same
// rule: a named limit, cut with a textbound helper, never an inline slice.

// laneEventTextLimit is the typed-line byte limit in emit.go.
const laneEventTextLimit = 2048

// splitReasonTextLimit bounds the --split-reason text a spawn stores in its
// task's hk document (spawn-split-reason/<task>, hk 9190). It counts runes, so
// a cut never lands inside a character.
const splitReasonTextLimit = 500

// splitReasonText is the cut applied to a split reason before it is stored.
func splitReasonText(reason string) string {
	return textbound.RunePrefix(reason, splitReasonTextLimit)
}
