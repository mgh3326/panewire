package fleet

import (
	"flag"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/panewire/internal/sentrywire"
)

// writeSentryWireGolden rewrites testdata/sentry_wire from the JSON this build
// sends. Run it only for a reviewed change of the wire.
var writeSentryWireGolden = flag.Bool("write-sentry-wire-golden", false, "rewrite testdata/sentry_wire golden files")

// TestSentryWireFleetWarning compares the warning a node sends from its
// lifecycle paths with its golden: the JSON that leaves the program.
func TestSentryWireFleetWarning(t *testing.T) {
	sink := sentrywire.NewSink(t)
	t.Setenv(sentryWarningDSNEnv, sink.DSN)
	a := &App{StateDir: t.TempDir()}
	a.captureSentryWarning([]string{"relay-dropped", "cmd"}, "RELAY_DROPPED cmd", map[string]string{"lane": "lane-a"})
	sink.AssertGolden(t, filepath.Join("testdata", "sentry_wire", "fleet_warning.json"), *writeSentryWireGolden)
}

// TestSentryWireFleetHeldWarningSendsNoClientReport: the warning bound holds
// the second identical warning; the drop must not reach Sentry as a client
// report on the next warning's envelope.
func TestSentryWireFleetHeldWarningSendsNoClientReport(t *testing.T) {
	sink := sentrywire.NewSink(t)
	t.Setenv(sentryWarningDSNEnv, sink.DSN)
	a := &App{StateDir: t.TempDir()}
	a.captureSentryWarning([]string{"relay-dropped", "cmd"}, "RELAY_DROPPED cmd", map[string]string{"lane": "lane-a"})
	a.captureSentryWarning([]string{"relay-dropped", "cmd"}, "RELAY_DROPPED cmd", map[string]string{"lane": "lane-a"})
	a.captureSentryWarning([]string{"relay-dropped", "other"}, "RELAY_DROPPED other", map[string]string{"lane": "lane-a"})
	if got := sink.ItemTypes(t); strings.Join(got, ",") != "event,event" {
		t.Fatalf("wire items = %v; want two events and no client_report", got)
	}
}
