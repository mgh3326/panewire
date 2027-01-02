package fleet

import (
	"flag"
	"path/filepath"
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
