package panewire

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// relayContextMaxBytes is the size Relay cuts a custom context to.
const relayContextMaxBytes = 8192

// A crash traceback longer than one custom context can hold is split across
// contexts. Relay cuts a custom context at 8 KiB of JSON, so each part must
// fit, and the parts must rejoin to the whole bounded traceback.
func TestCrashReportTracebackSplitsAcrossContextsWithinRelayLimit(t *testing.T) {
	// Quotes and angle brackets are escaped in JSON, so this text takes more
	// JSON bytes than it has bytes: a worst case for the per-context size.
	line := "goroutine 7 [chan receive]: \"quoted\" <tag> & caf\u00e9 \u0001\n"
	// Longer than crashReportMaxBytes, so the bound and the split both apply.
	text := strings.Repeat(line, (crashReportMaxBytes+4<<10)/len(line))
	dir := t.TempDir()
	path := filepath.Join(dir, "crash-1-1.log")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	event := crashReportEvent("panewire", path)
	if event == nil {
		t.Fatal("no event")
	}
	var rejoined strings.Builder
	parts := 0
	for i := 1; ; i++ {
		name := "crash"
		if i > 1 {
			name = "crash_" + strconv.Itoa(i)
		}
		ctx, ok := event.Contexts[name]
		if !ok {
			break
		}
		parts++
		raw, err := json.Marshal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) > relayContextMaxBytes {
			t.Fatalf("context %s is %d bytes of JSON; Relay cuts at 8192", name, len(raw))
		}
		part, _ := ctx["traceback"].(string)
		rejoined.WriteString(part)
	}
	if parts < 2 {
		t.Fatalf("traceback of %d bytes fit one context", len(text))
	}
	want := utf8PrefixWithin(crashReportScrub(text), crashReportMaxBytes)
	if rejoined.String() != want {
		t.Fatalf("rejoined traceback differs from the bounded traceback: got %d bytes, want %d", rejoined.Len(), len(want))
	}
	if len(event.Contexts) != parts {
		t.Fatalf("contexts=%d parts=%d", len(event.Contexts), parts)
	}
}
