// Package sentrywire is a test helper. A test points a Sentry client at a Sink,
// a local ingest endpoint that records every envelope the client posts, and
// compares the JSON of the items with a golden file. The golden is the wire
// contract of the SDK for that kind of event: an SDK upgrade that changes a
// byte of it shows in the test.
package sentrywire

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/mgh3326/panewire/internal/durable"
)

// Sink records the envelopes posted to it and answers each with 200.
type Sink struct {
	// DSN is the client DSN that sends to this sink.
	DSN string

	mu        sync.Mutex
	envelopes [][]byte
}

// NewSink starts a sink for the life of t.
func NewSink(t testing.TB) *Sink {
	t.Helper()
	s := &Sink{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if body, err = io.ReadAll(zr); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		s.mu.Lock()
		s.envelopes = append(s.envelopes, body)
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"00000000000000000000000000000000"}`))
	}))
	t.Cleanup(server.Close)
	s.DSN = "http://public@" + strings.TrimPrefix(server.URL, "http://") + "/1"
	return s
}

// item is one envelope item: its type and its decoded payload.
type item struct {
	kind    string
	payload any
}

// items decodes every item the sink received, in arrival order.
func (s *Sink) items(t testing.TB) []item {
	t.Helper()
	s.mu.Lock()
	envelopes := append([][]byte(nil), s.envelopes...)
	s.mu.Unlock()
	var out []item
	for _, envelope := range envelopes {
		// Line one is the envelope header; then each item is a header line
		// and its payload line.
		lines := bytes.Split(envelope, []byte("\n"))
		for i := 1; i+1 < len(lines); i += 2 {
			var head struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(lines[i], &head); err != nil {
				t.Fatalf("item header: %v", err)
			}
			var payload any
			if err := json.Unmarshal(lines[i+1], &payload); err != nil {
				t.Fatalf("%s payload: %v", head.Type, err)
			}
			out = append(out, item{kind: head.Type, payload: payload})
		}
	}
	return out
}

// ItemTypes returns the type of every item the sink received, sorted.
func (s *Sink) ItemTypes(t testing.TB) []string {
	t.Helper()
	var kinds []string
	for _, it := range s.items(t) {
		kinds = append(kinds, it.kind)
	}
	sort.Strings(kinds)
	return kinds
}

// Normalized returns the items the sink received as an indented JSON array of
// {"item": type, "payload": ...}, sorted so that the order envelopes arrived
// in does not matter. Values that differ on every run or machine are replaced
// by placeholders; see normalize.
func (s *Sink) Normalized(t testing.TB) []byte {
	t.Helper()
	type keyed struct {
		key   string
		value map[string]any
	}
	var items []keyed
	for _, it := range s.items(t) {
		normalize(it.payload, "")
		value := map[string]any{"item": it.kind, "payload": it.payload}
		key, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, keyed{key: string(key), value: value})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].key < items[j].key })
	list := make([]map[string]any, 0, len(items))
	for _, it := range items {
		list = append(list, it.value)
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(list); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// placeholders replace the values that change on every run or machine.
var placeholders = map[string]string{
	"event_id":        "<event_id>",
	"trace_id":        "<trace_id>",
	"span_id":         "<span_id>",
	"parent_span_id":  "<span_id>",
	"timestamp":       "<time>",
	"start_timestamp": "<time>",
	"server_name":     "<server_name>",
}

// machineKeys hold facts about the machine and its build. Their key sets
// differ by OS (the module list links platform-specific packages), so each
// value is one placeholder; the key names are not part of the contract.
var machineKeys = map[string]bool{"device": true, "os": true, "runtime": true, "modules": true}

// normalize rewrites v in place. The SDK version, under "sdk" and in its
// "packages" list, is a placeholder too: an SDK bump is reported in the pull
// request rather than shown as a difference in every golden.
func normalize(v any, parent string) {
	switch x := v.(type) {
	case map[string]any:
		for key, child := range x {
			if placeholder, ok := placeholders[key]; ok {
				x[key] = placeholder
				continue
			}
			if machineKeys[key] {
				x[key] = "<machine>"
				continue
			}
			if key == "version" && (parent == "sdk" || parent == "packages") {
				x[key] = "<sdk-version>"
				continue
			}
			normalize(child, key)
		}
	case []any:
		for _, child := range x {
			normalize(child, parent)
		}
	}
}

// AssertGolden compares Normalized with the file at path. With write set it
// rewrites the file instead, so a reviewed change of the wire is recorded in
// the same commit.
func (s *Sink) AssertGolden(t testing.TB, path string, write bool) {
	t.Helper()
	got := s.Normalized(t)
	if write {
		if err := durable.ReplaceFileAtomically(path, ".sentry-wire-*", got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run the test with the write flag to create it)", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("wire JSON differs from %s; the new JSON is:\n%s", path, got)
	}
}
