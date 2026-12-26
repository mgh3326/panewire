package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// hk 10971: the pass the node's own loop builds uploads what hk does not hold,
// judges the dir again and deletes it in the same pass.
func TestNodeJobDirExpiryUploadsThenDeletes_10971(t *testing.T) {
	app, dir, _ := ttlNodeApp(t)
	app.Config.Reap = map[string]any{"job_dir_ttl": "72h"}
	report := []byte("a report nothing published\n")
	path := filepath.Join(dir, "report.md")
	if err := os.WriteFile(path, report, 0600); err != nil {
		t.Fatal(err)
	}
	old := app.Now().Add(-73 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	docs := map[string]map[string]any{}
	hk := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, err := url.PathUnescape(strings.TrimPrefix(r.URL.EscapedPath(), "/v1/documents/"))
		if err != nil || !strings.HasPrefix(r.URL.EscapedPath(), "/v1/documents/") {
			http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodPut:
			var doc map[string]any
			if err := json.NewDecoder(r.Body).Decode(&doc); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			body, _ := doc["body"].(string)
			sum := sha256.Sum256([]byte(body))
			doc["key"], doc["sha256"] = key, hex.EncodeToString(sum[:])
			docs[key] = doc
			_ = json.NewEncoder(w).Encode(map[string]any{"document": doc, "changed": true})
		case http.MethodGet:
			doc, ok := docs[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":"not_found"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(doc)
		}
	}))
	t.Cleanup(hk.Close)
	t.Setenv("HANDOFFKEEP_URL", hk.URL)
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "svc-panewire-test-token")
	t.Setenv("HANDOFFKEEP_CF_ACCESS_CLIENT_ID", "")
	t.Setenv("HANDOFFKEEP_CF_ACCESS_CLIENT_SECRET", "")

	client := newTaskPaneSweepClient(t, time.Minute)
	expiry := client.jobDirExpiry()
	if !expiry.ArchiveUnconfirmed || expiry.RelayOwed == nil || expiry.Every != jobDirTTLEvery {
		t.Fatalf("node expiry ArchiveUnconfirmed=%t relay=%t every=%s", expiry.ArchiveUnconfirmed, expiry.RelayOwed != nil, expiry.Every)
	}
	// This client has no relay outbox; the relay gate has its own tests.
	expiry.RelayOwed = func(context.Context, string) (bool, error) { return false, nil }
	client.expireJobDirs(context.Background(), app, expiry)

	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the dir survived the pass that uploaded its report: %v", err)
	}
	sum := sha256.Sum256(report)
	key := "reports/j1/sha256/" + hex.EncodeToString(sum[:]) + ".md"
	mu.Lock()
	defer mu.Unlock()
	if len(docs) != 1 || docs[key]["body"] != string(report) {
		t.Fatalf("hk documents = %v, want only the report's bytes at %s", docs, key)
	}
}
