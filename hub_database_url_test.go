package panewire

import (
	"bytes"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// MySQL is the one database a URL may name. Every other value, the removed
// PostgreSQL schemes included, is refused before a connection is made, without
// any part of it in the message, and is never answered with the SQLite store.
func TestHubDatabaseURLRefusesEveryOtherValue(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	address := listener.Addr().String()
	auth := filepath.Join(t.TempDir(), "auth.env")
	if err := os.WriteFile(auth, []byte("HUB_TOKEN_operator=op\n"), 0600); err != nil {
		t.Fatal(err)
	}
	// A SQLite store with a checkpoint that pin-stop could pin.
	existing := filepath.Join(t.TempDir(), "inbox.sqlite3")
	deployStopHub(t, HubServerConfig{InboxStorePath: existing})

	for name, value := range map[string]string{
		"postgres":    "postgres://pwsecretuser:pwsecretpass@" + address + "/pwsecretdb",
		"postgresql":  "postgresql://pwsecretuser:pwsecretpass@" + address + "/pwsecretdb",
		"http":        "http://pwsecretuser:pwsecretpass@" + address + "/pwsecretdb",
		"a bare word": "pwsecretword",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "inbox.sqlite3")
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			unechoed := func(what, text string) {
				t.Helper()
				for _, part := range []string{"pwsecret", address, "127.0.0.1", "://"} {
					if strings.Contains(text, part) {
						t.Errorf("%s %q holds %q of the value", what, text, part)
					}
				}
			}

			h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": "op"}, InboxStorePath: path, InboxDatabaseURL: value, Logger: logger})
			if err == nil {
				_ = h.Close()
				t.Fatal("the hub started")
			}
			if !errors.Is(err, errHubDatabaseURL) || err.Error() != "hub database URL is invalid" {
				t.Errorf("hub error = %v, want the invalid URL refusal", err)
			}

			t.Setenv(hubDatabaseURLEnv, value)
			_, _, _, err = newHubServerForCLI([]string{"--hub-auth", auth, "--inbox-store", path}, logger)
			if !errors.Is(err, errHubDatabaseURL) {
				t.Errorf("hub CLI error = %v, want the invalid URL refusal", err)
			} else {
				unechoed("hub CLI error", err.Error())
			}
			unechoed("hub log", logs.String())

			var stderr bytes.Buffer
			for _, store := range []string{path, existing} {
				stderr.Reset()
				if rc := runHubPinStopCLI([]string{"--operation", deployTestOperation, "--inbox-store", store}, &stderr); rc != ExitFailure {
					t.Errorf("pin-stop exit = %d, want a failure", rc)
				}
				unechoed("pin-stop output", stderr.String())
			}

			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Errorf("a file was made beside the SQLite path: %v, %v", entries, err)
			}
		})
	}

	// A connection made above would be waiting to be accepted.
	if err := listener.(*net.TCPListener).SetDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if conn, err := listener.Accept(); err == nil {
		_ = conn.Close()
		t.Error("a refused value was connected to")
	}
	// The existing SQLite store was not used in a refused value's place.
	s, err := openLaneInboxStore(existing)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if _, err := s.readDeployCheckpoint(t.Context(), s.db, deployTestOperation); !errors.Is(err, errHubDeployCheckpoint) {
		t.Errorf("checkpoint of the SQLite store = %v, want it still unpinned", err)
	}
}
