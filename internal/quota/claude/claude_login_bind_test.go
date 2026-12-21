package claude

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quota"
)

const otherIdentityUUID = "00000000-0000-4000-8000-000000000002"

// bindServer serves the usage and profile endpoints of one fake OAuth API.
type bindServer struct {
	t   *testing.T
	srv *httptest.Server

	mu           sync.Mutex
	usageReply   func(http.ResponseWriter, *http.Request)
	profileReply func(http.ResponseWriter, *http.Request)
	requests     []*http.Request
	profileCalls int
}

func newBindServer(t *testing.T, profileReply func(http.ResponseWriter, *http.Request)) *bindServer {
	t.Helper()
	b := &bindServer{t: t, profileReply: profileReply}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		b.requests = append(b.requests, r.Clone(r.Context()))
		profile := r.URL.Path == "/profile"
		if profile {
			b.profileCalls++
		}
		profileReply := b.profileReply
		usageReply := b.usageReply
		b.mu.Unlock()
		switch {
		case profile:
			profileReply(w, r)
		case usageReply != nil:
			usageReply(w, r)
		default:
			_, _ = w.Write([]byte(`{"five_hour":{"utilization":12}}`))
		}
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *bindServer) counts() (requests int, profile int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.requests), b.profileCalls
}

func (b *bindServer) seen() []*http.Request {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]*http.Request(nil), b.requests...)
}

func writeTempLogin(t *testing.T, home, token string, expires time.Time, identityUUID string) {
	t.Helper()
	dir := filepath.Join(home, ".claude")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".credentials.json"), []byte(credentialFile(token, expires)), 0o600); err != nil {
		t.Fatal(err)
	}
	identity := `{"oauthAccount":{"accountUuid":"` + identityUUID + `"}}`
	if err := os.WriteFile(filepath.Join(home, ".claude.json"), []byte(identity), 0o600); err != nil {
		t.Fatal(err)
	}
}

func bindConfig(t *testing.T, home string, server *bindServer) Config {
	t.Helper()
	return Config{
		Now:             func() time.Time { return testNow },
		Home:            home,
		LookupEnv:       func(string) (string, bool) { return "", false },
		GOOS:            "linux",
		Endpoint:        server.srv.URL + "/usage",
		ProfileEndpoint: server.srv.URL + "/profile",
	}
}

// (a) The token's profile account equals the identity file: the reading is
// returned with that fingerprint, and both requests carry the token and
// contract headers.
func TestMeasureReadsAccountFromTokenProfile(t *testing.T) {
	server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(profileResponse(testIdentityUUID)))
	})
	home := t.TempDir()
	writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
	cfg := bindConfig(t, home, server)

	o, err := Measure(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if o.AccountFP != fingerprint(testIdentityUUID) || o.AccountFP != AccountFP(cfg) || len(o.Buckets) == 0 {
		t.Fatalf("observation %+v, identity %q", o, AccountFP(cfg))
	}
	requests, profileCalls := server.counts()
	if requests != 2 || profileCalls != 1 {
		t.Fatalf("requests=%d profile=%d, want one usage and one profile", requests, profileCalls)
	}
	for _, r := range server.seen() {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer "+secretToken {
			t.Fatalf("request %s auth %q", r.Method, r.Header.Get("Authorization"))
		}
		if r.Header.Get("anthropic-beta") != "oauth-2025-04-20" || r.Header.Get("Accept") != "application/json" || r.Header.Get("User-Agent") != "panewire" {
			t.Fatalf("headers %v", r.Header)
		}
	}
}

// (b) The token's profile names another login: Measure refuses with
// account_mismatch and returns no reading.
func TestMeasureRefusesTokenOfAnotherLogin(t *testing.T) {
	server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(profileResponse(otherIdentityUUID)))
	})
	home := t.TempDir()
	writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)

	o, err := Measure(t.Context(), bindConfig(t, home, server))
	if quota.KindOf(err) != quota.ErrKindAccountMismatch || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
		t.Fatalf("observation %+v err=%v, want account_mismatch and no reading", o, err)
	}
	if _, profileCalls := server.counts(); profileCalls != 1 {
		t.Fatalf("profile calls = %d, want 1", profileCalls)
	}
}

// (c) An unreadable profile (HTTP error, timeout, malformed body, empty uuid)
// is account_unverified, and nothing is returned.
func TestMeasureUnverifiedProfileFailsClosed(t *testing.T) {
	for name, profileReply := range map[string]func(http.ResponseWriter, *http.Request){
		"500": func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{}`))
		},
		"malformed": func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"account":`))
		},
		"empty uuid": func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(profileResponse("")))
		},
		"timeout": func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
				t.Errorf("profile request was not cancelled")
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := newBindServer(t, profileReply)
			home := t.TempDir()
			writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
			cfg := bindConfig(t, home, server)
			if name == "timeout" {
				cfg.HTTP = &http.Client{Timeout: 50 * time.Millisecond}
			}
			o, err := Measure(t.Context(), cfg)
			if quota.KindOf(err) != quota.ErrKindAccountUnverified || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
				t.Fatalf("observation %+v err=%v, want account_unverified and no reading", o, err)
			}
		})
	}
}

// (d) The CLI path checks the live token's profile too: a live token whose
// profile names another login is refused; with no live token the CLI reading
// is not published as shareable.
func TestMeasureCLIReadingRequiresLiveTokenProfile(t *testing.T) {
	t.Run("mismatch refused", func(t *testing.T) {
		server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(profileResponse(otherIdentityUUID)))
		})
		server.usageReply = func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}
		home := t.TempDir()
		writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
		cfg := bindConfig(t, home, server)
		cfg.RunCLI = func(context.Context, string, string, string) (string, error) {
			return fixture(t, "claude_usage.txt"), nil
		}
		o, err := Measure(t.Context(), cfg)
		if quota.KindOf(err) != quota.ErrKindAccountMismatch || o.Source != "" || len(o.Buckets) != 0 {
			t.Fatalf("observation %+v err=%v, want account_mismatch and no reading", o, err)
		}
		requests := server.seen()
		if len(requests) != 2 || requests[1].URL.Path != "/profile" || requests[1].Header.Get("Authorization") != "Bearer "+secretToken {
			t.Fatalf("profile request missing or wrong token: %d requests", len(requests))
		}
	})

	t.Run("no live token", func(t *testing.T) {
		server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(profileResponse(testIdentityUUID)))
		})
		home := t.TempDir()
		writeTempLogin(t, home, secretToken, testNow.Add(-time.Hour), testIdentityUUID)
		cfg := bindConfig(t, home, server)
		cfg.RunCLI = func(context.Context, string, string, string) (string, error) {
			return fixture(t, "claude_usage.txt"), nil
		}
		o, err := Measure(t.Context(), cfg)
		if quota.KindOf(err) != quota.ErrKindAccountUnverified || o.Source != "" || len(o.Buckets) != 0 {
			t.Fatalf("observation %+v err=%v, want account_unverified and no reading", o, err)
		}
		if _, profileCalls := server.counts(); profileCalls != 0 {
			t.Fatalf("profile called %d times without a live token", profileCalls)
		}
	})
}

// A CLI-sourced reading whose profile matches the stored identity still fails
// closed: managed settings can give the CLI another credential, so its panel
// cannot be proven to belong to the stored login.
func TestMeasureCLIReadingIsNeverShareable(t *testing.T) {
	server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(profileResponse(testIdentityUUID)))
	})
	server.usageReply = func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}
	home := t.TempDir()
	writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
	cfg := bindConfig(t, home, server)
	cfg.RunCLI = func(context.Context, string, string, string) (string, error) {
		return fixture(t, "claude_usage.txt"), nil
	}
	o, err := Measure(t.Context(), cfg)
	if quota.KindOf(err) != quota.ErrKindAccountUnverified || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
		t.Fatalf("observation %+v err=%v, want account_unverified and no reading", o, err)
	}
}

// (e) A non-shareable location never calls the profile endpoint.
func TestMeasureNonShareableNeverReadsProfile(t *testing.T) {
	server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("profile called for a non-shareable login")
		_, _ = w.Write([]byte(profileResponse(testIdentityUUID)))
	})
	home := t.TempDir()
	cfgDir := filepath.Join(home, "cfg")
	secureDir := filepath.Join(home, "vault")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(secureDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secureDir, ".credentials.json"), []byte(credentialFile(secretToken, testNow.Add(time.Hour))), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, ".claude.json"), []byte(`{"oauthAccount":{"accountUuid":"`+testIdentityUUID+`"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Now:       func() time.Time { return testNow },
		Home:      home,
		ConfigDir: cfgDir,
		LookupEnv: func(name string) (string, bool) {
			switch name {
			case "CLAUDE_CONFIG_DIR":
				return cfgDir, true
			case "CLAUDE_SECURESTORAGE_CONFIG_DIR":
				return secureDir, true
			}
			return "", false
		},
		GOOS:            "linux",
		Endpoint:        server.srv.URL + "/usage",
		ProfileEndpoint: server.srv.URL + "/profile",
	}

	o, err := Measure(t.Context(), cfg)
	if err != nil || len(o.Buckets) == 0 || o.AccountFP != "" {
		t.Fatalf("observation %+v err=%v", o, err)
	}
	if _, profileCalls := server.counts(); profileCalls != 0 {
		t.Fatalf("profile calls = %d, want 0", profileCalls)
	}
	if requests, _ := server.counts(); requests != 1 {
		t.Fatalf("requests = %d, want only the usage request", requests)
	}
}

// The CLI error keeps its safe message when profile is unreachable.
func TestMeasureProfileErrorNeverLeaksToken(t *testing.T) {
	server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	})
	home := t.TempDir()
	writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
	cfg := bindConfig(t, home, server)
	cfg.HTTP = doFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/profile") {
			return nil, errors.New("dial failed " + secretToken)
		}
		return respond(200, `{"five_hour":{"utilization":1}}`, nil), nil
	})
	_, err := Measure(t.Context(), cfg)
	if quota.KindOf(err) != quota.ErrKindAccountUnverified || strings.Contains(err.Error(), secretToken) {
		t.Fatalf("err = %v", err)
	}
}
