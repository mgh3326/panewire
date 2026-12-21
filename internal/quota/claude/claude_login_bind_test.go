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
	} {
		t.Run(name, func(t *testing.T) {
			server := newBindServer(t, profileReply)
			home := t.TempDir()
			writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
			cfg := bindConfig(t, home, server)
			o, err := Measure(t.Context(), cfg)
			if quota.KindOf(err) != quota.ErrKindAccountUnverified || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
				t.Fatalf("observation %+v err=%v, want account_unverified and no reading", o, err)
			}
		})
	}
}

// (e) A stalled profile request ends at its own deadline and fails
// account_unverified; the usage request that answered first is not under that
// deadline. The profile handler must have been entered and seen its request
// cancelled.
func TestMeasureProfileTimeoutAppliesToProfileOnly(t *testing.T) {
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(cancelled)
	})
	home := t.TempDir()
	writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
	cfg := bindConfig(t, home, server)
	// Usage gets a long deadline and answers at once; the short deadline
	// applies to the profile request only.
	long := &http.Client{Timeout: 5 * time.Second}
	short := &http.Client{Timeout: 50 * time.Millisecond}
	cfg.HTTP = doFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/profile" {
			return short.Do(r)
		}
		return long.Do(r)
	})
	o, err := Measure(t.Context(), cfg)
	if quota.KindOf(err) != quota.ErrKindAccountUnverified || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
		t.Fatalf("observation %+v err=%v, want account_unverified and no reading", o, err)
	}
	seen := server.seen()
	if len(seen) != 2 || seen[0].URL.Path != "/usage" || seen[1].URL.Path != "/profile" {
		t.Fatalf("requests = %v, want usage then profile", seen)
	}
	for _, ch := range []struct {
		name string
		ch   <-chan struct{}
	}{{"profile handler entered", entered}, {"profile request cancelled", cancelled}} {
		select {
		case <-ch.ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s was not observed", ch.name)
		}
	}
}

// A live shareable token's /usage failure is returned intact: the CLI never
// runs and the profile is never read.
func TestMeasureShareableAPIFailureNeverRunsCLI(t *testing.T) {
	server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("profile called after a failed usage request")
		w.WriteHeader(http.StatusInternalServerError)
	})
	server.usageReply = func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}
	home := t.TempDir()
	writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
	cfg := bindConfig(t, home, server)
	cliCalls := 0
	cfg.RunCLI = func(context.Context, string, string, string) (string, error) {
		cliCalls++
		return fixture(t, "claude_usage.txt"), nil
	}
	o, err := Measure(t.Context(), cfg)
	if quota.KindOf(err) != quota.ErrKindHTTP || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
		t.Fatalf("observation %+v err=%v, want http and no reading", o, err)
	}
	if cliCalls != 0 {
		t.Fatalf("CLI ran %d times on a shareable API failure, want 0", cliCalls)
	}
	if requests, profileCalls := server.counts(); requests != 1 || profileCalls != 0 {
		t.Fatalf("requests=%d profile=%d, want only one usage request", requests, profileCalls)
	}
}

// (a)(b) An expired shareable token runs the CLI once to refresh the login.
// The CLI panel is never the reading: whether the CLI prints a parseable panel
// or errors after refreshing, the credential location is re-read and both
// /usage and /profile use the refreshed bearer; the returned buckets are the
// API's.
func TestMeasureShareableExpiredTokenCLIRefreshUsesAPI(t *testing.T) {
	for name, cli := range map[string]func(*testing.T) (string, error){
		"panel printed": func(t *testing.T) (string, error) { return fixture(t, "claude_usage.txt"), nil },
		"cli error":     func(*testing.T) (string, error) { return "", errors.New("usage command failed") },
	} {
		t.Run(name, func(t *testing.T) {
			server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(profileResponse(testIdentityUUID)))
			})
			server.usageReply = func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(refreshUsageBody))
			}
			home := t.TempDir()
			writeTempLogin(t, home, secretToken, testNow.Add(-time.Hour), testIdentityUUID)
			cfg := bindConfig(t, home, server)
			cliCalls := 0
			cfg.RunCLI = func(context.Context, string, string, string) (string, error) {
				cliCalls++
				path := filepath.Join(home, ".claude", ".credentials.json")
				if err := os.WriteFile(path, []byte(credentialFile(refreshedToken, testNow.Add(time.Hour))), 0o600); err != nil {
					t.Fatal(err)
				}
				return cli(t)
			}
			o, err := Measure(t.Context(), cfg)
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if cliCalls != 1 || o.Source != quota.SourceUsageAPI || len(o.Buckets) != 2 || o.AccountFP != fingerprint(testIdentityUUID) {
				t.Fatalf("cli calls=%d observation=%+v, want the API reading with the identity", cliCalls, o)
			}
			if o.Buckets[0].Window != "5h" || o.Buckets[0].UsedPct == nil || *o.Buckets[0].UsedPct != 42 {
				t.Fatalf("5h bucket %+v, want the API's 42 not the panel's 6", o.Buckets[0])
			}
			requests := server.seen()
			if len(requests) != 2 || requests[0].URL.Path != "/usage" || requests[1].URL.Path != "/profile" {
				t.Fatalf("requests = %v, want usage then profile", requests)
			}
			for _, r := range requests {
				if got := r.Header.Get("Authorization"); got != "Bearer "+refreshedToken {
					t.Fatalf("%s bearer %q, want the refreshed token", r.URL.Path, got)
				}
			}
		})
	}
}

// (c) An expired shareable token whose credential stays expired after the CLI
// run is token_expired: /usage and /profile are never called and the panel is
// not returned.
func TestMeasureShareableExpiredTokenStillExpired(t *testing.T) {
	for name, refresh := range map[string]func(home string) error{
		"not refreshed": func(string) error { return nil },
		"still expired": func(home string) error {
			return os.WriteFile(filepath.Join(home, ".claude", ".credentials.json"), []byte(credentialFile(refreshedToken, testNow.Add(-time.Second))), 0o600)
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
				t.Error("profile called without a live token")
				w.WriteHeader(http.StatusInternalServerError)
			})
			server.usageReply = func(w http.ResponseWriter, r *http.Request) {
				t.Error("usage called without a live token")
				w.WriteHeader(http.StatusInternalServerError)
			}
			home := t.TempDir()
			writeTempLogin(t, home, secretToken, testNow.Add(-time.Hour), testIdentityUUID)
			cfg := bindConfig(t, home, server)
			cliCalls := 0
			cfg.RunCLI = func(context.Context, string, string, string) (string, error) {
				cliCalls++
				if err := refresh(home); err != nil {
					t.Fatal(err)
				}
				return fixture(t, "claude_usage.txt"), nil
			}
			o, err := Measure(t.Context(), cfg)
			if quota.KindOf(err) != quota.ErrKindTokenExpired || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
				t.Fatalf("observation %+v err=%v, want token_expired and no reading", o, err)
			}
			if cliCalls != 1 {
				t.Fatalf("CLI calls = %d, want 1", cliCalls)
			}
			if requests, profileCalls := server.counts(); requests != 0 || profileCalls != 0 {
				t.Fatalf("requests=%d profile=%d, want none", requests, profileCalls)
			}
		})
	}
}

// (f) A successful /usage whose stored identity is missing or names no account
// is account_unverified with an empty observation; only two known differing
// identities are account_mismatch.
func TestMeasureUnknownStoredIdentityIsUnverified(t *testing.T) {
	for name, identity := range map[string]func(home string) error{
		"missing identity file": func(home string) error {
			return os.Remove(filepath.Join(home, ".claude.json"))
		},
		"empty account fingerprint": func(home string) error {
			return os.WriteFile(filepath.Join(home, ".claude.json"), []byte(`{"oauthAccount":{}}`), 0o600)
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := newBindServer(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(profileResponse(testIdentityUUID)))
			})
			home := t.TempDir()
			writeTempLogin(t, home, secretToken, testNow.Add(time.Hour), testIdentityUUID)
			if err := identity(home); err != nil {
				t.Fatal(err)
			}
			cfg := bindConfig(t, home, server)
			o, err := Measure(t.Context(), cfg)
			if quota.KindOf(err) != quota.ErrKindAccountUnverified || o.Source != "" || len(o.Buckets) != 0 || o.AccountFP != "" {
				t.Fatalf("observation %+v err=%v, want account_unverified and an empty observation", o, err)
			}
			requests, profileCalls := server.counts()
			if requests != 2 || profileCalls != 1 {
				t.Fatalf("requests=%d profile=%d, want usage then one profile", requests, profileCalls)
			}
		})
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
