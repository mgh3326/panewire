// Package claude measures the claude pool's quota the way pacelever does: the
// OAuth usage API first, one `claude -p /usage` fallback if that fails, the
// same buckets, the same error kinds and the same account fingerprint.
//
// The OAuth token is read into memory for the one request. It is never
// logged, written, placed in an error, or put on a command line.
package claude

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/quota"
)

const (
	// UsageEndpoint is the OAuth usage API.
	UsageEndpoint = "https://api.anthropic.com/api/oauth/usage"
	// ProfileEndpoint is the OAuth profile API naming the token's account.
	ProfileEndpoint  = "https://api.anthropic.com/api/oauth/profile"
	apiTimeout       = 20 * time.Second
	apiBodyLimit     = 2 << 20
	defaultRateWait  = 300 * time.Second
	credentialsLimit = 1 << 20
)

// Doer is the HTTP client the usage request goes through.
type Doer interface {
	Do(*http.Request) (*http.Response, error)
}

// Config is everything a measurement reads from its environment. The zero
// value measures this host's login with the real filesystem, keychain, claude
// binary and wall clock; tests replace the seams.
type Config struct {
	HTTP Doer // nil: 20 s timeout, redirects refused
	// Endpoint is the usage API URL; empty is UsageEndpoint.
	Endpoint string
	// ProfileEndpoint is the OAuth profile API URL; empty is ProfileEndpoint.
	ProfileEndpoint string
	// Now is the clock for token expiry and CLI reset dates; nil is the wall
	// clock.
	Now func() time.Time
	// Home is the home directory; empty is os.UserHomeDir.
	Home string
	// ConfigDir selects the account (CLAUDE_CONFIG_DIR); empty reads the
	// environment.
	ConfigDir string
	// LookupEnv reads the environment; nil is os.LookupEnv.
	LookupEnv func(string) (string, bool)
	// GOOS is the platform name; empty is runtime.GOOS. The keychain is read
	// only for "darwin".
	GOOS string
	// ReadFile reads a credential or identity file; nil is os.ReadFile.
	ReadFile func(string) ([]byte, error)
	// Keychain returns the item for a service name (`security
	// find-generic-password -s <service> -w`); nil runs `security`.
	Keychain func(ctx context.Context, service string) ([]byte, error)
	// Binary is the claude executable for the CLI fallback; empty is "claude".
	Binary string
	// CLITimeout bounds the fallback; zero is 15 s.
	CLITimeout time.Duration
	// RunCLI runs `claude -p /usage --allowed-tools ""` in dir and returns its
	// standard output; nil runs the real binary. configDir is the account
	// selector to pass through as CLAUDE_CONFIG_DIR, empty for none.
	RunCLI func(ctx context.Context, binary, dir, configDir string) (string, error)
}

func (c Config) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now().UTC()
}

// Measure reads the claude quota: the usage API, then one CLI fallback. The
// error is a *quota.Error whose kind names the first (API) failure when both
// fail, as pacelever reports it. A stored token past its expiry skips the API
// and goes to the CLI. If the CLI fails, the login is re-read: a token the CLI
// refreshed before it failed is measured once through the API, and only a
// token still expired then is token_expired.
func Measure(ctx context.Context, cfg Config) (quota.Observation, error) {
	loc := cfg.locations()
	oauth := cfg.oauth(ctx, loc)
	token := str(oauth["accessToken"])
	if token == "" {
		return quota.Observation{}, quota.Fail(quota.ErrKindCredentials, "credentials unavailable")
	}
	var observed quota.Observation
	var usedToken string
	var usedCLI bool
	if expires, ok := finiteNumber(oauth["expiresAt"]); ok && expires < float64(cfg.now().UnixMilli()) {
		// The stored access token is short-lived and only the claude CLI
		// refreshes it, so an expired one on an idle host is not a lost login.
		// Skip the API, which would refuse it, and let the CLI refresh and
		// measure.
		cli, cliErr := cfg.fetchCLI(ctx)
		if cliErr != nil {
			current, live := cfg.currentToken(ctx, loc)
			if !live {
				return quota.Observation{}, quota.Fail(quota.ErrKindTokenExpired, "token expired")
			}
			var err error
			observed, err = cfg.fetchAPI(ctx, current)
			if err != nil {
				return quota.Observation{}, err
			}
			usedToken = current
		} else {
			observed = cli
			usedCLI = true
			if loc.shareable {
				current, live := cfg.currentToken(ctx, loc)
				if !live {
					return quota.Observation{}, quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
				}
				usedToken = current
			}
		}
	} else {
		var err error
		observed, err = cfg.fetchAPI(ctx, token)
		if err != nil {
			cli, cliErr := cfg.fetchCLI(ctx)
			if cliErr != nil {
				return quota.Observation{}, err
			}
			observed = cli
			usedCLI = true
			if loc.shareable {
				current, live := cfg.currentToken(ctx, loc)
				if !live {
					return quota.Observation{}, quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
				}
				usedToken = current
			}
		} else {
			usedToken = token
		}
	}
	if loc.shareable {
		fp, err := cfg.verifyAccount(ctx, usedToken)
		if err != nil {
			return quota.Observation{}, err
		}
		if identityFP := cfg.accountFP(loc.identity); identityFP == "" || fp != identityFP {
			return quota.Observation{}, quota.Fail(quota.ErrKindAccountMismatch, "measured account differs from the stored login")
		}
		if usedCLI {
			// The CLI may take an API key, apiKeyHelper or env credential from
			// user, project, local, MDM, remote or policy-helper managed settings,
			// none of which can be ruled out from here. Its panel therefore cannot
			// be proven to belong to the stored login, so it is never shareable.
			return quota.Observation{}, quota.Fail(quota.ErrKindAccountUnverified, "CLI measurement cannot be bound to the stored login")
		}
		observed.AccountFP = fp
	}
	return observed, nil
}

// currentToken re-reads the login and returns its access token with true when
// that token has not expired, the same comparison Measure makes before the CLI.
// A missing token, or one still expired, returns false.
func (c Config) currentToken(ctx context.Context, loc locations) (string, bool) {
	oauth := c.oauth(ctx, loc)
	token := str(oauth["accessToken"])
	expires, ok := finiteNumber(oauth["expiresAt"])
	return token, token != "" && ok && expires >= float64(c.now().UnixMilli())
}

// AccountFP is this host's claude account fingerprint, "" when the login is
// not one an account may be shared from or has no recorded account.
func AccountFP(cfg Config) string {
	loc := cfg.locations()
	if !loc.shareable {
		return ""
	}
	return cfg.accountFP(loc.identity)
}

// fetchAPI is one usage API request. Every failure is a kind plus a fixed
// sentence; the response body and the token never reach an error.
func (c Config) fetchAPI(ctx context.Context, token string) (quota.Observation, error) {
	endpoint := c.Endpoint
	if endpoint == "" {
		endpoint = UsageEndpoint
	}
	request, err := c.oauthRequest(ctx, endpoint, token)
	if err != nil {
		return quota.Observation{}, quota.Fail(quota.ErrKindNetwork, "usage request failed")
	}
	response, err := c.client().Do(request)
	if err != nil {
		return quota.Observation{}, quota.Fail(quota.ErrKindNetwork, "usage request failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return quota.Observation{}, quota.StatusError(response.StatusCode, response.Header, c.now(), defaultRateWait)
	}
	var raw map[string]json.RawMessage
	body := json.NewDecoder(io.LimitReader(response.Body, apiBodyLimit))
	if body.Decode(&raw) != nil || body.Decode(&struct{}{}) != io.EOF {
		return quota.Observation{}, quota.Fail(quota.ErrKindParse, "invalid usage JSON")
	}
	observed := quota.Observation{Source: quota.SourceUsageAPI, Buckets: parseAPI(raw)}
	if !hasMeasuredBucket(observed.Buckets) {
		return quota.Observation{}, quota.Fail(quota.ErrKindParse, "usage response has no usable windows")
	}
	return observed, nil
}

// verifyAccount reads the OAuth profile with the token's own login and returns
// the account fingerprint from account.uuid. Every unreadable answer is
// account_unverified: unknown evidence may not be published as a shareable
// reading.
func (c Config) verifyAccount(ctx context.Context, token string) (string, error) {
	endpoint := c.ProfileEndpoint
	if endpoint == "" {
		endpoint = ProfileEndpoint
	}
	request, err := c.oauthRequest(ctx, endpoint, token)
	if err != nil {
		return "", quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
	}
	response, err := c.client().Do(request)
	if err != nil {
		return "", quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
	}
	var payload struct {
		Account struct {
			UUID string `json:"uuid"`
		} `json:"account"`
	}
	body := json.NewDecoder(io.LimitReader(response.Body, apiBodyLimit))
	if body.Decode(&payload) != nil || body.Decode(&struct{}{}) != io.EOF {
		return "", quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
	}
	fp := fingerprint(strings.TrimSpace(payload.Account.UUID))
	if fp == "" {
		return "", quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
	}
	return fp, nil
}

// client is the HTTP client both OAuth requests go through.
func (c Config) client() Doer {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: apiTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// oauthRequest is one bearer-authorized API GET with the contract headers.
func (c Config) oauthRequest(ctx context.Context, endpoint, token string) (*http.Request, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("anthropic-beta", "oauth-2025-04-20")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "panewire")
	return request, nil
}

// hasMeasuredBucket reports whether any window carries a valid utilisation. A
// response of null or out-of-range windows is a parse failure, so the CLI
// fallback still gets its one attempt.
func hasMeasuredBucket(buckets []quota.Bucket) bool {
	for _, b := range buckets {
		if b.UsedPct != nil {
			return true
		}
	}
	return false
}

// parseAPI reads the usage endpoint: the 5h and 7d account windows plus any
// per-model weekly limits.
func parseAPI(raw map[string]json.RawMessage) []quota.Bucket {
	var buckets []quota.Bucket
	for _, axis := range []struct{ key, window string }{{"five_hour", "5h"}, {"seven_day", "7d"}} {
		var w struct {
			Utilization *float64 `json:"utilization"`
			ResetsAt    string   `json:"resets_at"`
		}
		if json.Unmarshal(raw[axis.key], &w) == nil {
			buckets = append(buckets, accountBucket(axis.window, validated(w.Utilization), w.ResetsAt))
		}
	}
	var limits []struct {
		Utilization *float64 `json:"utilization"`
		ResetsAt    string   `json:"resets_at"`
		Scope       struct {
			Model struct {
				DisplayName string `json:"display_name"`
			} `json:"model"`
		} `json:"scope"`
	}
	_ = json.Unmarshal(raw["limits"], &limits)
	for _, w := range limits {
		if w.Scope.Model.DisplayName != "" {
			buckets = append(buckets, modelBucket(w.Scope.Model.DisplayName, "7d", validated(w.Utilization), w.ResetsAt))
		}
	}
	return buckets
}

func accountBucket(window string, used *float64, reset string) quota.Bucket {
	return quota.Bucket{Window: window, UsedPct: used, ResetsAt: reset, Scope: quota.Scope{Kind: quota.ScopeAccount}}
}

func modelBucket(name, window string, used *float64, reset string) quota.Bucket {
	return quota.Bucket{Window: window, UsedPct: used, ResetsAt: reset, Scope: quota.Scope{Kind: quota.ScopeModel, Name: name}}
}

func validated(p *float64) *float64 {
	if !quota.ValidPct(p) {
		return nil
	}
	return p
}

// readObject reads a JSON object file; anything unreadable is an empty object.
// Numbers stay json.Number so an expiry keeps its numeric meaning.
func (c Config) readObject(path string) map[string]any {
	read := c.ReadFile
	if read == nil {
		read = os.ReadFile
	}
	data, err := read(path)
	if err != nil || len(data) > credentialsLimit {
		return map[string]any{}
	}
	return decodeObject(data)
}

func decodeObject(data []byte) map[string]any {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()
	var out map[string]any
	if decoder.Decode(&out) != nil || out == nil {
		return map[string]any{}
	}
	return out
}

func object(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return map[string]any{}
}

func str(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

// finiteNumber accepts a decoded JSON number only.
func finiteNumber(value any) (float64, bool) {
	var n float64
	switch v := value.(type) {
	case float64:
		n = v
	case json.Number:
		var err error
		if n, err = v.Float64(); err != nil {
			return 0, false
		}
	case int64:
		n = float64(v)
	case int:
		n = float64(v)
	default:
		return 0, false
	}
	return n, !math.IsNaN(n) && !math.IsInf(n, 0)
}

func (c Config) home() string {
	if c.Home != "" {
		return c.Home
	}
	home, _ := os.UserHomeDir()
	return home
}

func (c Config) lookupEnv(name string) (string, bool) {
	if c.LookupEnv != nil {
		return c.LookupEnv(name)
	}
	return os.LookupEnv(name)
}
