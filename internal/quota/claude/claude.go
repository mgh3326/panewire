// Package claude measures the claude pool's quota: a shareable location reads
// the OAuth usage API only (the CLI is run once only to refresh an expired
// login) and binds the reading to the token's profile account; a non-shareable
// location uses the same API with one `claude -p /usage` panel fallback and no
// account binding.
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
	identityLimit    = 32 << 20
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
	// ReadFile reads a credential file; nil is os.ReadFile.
	ReadFile func(string) ([]byte, error)
	// OpenFile opens the identity file for bounded streaming; nil uses os.Open.
	OpenFile func(string) (io.ReadCloser, error)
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

// Measure reads the claude quota. A shareable location uses the OAuth usage
// API as its only quota source; the CLI panel is never its reading. A
// non-shareable location keeps the local path: the API first, one CLI panel
// fallback if it fails, and an expired token refreshed by the CLI panel, with
// no account fingerprint or profile check.
func Measure(ctx context.Context, cfg Config) (quota.Observation, error) {
	loc := cfg.locations()
	oauth := cfg.oauth(ctx, loc)
	token := str(oauth["accessToken"])
	if token == "" {
		return quota.Observation{}, quota.Fail(quota.ErrKindCredentials, "credentials unavailable")
	}
	expired := cfg.tokenExpired(oauth)
	if loc.shareable {
		return measureShareable(ctx, cfg, loc, token, expired)
	}
	return measureLocal(ctx, cfg, loc, token, expired)
}

// measureShareable reads a shareable location. A live token goes to /usage
// once and any failure is returned intact, including its kind and Retry-After.
// An expired token runs the CLI once to refresh the login, then re-reads the
// credential location whatever the CLI outcome: a token still not live is
// token_expired, and a live one goes to /usage once. After a successful /usage
// the profile is read with the exact bearer that request used. A stored
// identity that is missing, unreadable or empty is account_unverified with no
// reading; account_mismatch is only two known identities that differ.
func measureShareable(ctx context.Context, cfg Config, loc locations, token string, expired bool) (quota.Observation, error) {
	usedToken := token
	if expired {
		// Only the claude CLI refreshes a short-lived login. Its outcome is
		// irrelevant to a shareable reading: its panel is never published, and
		// whether it refreshed the login is decided by re-reading the store.
		_, _ = cfg.fetchCLI(ctx)
		current, live := cfg.currentToken(ctx, loc)
		if !live {
			return quota.Observation{}, quota.Fail(quota.ErrKindTokenExpired, "token expired")
		}
		usedToken = current
	}
	observed, err := cfg.fetchAPI(ctx, usedToken)
	if err != nil {
		return quota.Observation{}, err
	}
	fp, err := cfg.verifyAccount(ctx, usedToken)
	if err != nil {
		return quota.Observation{}, err
	}
	identityFP, err := cfg.accountFP(loc.identity)
	if err != nil {
		return quota.Observation{}, err
	}
	if identityFP == "" {
		return quota.Observation{}, quota.Fail(quota.ErrKindAccountUnverified, "account not verified")
	}
	if fp != identityFP {
		return quota.Observation{}, quota.Fail(quota.ErrKindAccountMismatch, "measured account differs from the stored login")
	}
	observed.AccountFP = fp
	return observed, nil
}

// measureLocal reads a non-shareable location: the CLI panel may supply the
// reading when the API fails or when an expired login succeeds through the
// CLI. The reading keeps an empty account fingerprint and the profile is never
// read.
func measureLocal(ctx context.Context, cfg Config, loc locations, token string, expired bool) (quota.Observation, error) {
	if expired {
		cli, cliErr := cfg.fetchCLI(ctx)
		if cliErr != nil {
			current, live := cfg.currentToken(ctx, loc)
			if !live {
				return quota.Observation{}, quota.Fail(quota.ErrKindTokenExpired, "token expired")
			}
			return cfg.fetchAPI(ctx, current)
		}
		return cli, nil
	}
	observed, err := cfg.fetchAPI(ctx, token)
	if err != nil {
		cli, cliErr := cfg.fetchCLI(ctx)
		if cliErr != nil {
			return quota.Observation{}, err
		}
		return cli, nil
	}
	return observed, nil
}

// tokenExpired reports whether oauth stores a numeric expiry that has passed.
func (c Config) tokenExpired(oauth map[string]any) bool {
	expires, ok := finiteNumber(oauth["expiresAt"])
	return ok && expires < float64(c.now().UnixMilli())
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
	fp, _ := AccountFPWithError(cfg)
	return fp
}

// AccountFPWithError returns the stored account fingerprint and reports an
// existing but unreadable identity file as identity_unreadable.
func AccountFPWithError(cfg Config) (string, error) {
	loc := cfg.locations()
	if !loc.shareable {
		return "", nil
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

// readIdentityAccountFP extracts oauthAccount.accountUuid without loading the
// identity file. It consumes at most identityLimit+1 bytes and validates the
// complete JSON object so trailing data and later duplicate keys keep their
// historical meaning. Unknown values are skipped token by token, so one large
// value is never held whole. As with decodeObject, data after the first object
// is ignored; duplicate oauthAccount keys inside that object are last-wins.
func (c Config) readIdentityAccountFP(path string) (string, error) {
	var input io.ReadCloser
	var err error
	if c.OpenFile != nil {
		input, err = c.OpenFile(path)
	} else {
		input, err = os.Open(path)
	}
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", quota.Fail(quota.ErrKindIdentityUnreadable, "identity file is unreadable")
	}
	if input == nil {
		return "", quota.Fail(quota.ErrKindIdentityUnreadable, "identity file is unreadable")
	}
	defer input.Close()

	stream := &identityStream{reader: input}
	limited := &io.LimitedReader{R: stream, N: identityLimit + 1}
	decoder := json.NewDecoder(limited)
	decoder.UseNumber()
	var uuid string
	valid := false
	if first, tokenErr := decoder.Token(); tokenErr == nil {
		if first != json.Delim('{') {
			valid = skipIdentityValue(decoder, first) == nil
		} else {
			valid = true
			for decoder.More() {
				key, keyErr := decoder.Token()
				if keyErr != nil {
					valid = false
					break
				}
				name, ok := key.(string)
				if !ok {
					valid = false
					break
				}
				if name == "oauthAccount" {
					var value any
					if decoder.Decode(&value) != nil {
						valid = false
						break
					}
					uuid = str(object(value)["accountUuid"])
				} else {
					token, tokenErr := decoder.Token()
					if tokenErr != nil || skipIdentityValue(decoder, token) != nil {
						valid = false
						break
					}
				}
			}
			if valid {
				closing, tokenErr := decoder.Token()
				valid = tokenErr == nil && closing == json.Delim('}')
			}
		}
	}
	// Drain through the sentinel byte even after a syntax error so an oversized
	// file always receives the size-specific fixed error.
	_, _ = io.Copy(io.Discard, limited)
	if limited.N == 0 {
		return "", quota.Fail(quota.ErrKindIdentityUnreadable, "identity file exceeds 32 MiB")
	}
	if stream.err != nil {
		return "", quota.Fail(quota.ErrKindIdentityUnreadable, "identity file is unreadable")
	}
	if !valid {
		return "", quota.Fail(quota.ErrKindIdentityUnreadable, "identity file is not valid JSON")
	}
	return fingerprint(uuid), nil
}

func skipIdentityValue(decoder *json.Decoder, first json.Token) error {
	delim, ok := first.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '[':
		for decoder.More() {
			token, err := decoder.Token()
			if err != nil {
				return err
			}
			if err := skipIdentityValue(decoder, token); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil || closing != json.Delim(']') {
			return io.ErrUnexpectedEOF
		}
	case '{':
		for decoder.More() {
			if _, err := decoder.Token(); err != nil {
				return err
			}
			token, err := decoder.Token()
			if err != nil {
				return err
			}
			if err := skipIdentityValue(decoder, token); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil || closing != json.Delim('}') {
			return io.ErrUnexpectedEOF
		}
	default:
		return io.ErrUnexpectedEOF
	}
	return nil
}

type identityStream struct {
	reader io.Reader
	err    error
}

func (r *identityStream) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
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
