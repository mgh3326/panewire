package claude

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/mgh3326/panewire/internal/quota"
)

type countedReadCloser struct {
	reader io.Reader
	read   int64
}

func (r *countedReadCloser) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.read += int64(n)
	return n, err
}

func (r *countedReadCloser) Close() error { return nil }

type brokenIdentityReader struct{}

func (brokenIdentityReader) Read([]byte) (int, error) { return 0, errors.New("private read detail") }

func identityConfigWith(content string) (Config, *countedReadCloser) {
	reader := &countedReadCloser{reader: strings.NewReader(content)}
	cfg := Config{
		Home: "/home/u", GOOS: "linux",
		LookupEnv: func(string) (string, bool) { return "", false },
		OpenFile:  func(string) (io.ReadCloser, error) { return reader, nil },
	}
	return cfg, reader
}

func TestIdentityStreamReadsLargeFilesAroundAccount(t *testing.T) {
	for _, size := range []int{2 << 20, 20 << 20} {
		for _, accountFirst := range []bool{false, true} {
			t.Run(itoa(int64(size))+"/account_first="+itoa(boolInt(accountFirst)), func(t *testing.T) {
				padding := strings.Repeat("x", size)
				account := `"oauthAccount":{"accountUuid":"` + testIdentityUUID + `"}`
				body := `{"padding":"` + padding + `",` + account + `}`
				if accountFirst {
					body = `{` + account + `,"padding":"` + padding + `"}`
				}
				cfg, reader := identityConfigWith(body)
				got, err := AccountFPWithError(cfg)
				if err != nil || got != fingerprint(testIdentityUUID) {
					t.Fatalf("fingerprint=%q err=%v", got, err)
				}
				if reader.read > int64(identityLimit+1) {
					t.Fatalf("read %d bytes, limit+sentinel is %d", reader.read, identityLimit+1)
				}
			})
		}
	}
}

func boolInt(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

func TestIdentityUnreadableErrorsAreFixed(t *testing.T) {
	for _, tt := range []struct {
		name    string
		openErr error
		body    string
		message string
	}{
		{"oversized", nil, `{"padding":"` + strings.Repeat("x", identityLimit) + `"}`, "identity file exceeds 32 MiB"},
		{"unreadable", errors.New("private path detail"), "", "identity file is unreadable"},
		{"read failure", nil, "", "identity file is unreadable"},
		{"invalid", nil, `{"oauthAccount":`, "identity file is not valid JSON"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig(t, doFunc(func(*http.Request) (*http.Response, error) {
				return respond(http.StatusOK, refreshUsageBody, nil), nil
			}))
			cfg.OpenFile = func(string) (io.ReadCloser, error) {
				if tt.openErr != nil {
					return nil, tt.openErr
				}
				if tt.name == "read failure" {
					return io.NopCloser(brokenIdentityReader{}), nil
				}
				return io.NopCloser(strings.NewReader(tt.body)), nil
			}
			observed, err := Measure(t.Context(), cfg)
			if quota.KindOf(err) != quota.ErrKindIdentityUnreadable || err.Error() != quota.ErrKindIdentityUnreadable+": "+tt.message || observed.Source != "" {
				t.Fatalf("observation=%+v error=%v", observed, err)
			}
			if (tt.body != "" && strings.Contains(err.Error(), tt.body)) || strings.Contains(err.Error(), "/home/u") {
				t.Fatal("identity contents or path reached the error")
			}
		})
	}
}

func TestIdentityAccountFPMatchesLegacySmallFiles(t *testing.T) {
	for name, tt := range map[string]struct {
		body   string
		wantFP string
	}{
		"no object":           {`[]`, ""},
		"nested only":         {`{"other":{"oauthAccount":{"accountUuid":"` + testIdentityUUID + `"}}}`, ""},
		"wrong types":         {`{"oauthAccount":{"accountUuid":42}}`, ""},
		"duplicate last wins": {`{"oauthAccount":{"accountUuid":"first"},"oauthAccount":{"accountUuid":"` + testIdentityUUID + `"}}`, fingerprint(testIdentityUUID)},
		"trailing data":       {`{"oauthAccount":{"accountUuid":"` + testIdentityUUID + `"}} {}`, fingerprint(testIdentityUUID)},
	} {
		t.Run(name, func(t *testing.T) {
			old := fingerprint(str(object(decodeObject([]byte(tt.body))["oauthAccount"])["accountUuid"]))
			cfg, _ := identityConfigWith(tt.body)
			got, err := AccountFPWithError(cfg)
			if err != nil || got != old || got != tt.wantFP {
				t.Fatalf("new fingerprint=%q old fingerprint=%q error=%v", got, old, err)
			}
		})
	}
}

func TestIdentityMissingOrAccountlessStaysUnknown(t *testing.T) {
	for name, open := range map[string]func(string) (io.ReadCloser, error){
		"missing": func(string) (io.ReadCloser, error) { return nil, os.ErrNotExist },
		"without account": func(string) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(`{"other":true}`)), nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{Home: "/home/u", OpenFile: open}
			fp, err := AccountFPWithError(cfg)
			if fp != "" || err != nil {
				t.Fatalf("fingerprint=%q err=%v", fp, err)
			}
		})
	}
}

func TestCredentialFileStillHasOneMiBLimit(t *testing.T) {
	cfg := testConfig(t, nil)
	cfg.ReadFile = func(path string) ([]byte, error) {
		if strings.HasSuffix(path, ".credentials.json") {
			return bytes.Repeat([]byte{'x'}, credentialsLimit+1), nil
		}
		return nil, os.ErrNotExist
	}
	if _, err := Measure(t.Context(), cfg); quota.KindOf(err) != quota.ErrKindCredentials {
		t.Fatalf("credential error=%v, want credentials", err)
	}
}

func TestIdentityStreamDoesNotLoadFileInOneRead(t *testing.T) {
	data := append([]byte(`{"padding":"`), bytes.Repeat([]byte{'x'}, 2<<20)...)
	data = append(data, []byte(`","oauthAccount":{"accountUuid":"`+testIdentityUUID+`"}}`)...)
	calls := 0
	cfg := Config{Home: "/home/u", OpenFile: func(string) (io.ReadCloser, error) {
		calls++
		return io.NopCloser(bytes.NewReader(data)), nil
	}}
	if fp, err := AccountFPWithError(cfg); err != nil || fp != fingerprint(testIdentityUUID) || calls != 1 {
		t.Fatalf("fingerprint=%q err=%v opener calls=%d", fp, err, calls)
	}
}
