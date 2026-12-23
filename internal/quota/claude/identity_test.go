package claude

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"runtime"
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

// repeatReader emits chunk times times, for inputs too large to build as a
// string. chunk must be non-empty.
type repeatReader struct {
	chunk []byte
	times int64
	off   int
}

func (r *repeatReader) Read(p []byte) (int, error) {
	if len(p) == 0 || len(r.chunk) == 0 {
		return 0, nil
	}
	n := 0
	for n < len(p) && r.times > 0 {
		if r.off == len(r.chunk) {
			r.off = 0
			r.times--
			continue
		}
		m := copy(p[n:], r.chunk[r.off:])
		r.off += m
		n += m
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

// heapProbeCheckpoint is the read distance between forced collections.
const heapProbeCheckpoint = 1 << 20

// heapProbeReader forces a collection at fixed byte checkpoints and records
// the peak retained heap, so the bound measures what the consumer holds
// rather than floating garbage between automatic collections.
type heapProbeReader struct {
	reader io.Reader
	read   int64
	next   int64
	peak   uint64
}

func (r *heapProbeReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.read += int64(n)
	if r.read >= r.next || err == io.EOF {
		r.next = (r.read/heapProbeCheckpoint + 1) * heapProbeCheckpoint
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		if stats.HeapAlloc > r.peak {
			r.peak = stats.HeapAlloc
		}
	}
	return n, err
}

func (r *heapProbeReader) Close() error { return nil }

// The skipped object is about 20 MiB of small values with the account after
// it. The input is generated rather than stored, so the heap growth measured
// across the read is the skip's own: it must stay far below the object size.
func TestIdentityStreamSkipsLargeObjectWithoutHoldingIt(t *testing.T) {
	const pairs = 3_500_000 // `"a":0,` x pairs is about 20 MiB
	probe := &heapProbeReader{reader: io.MultiReader(
		strings.NewReader(`{"pad":{`),
		&repeatReader{chunk: []byte(`"a":0,`), times: pairs - 1},
		strings.NewReader(`"a":0},"oauthAccount":{"accountUuid":"`+testIdentityUUID+`"}}`),
	)}
	cfg := Config{
		Home: "/home/u", GOOS: "linux",
		LookupEnv: func(string) (string, bool) { return "", false },
		OpenFile:  func(string) (io.ReadCloser, error) { return probe, nil },
	}
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err := AccountFPWithError(cfg)
	if err != nil || got != fingerprint(testIdentityUUID) {
		t.Fatalf("fingerprint=%q err=%v", got, err)
	}
	if held := int64(probe.peak) - int64(before.HeapAlloc); held > 4<<20 {
		t.Fatalf("skip held %d live heap bytes for a ~20 MiB object", held)
	}
}

// An opener offering more than identityLimit must still produce the size
// error, and the read must stop at the limit plus the sentinel byte.
func TestIdentityStreamStopsReadingAtSizeLimit(t *testing.T) {
	source := io.MultiReader(
		strings.NewReader(`{"pad":"`),
		&repeatReader{chunk: bytes.Repeat([]byte("x"), 4096), times: 2*identityLimit/4096 + 1},
	)
	reader := &countedReadCloser{reader: source}
	cfg := Config{
		Home: "/home/u", GOOS: "linux",
		LookupEnv: func(string) (string, bool) { return "", false },
		OpenFile:  func(string) (io.ReadCloser, error) { return reader, nil },
	}
	_, err := AccountFPWithError(cfg)
	if quota.KindOf(err) != quota.ErrKindIdentityUnreadable || err.Error() != quota.ErrKindIdentityUnreadable+": identity file exceeds 32 MiB" {
		t.Fatalf("error=%v", err)
	}
	if reader.read > int64(identityLimit+1) {
		t.Fatalf("read %d bytes, limit+sentinel is %d", reader.read, identityLimit+1)
	}
}

// referenceIdentityFP is the reader this change replaces: the same walk, but
// each unknown value decoded whole into a json.RawMessage. The table test
// pins that the token-by-token skip accepts and refuses exactly the inputs
// the buffered skip did.
func referenceIdentityFP(body string) (string, bool) {
	decoder := json.NewDecoder(strings.NewReader(body))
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
					var skipped json.RawMessage
					if decoder.Decode(&skipped) != nil {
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
	if !valid {
		return "", false
	}
	return fingerprint(uuid), true
}

func TestIdentityReaderMatchesRawMessageReference(t *testing.T) {
	account := `"oauthAccount":{"accountUuid":"` + testIdentityUUID + `"}`
	for name, body := range map[string]string{
		"account only":                      `{` + account + `}`,
		"nested arrays and objects skipped": `{"pad":{"a":[1,{"b":"c"},[true,null]],"d":{"e":{}}},` + account + `}`,
		"escaped strings skipped":           `{"pad":"a\"b\\c\n\tA","other":{"x":"\u0041"}},` + account + `}`,
		"escaped account key":               `{"oauth\u0041ccount":{"accountUuid":"` + testIdentityUUID + `"}}`,
		"numbers skipped":                   `{"pad":[0,-1.5e3,1e999,-0.0,12],"n":1e-400},` + account + `}`,
		"duplicate oauthAccount last wins":  `{"oauthAccount":{"accountUuid":"first"},"pad":1,` + account + `}`,
		"nested fake account ignored":       `{"pad":{"oauthAccount":{"accountUuid":"fake"}},` + account + `}`,
		"syntax error inside skipped value": `{"pad":{"a":@},` + account + `}`,
		"cut off inside skipped value":      `{"pad":{"a":[1,2,"three`,
		"cut off inside string value":       `{"pad":"abc`,
		"cut off after skipped object":      `{"pad":{"a":1}`,
		"missing value":                     `{"pad"}`,
		"bad number":                        `{"pad":01,` + account + `}`,
		"NaN":                               `{"pad":NaN,` + account + `}`,
		"trailing data ignored":             `{` + account + `} {"unterminated`,
		"trailing complete value":           `{"pad":1} [2,3]`,
		"empty object":                      `{}`,
		"no object":                         `[]`,
		"top-level string":                  `"just a string"`,
		"top-level number":                  `42`,
		"top-level null":                    `null`,
		"empty":                             ``,
		"whitespace only":                   "  \n\t ",
		"account wrong type":                `{"oauthAccount":42}`,
		"account uuid wrong type":           `{"oauthAccount":{"accountUuid":42}}`,
		"account not object":                `{"oauthAccount":[1,2]}`,
		"duplicate keys inside skipped":     `{"pad":{"x":1,"x":2},` + account + `}`,
		"deep nesting skipped":              `{"pad":{"a":{"b":{"c":[[[{"d":1}]]]}},"e":[{}]},` + account + `}`,
		"nesting at depth limit":            `{"pad":` + strings.Repeat("[", 9999) + `1` + strings.Repeat("]", 9999) + `,` + account + `}`,
		"nesting past depth limit":          `{"pad":` + strings.Repeat("[", 10000) + `1` + strings.Repeat("]", 10000) + `,` + account + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			wantFP, wantOK := referenceIdentityFP(body)
			cfg, _ := identityConfigWith(body)
			got, err := AccountFPWithError(cfg)
			if wantOK {
				if err != nil || got != wantFP {
					t.Fatalf("accepted input fingerprint=%q err=%v, reference=%q", got, err, wantFP)
				}
				return
			}
			if err == nil || quota.KindOf(err) != quota.ErrKindIdentityUnreadable {
				t.Fatalf("refused input fingerprint=%q err=%v, reference refused", got, err)
			}
		})
	}
}
