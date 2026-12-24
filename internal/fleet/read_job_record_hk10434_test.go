package fleet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/hkcred"
)

// hk 10434: ReadJobRecord reads an hk job record by newHKClientWithin's rule
// (hkcred.Load; https anywhere; plain HTTP only on loopback and the tailnet;
// no redirect followed; no proxy over plain HTTP; hkCallTimeout per call), so
// a tailnet endpoint reads with no [quota] setting. The tailnet and TLS
// endpoints answer through an httptest server that a fake dialer reaches: no
// test opens a network connection to the address it names, and none reads the
// real credential file.

const readJobToken = "svc-panewire-token-10434"

// readJobRecordBody is the record the fake hk answers for the job.
const readJobRecordBody = `{"job_id":"job-10434","state":"completed","task_id":null}`

// readJobHits counts the requests a fake hk received and records the bearer.
type readJobHits struct {
	mu      sync.Mutex
	count   int
	bearers []string
}

func (h *readJobHits) record(r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.count++
	h.bearers = append(h.bearers, r.Header.Get("Authorization"))
}

func (h *readJobHits) bearerList() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.bearers)
}

func (h *readJobHits) total() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.count
}

// readJobServer answers GET /v1/jobs/job-10434 with the record and records
// each request. A plain or TLS server, its hits, and its close are returned.
func readJobServer(t *testing.T, secure bool) (*httptest.Server, *readJobHits) {
	t.Helper()
	hits := &readJobHits{}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.record(r)
		if r.URL.Path != "/v1/jobs/job-10434" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, readJobRecordBody)
	})
	var server *httptest.Server
	if secure {
		server = httptest.NewTLSServer(handler)
	} else {
		server = httptest.NewServer(handler)
	}
	t.Cleanup(server.Close)
	return server, hits
}

// writeReadJobCred writes the svc-panewire credential file for endpoint under
// a private HOME, after isolateSvcCred has cleared the hk environment.
func writeReadJobCred(t *testing.T, endpoint string) {
	t.Helper()
	home := isolateSvcCred(t)
	writeSvcCredFile(t, filepath.Join(home, ".config", "panewire", "hk-svc.env"),
		"HANDOFFKEEP_URL="+endpoint+"\nHANDOFFKEEP_TOKEN_SVC_PANEWIRE="+readJobToken+"\n", 0o600)
}

// dialLog records every address http.DefaultTransport was asked to dial.
type dialLog struct {
	mu    sync.Mutex
	addrs []string
}

func (d *dialLog) record(addr string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.addrs = append(d.addrs, addr)
}

func (d *dialLog) dialed() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.addrs)
}

// routeDefaultTransport replaces http.DefaultTransport for the test with a
// *http.Transport (the plain-HTTP branch clones it, so it must be one) whose
// every dial lands on target, whatever address the client asked for. The
// address asked for is recorded. proxy and roots set the transport's proxy
// function and the TLS roots a TLS endpoint is verified against.
func routeDefaultTransport(t *testing.T, target string, proxy func(*http.Request) (*url.URL, error), roots *x509.CertPool) *dialLog {
	t.Helper()
	log := &dialLog{}
	previous := http.DefaultTransport
	http.DefaultTransport = &http.Transport{
		Proxy: proxy,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			log.record(addr)
			var d net.Dialer
			return d.DialContext(ctx, network, target)
		},
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
	}
	t.Cleanup(func() { http.DefaultTransport = previous })
	return log
}

const readJobTailnetEndpoint = "http://100.64.1.2:8080"

// The read succeeds over plain HTTP to a tailnet host with no [quota] setting
// and no hosts.toml: the endpoint and bearer come from the credential file.
func TestReadJobRecordReadsPlainTailnetEndpoint(t *testing.T) {
	server, hits := readJobServer(t, false)
	log := routeDefaultTransport(t, server.Listener.Addr().String(), nil, nil)
	writeReadJobCred(t, readJobTailnetEndpoint)

	rec, err := ReadJobRecord(t.Context(), "job-10434")
	if err != nil {
		t.Fatalf("ReadJobRecord over a tailnet endpoint: %v", err)
	}
	if rec["state"] != "completed" || rec["job_id"] != "job-10434" {
		t.Fatalf("record = %v", rec)
	}
	if got := hits.bearerList(); len(got) != 1 || got[0] != "Bearer "+readJobToken {
		t.Fatalf("bearers = %q, want the svc token once", got)
	}
	if got := log.dialed(); !slices.Equal(got, []string{"100.64.1.2:8080"}) {
		t.Fatalf("dialed = %q, want the tailnet endpoint only", got)
	}
}

// https and loopback HTTP read the record as they always did.
func TestReadJobRecordReadsHTTPSAndLoopback(t *testing.T) {
	t.Run("https", func(t *testing.T) {
		server, hits := readJobServer(t, true)
		roots := x509.NewCertPool()
		roots.AddCert(server.Certificate())
		routeDefaultTransport(t, server.Listener.Addr().String(), nil, roots)
		writeReadJobCred(t, "https://example.com")

		if _, err := ReadJobRecord(t.Context(), "job-10434"); err != nil {
			t.Fatalf("ReadJobRecord over https: %v", err)
		}
		if hits.total() != 1 {
			t.Fatalf("https requests = %d, want 1", hits.total())
		}
	})
	t.Run("loopback", func(t *testing.T) {
		server, hits := readJobServer(t, false)
		writeReadJobCred(t, server.URL)

		if _, err := ReadJobRecord(t.Context(), "job-10434"); err != nil {
			t.Fatalf("ReadJobRecord over loopback http: %v", err)
		}
		if hits.total() != 1 {
			t.Fatalf("loopback requests = %d, want 1", hits.total())
		}
	})
}

// Plain HTTP to a host that is neither loopback nor the tailnet is refused
// before any request: the fake transport sees no dial and the server no hit.
func TestReadJobRecordRefusesPlainHTTPOffTailnet(t *testing.T) {
	const endpoint = "http://hk.example.com"
	server, hits := readJobServer(t, false)
	log := routeDefaultTransport(t, server.Listener.Addr().String(), nil, nil)
	writeReadJobCred(t, endpoint)

	_, err := ReadJobRecord(t.Context(), "job-10434")
	if err == nil {
		t.Fatal("ReadJobRecord over plain HTTP off the tailnet succeeded")
	}
	if got := log.dialed(); len(got) != 0 {
		t.Fatalf("refused endpoint dialed %q", got)
	}
	if hits.total() != 0 {
		t.Fatalf("refused endpoint reached the server %d times", hits.total())
	}
	if strings.Contains(err.Error(), "hk.example.com") || strings.Contains(err.Error(), readJobToken) {
		t.Fatalf("refusal names the endpoint or the token: %v", err)
	}
}

// Over plain HTTP the request goes to the endpoint, never to a proxy the
// environment or the transport names.
func TestReadJobRecordPlainHTTPIgnoresProxy(t *testing.T) {
	server, hits := readJobServer(t, false)
	proxy := func(*http.Request) (*url.URL, error) { return url.Parse("http://198.51.100.9:3128") }
	log := routeDefaultTransport(t, server.Listener.Addr().String(), proxy, nil)
	writeReadJobCred(t, readJobTailnetEndpoint)

	if _, err := ReadJobRecord(t.Context(), "job-10434"); err != nil {
		t.Fatalf("ReadJobRecord with a proxy set: %v", err)
	}
	if got := log.dialed(); !slices.Equal(got, []string{"100.64.1.2:8080"}) {
		t.Fatalf("dialed = %q, want the endpoint and never the proxy", got)
	}
	if hits.total() != 1 {
		t.Fatalf("requests = %d, want 1", hits.total())
	}
}

// Each failed answer keeps hkJobs.Get's error and HKReadErrorKind names it.
func TestReadJobRecordAnswersKeepTheirErrorsAndKinds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		location string
		want     string
		check    func(t *testing.T, err error)
	}{
		{name: "not found", status: http.StatusNotFound, want: "not_found", check: func(t *testing.T, err error) {
			if !errors.Is(err, errJobNotFound) {
				t.Fatalf("404 = %v, want errJobNotFound", err)
			}
		}},
		{name: "server error", status: http.StatusInternalServerError, want: "http_500", check: func(t *testing.T, err error) {
			var be *BackendError
			if !errors.As(err, &be) || be.Status != http.StatusInternalServerError {
				t.Fatalf("500 = %v, want BackendError status 500", err)
			}
		}},
		{name: "redirect not followed", status: http.StatusFound, location: "/elsewhere", want: "http_302", check: func(t *testing.T, err error) {
			var be *BackendError
			if !errors.As(err, &be) || be.Status != http.StatusFound {
				t.Fatalf("302 = %v, want BackendError status 302", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits := &readJobHits{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.record(r)
				if tc.location != "" {
					w.Header().Set("Location", tc.location)
				}
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(server.Close)
			writeReadJobCred(t, server.URL)

			_, err := ReadJobRecord(t.Context(), "job-10434")
			if err == nil {
				t.Fatalf("status %d read succeeded", tc.status)
			}
			tc.check(t, err)
			if got := HKReadErrorKind(err); got != tc.want {
				t.Fatalf("HKReadErrorKind = %q, want %q", got, tc.want)
			}
			if hits.total() != 1 {
				t.Fatalf("requests = %d, want 1 (a redirect is not followed)", hits.total())
			}
		})
	}
}

// A call that outlives hkCallTimeout reads as a timeout with the request
// timeout's text.
func TestReadJobRecordTimeoutIsAHKTimeout(t *testing.T) {
	previous := hkCallTimeout
	hkCallTimeout = 50 * time.Millisecond
	t.Cleanup(func() { hkCallTimeout = previous })

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	// Registered after the server's close, so it runs first and the handler
	// returns before the server waits on it.
	t.Cleanup(func() { close(release) })
	writeReadJobCred(t, server.URL)

	_, err := ReadJobRecord(t.Context(), "job-10434")
	if err == nil {
		t.Fatal("a call past hkCallTimeout succeeded")
	}
	if got := HKReadErrorKind(err); got != "timeout" {
		t.Fatalf("HKReadErrorKind = %q, want timeout (err %v)", got, err)
	}
	if want := fmt.Sprintf("handoffkeep request timed out after %s", hkCallTimeout); err.Error() != want {
		t.Fatalf("timeout text = %q, want %q", err.Error(), want)
	}
}

// A read refused before any request is config, found by type: a missing
// credential file, a refused endpoint, and an endpoint that is not a plain URL.
func TestReadJobRecordRefusalsAreConfig(t *testing.T) {
	t.Run("missing credential file", func(t *testing.T) {
		isolateSvcCred(t)
		_, err := ReadJobRecord(t.Context(), "job-10434")
		var unconfigured *hkcred.UnconfiguredError
		if !errors.As(err, &unconfigured) || !unconfigured.Absent {
			t.Fatalf("missing file = %v, want an absent *hkcred.UnconfiguredError", err)
		}
		if got := HKReadErrorKind(err); got != "config" {
			t.Fatalf("HKReadErrorKind = %q, want config", got)
		}
	})
	for _, endpoint := range []string{"http://hk.example.com", "https://user@hk.example.com", "ftp://hk.example.com"} {
		t.Run("refused "+endpoint, func(t *testing.T) {
			writeReadJobCred(t, endpoint)
			_, err := ReadJobRecord(t.Context(), "job-10434")
			if err == nil {
				t.Fatal("a refused endpoint read succeeded")
			}
			if got := HKReadErrorKind(err); got != "config" {
				t.Fatalf("HKReadErrorKind = %q, want config (err %v)", got, err)
			}
			if strings.Contains(err.Error(), "hk.example.com") || strings.Contains(err.Error(), readJobToken) {
				t.Fatalf("refusal names the endpoint or the token: %v", err)
			}
		})
	}
}
