package panewire

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// nodeLanesFixtureToken is a stand-in bearer token. The failure text must
// never carry it, so each case checks that it is absent.
const nodeLanesFixtureToken = "fixture-token-8662"

// nodeLanesFixtureBody is response bytes a failing endpoint returns. The
// failure text must never carry it either.
const nodeLanesFixtureBody = "<html>fixture-body-8662</html>"

func TestNodeLanesFailureCauses(t *testing.T) {
	const prefix = "hub lanes unavailable"
	status502 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, nodeLanesFixtureBody, http.StatusBadGateway)
	}))
	defer status502.Close()
	htmlOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(nodeLanesFixtureBody))
	}))
	defer htmlOK.Close()
	noLanes := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("{}"))
	}))
	defer noLanes.Close()
	// The handler blocks until the client gives up, so only the context
	// deadline ends the request, not the 15 s client timeout.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer slow.Close()

	cases := []struct {
		name      string
		endpoints []string
		timeout   time.Duration
		want      string
	}{
		{name: "status", endpoints: []string{status502.URL}, want: prefix + ": status 502"},
		{name: "decode", endpoints: []string{htmlOK.URL}, want: prefix + ": decode"},
		{name: "no lanes field", endpoints: []string{noLanes.URL}, want: prefix + ": no lanes field"},
		{name: "timeout", endpoints: []string{slow.URL}, timeout: 100 * time.Millisecond, want: prefix + ": timeout"},
		{name: "bad endpoint URL", endpoints: []string{"http://[::1"}, want: prefix + ": bad endpoint URL"},
		{name: "two endpoints in order", endpoints: []string{status502.URL, htmlOK.URL}, want: prefix + ": status 502; decode"},
		{name: "query string is not echoed", endpoints: []string{status502.URL + "/?token=query-secret-8662"}, want: prefix + ": status 502"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &HubClient{endpoints: tc.endpoints, machineID: "node-a", token: nodeLanesFixtureToken}
			ctx := context.Background()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}
			_, err := client.nodeLanes(ctx)
			if err == nil {
				t.Fatal("nodeLanes accepted a failing endpoint")
			}
			if got := err.Error(); got != tc.want {
				t.Fatalf("error = %q, want %q", got, tc.want)
			}
			for _, secret := range []string{nodeLanesFixtureToken, nodeLanesFixtureBody, "fixture-body-8662", "query-secret-8662"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error %q carries %q", err.Error(), secret)
				}
			}
		})
	}
}
