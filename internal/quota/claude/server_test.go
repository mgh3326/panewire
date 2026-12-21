package claude

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const testIdentityUUID = "00000000-0000-4000-8000-000000000001"

func profileResponse(uuid string) string {
	return `{"account":{"uuid":"` + uuid + `"}}`
}

// profileRoutingDoer answers the profile endpoint with uuid and sends every
// other request to usage.
type profileRoutingDoer struct {
	usage   Doer
	profile string
}

func (d profileRoutingDoer) Do(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.URL.Path, "/profile") {
		return respond(200, profileResponse(d.profile), nil), nil
	}
	return d.usage.Do(r)
}

func newLoopbackServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server.URL
}
