package fleet

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"

	"github.com/mgh3326/handoffkeep/client"
)

// timeoutNetError is a transport error that reports its own timeout, as
// net/http does for a client timeout.
type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return true }

func TestHKReadErrorKindNamesTheFailureNotItsText(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{name: "no error", err: nil, want: "other"},
		{name: "canceled", err: context.Canceled, want: "canceled"},
		{name: "deadline", err: context.DeadlineExceeded, want: "timeout"},
		{name: "request timeout", err: hkTimeoutError{}, want: "timeout"},
		{name: "wrapped request timeout", err: fmt.Errorf("read: %w", hkTimeoutError{}), want: "timeout"},
		{name: "client timeout", err: &url.Error{Op: "Get", URL: "https://hk.invalid/v1/jobs/x", Err: timeoutNetError{}}, want: "timeout"},
		{name: "job not found", err: errJobNotFound, want: "not_found"},
		{name: "task not found", err: errHKNotFound, want: "not_found"},
		{name: "backend 404", err: &BackendError{Status: 404, Code: "not_found"}, want: "not_found"},
		{name: "backend 500", err: &BackendError{Status: 500, Code: "internal"}, want: "http_500"},
		{name: "client 404", err: &client.HTTPError{Status: 404}, want: "not_found"},
		{name: "client 503", err: &client.HTTPError{Status: 503}, want: "http_503"},
		{name: "task id", err: errHKTaskID, want: "bad_record"},
		{name: "unparseable answer", err: errors.New("handoffkeep response is not valid JSON"), want: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := HKReadErrorKind(tc.err); got != tc.want {
				t.Fatalf("HKReadErrorKind = %q, want %q", got, tc.want)
			}
		})
	}
}

// The request timeout keeps the text every caller has always seen.
func TestHKTimeoutErrorKeepsItsText(t *testing.T) {
	want := fmt.Sprintf("handoffkeep request timed out after %s", hkCallTimeout)
	if got := (hkTimeoutError{}).Error(); got != want {
		t.Fatalf("hkTimeoutError text = %q, want %q", got, want)
	}
}
