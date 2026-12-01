package policy

import (
	"net/http"
	"testing"
	"time"
)

func repAt(status int, directive string, age time.Duration) *Representation {
	received := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	header := http.Header{"Date": {received.Format(http.TimeFormat)}}
	if directive != "" {
		header.Set("Cache-Control", directive)
	}
	header.Set("ETag", `"tag"`)
	return &Representation{
		Header: header, Status: status,
		Timing: Timing{Sent: received, Received: received},
	}
}

func TestDecideCachedError(t *testing.T) {
	now := time.Date(2026, 6, 14, 10, 0, 15, 0, time.UTC)
	cases := []struct {
		name string
		rep  *Representation
		mode Mode
	}{
		{"fresh 404", repAt(http.StatusNotFound, "public, max-age=30", 0), ModeUse},
		{"fresh 410", repAt(http.StatusGone, "s-maxage=30", 0), ModeUse},
		{"stale 410", repAt(http.StatusGone, "public, max-age=10", 0), ModeFetch},
		// An error with no explicit shared lifetime could not have been stored,
		// but if an older manifest carries one it must not be served fresh.
		{"error without lifetime", repAt(http.StatusNotFound, "", 0), ModeFetch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Decide(http.MethodGet, RequestRules{}, tc.rep, now)
			if got.Mode != tc.mode {
				t.Fatalf("mode = %s, want %s (%+v)", got.Mode, tc.mode, got)
			}
			if got.Mode != ModeUse && got.Validator.Available() {
				t.Fatalf("stale error should not carry a validator: %+v", got.Validator)
			}
		})
	}
}

func TestDecideErrorIgnoresRequestValidator(t *testing.T) {
	now := time.Date(2026, 6, 14, 10, 0, 15, 0, time.UTC)
	rep := repAt(http.StatusGone, "public, max-age=10", 0)
	// Even with a force-invalidation request the error is refetched in full,
	// never validated into a 304.
	got := Decide(http.MethodGet, RequestRules{Force: true}, rep, now)
	if got.Mode != ModeFetch || got.Validator.Available() {
		t.Fatalf("force decision = %+v", got)
	}
}

func TestResponseEligibleErrorRequiresExplicitFreshness(t *testing.T) {
	timing := Timing{
		Sent:     time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC),
		Received: time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC),
	}
	withLifetime := http.Header{"Cache-Control": {"public, max-age=30"}, "Date": {timing.Received.Format(http.TimeFormat)}}
	validatorOnly := http.Header{"ETag": {`"x"`}, "Date": {timing.Received.Format(http.TimeFormat)}}
	private := http.Header{"Cache-Control": {"private, max-age=30"}, "Date": {timing.Received.Format(http.TimeFormat)}}
	for _, status := range []int{http.StatusNotFound, http.StatusGone} {
		if !ResponseEligible(status, withLifetime, timing) {
			t.Fatalf("%d with lifetime rejected", status)
		}
		if ResponseEligible(status, validatorOnly, timing) {
			t.Fatalf("%d without explicit lifetime accepted", status)
		}
		if ResponseEligible(status, private, timing) {
			t.Fatalf("private %d accepted", status)
		}
	}
	if ResponseEligible(http.StatusBadGateway, withLifetime, timing) {
		t.Fatal("other statuses must not be stored")
	}
}
