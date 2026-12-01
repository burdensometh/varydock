package request_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"varydock/observe"
)

type negativeState struct {
	status       int
	body         string
	cacheControl string
	etag         string
}

type negativeCall struct {
	language string
	etag     string
}

// negativeOrigin serves vary-aware 404 and 410 responses whose status, body and
// caching policy can be changed between requests.
type negativeOrigin struct {
	mu     sync.Mutex
	clock  *observe.Clock
	byLang map[string]negativeState
	calls  []negativeCall
}

func (o *negativeOrigin) set(language string, state negativeState) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.byLang[language] = state
}

func (o *negativeOrigin) seen() []negativeCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]negativeCall(nil), o.calls...)
}

func (o *negativeOrigin) handle(w http.ResponseWriter, r *http.Request) {
	language := r.Header.Get("Accept-Language")
	o.mu.Lock()
	state, known := o.byLang[language]
	o.calls = append(o.calls, negativeCall{language, r.Header.Get("If-None-Match")})
	o.mu.Unlock()
	w.Header().Set("Date", o.clock.Now().Format(http.TimeFormat))
	w.Header().Set("Vary", "Accept-Language")
	w.Header().Set("Content-Type", "text/plain")
	if state.cacheControl != "" {
		w.Header().Set("Cache-Control", state.cacheControl)
	}
	if state.etag != "" {
		w.Header().Set("ETag", state.etag)
	}
	if !known {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.WriteHeader(state.status)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(state.body))
	}
}

func TestCachedErrorResponses(t *testing.T) {
	clock := observe.NewClock(epoch)
	origin := &negativeOrigin{clock: clock, byLang: map[string]negativeState{
		"en": {status: http.StatusGone, body: "gone-en", cacheControl: "public, max-age=10", etag: `"gone-en"`},
		"fr": {status: http.StatusNotFound, body: "missing-fr", cacheControl: "public, max-age=60", etag: `"missing-fr"`},
	}}
	server := httptest.NewServer(http.HandlerFunc(origin.handle))
	defer server.Close()
	h := start(t, t.TempDir(), server.URL, clock)
	en := http.Header{"Accept-Language": {"en"}}
	fr := http.Header{"Accept-Language": {"fr"}}

	// A 404 or 410 with an explicit shared lifetime is stored per variant and
	// delivered with its original status and body.
	expect(t, ask(t, h, "GET", "/doc", en), 410, "MISS", "gone-en")
	expect(t, ask(t, h, "GET", "/doc", fr), 404, "MISS", "missing-fr")

	hit := ask(t, h, "GET", "/doc", en)
	expect(t, hit, 410, "HIT", "gone-en")
	if hit.header.Get("Content-Length") != "7" || hit.header.Get("Age") != "0" {
		t.Fatalf("cached error headers: %v", hit.header)
	}

	// HEAD keeps the original status and carries no body.
	head := ask(t, h, "HEAD", "/doc", en)
	expect(t, head, 410, "HIT", "")
	if len(head.body) != 0 || head.header.Get("Content-Length") != "7" {
		t.Fatalf("cached error HEAD: %d %v", len(head.body), head.header)
	}

	// Even a client validator that matches the stored ETag must not turn a
	// cached 404 or 410 into a 304.
	conditional := en.Clone()
	conditional.Set("If-None-Match", `"gone-en"`)
	conditional.Set("If-Modified-Since", epoch.Add(time.Hour).Format(http.TimeFormat))
	expect(t, ask(t, h, "GET", "/doc", conditional), 410, "HIT", "gone-en")
	expect(t, ask(t, h, "GET", "/doc", fr), 404, "HIT", "missing-fr")

	if calls := origin.seen(); len(calls) != 2 {
		t.Fatalf("origin calls: %+v", calls)
	}

	// Reaching the end of the lifetime fetches a complete response from the
	// origin. The recovered 200 replaces only the matching variant.
	origin.set("en", negativeState{status: http.StatusOK, body: "back-en", cacheControl: "public, max-age=60"})
	if _, err := clock.Advance(10); err != nil {
		t.Fatal(err)
	}
	recovered := ask(t, h, "GET", "/doc", en)
	expect(t, recovered, 200, "MISS", "back-en")
	expect(t, ask(t, h, "GET", "/doc", en), 200, "HIT", "back-en")
	expect(t, ask(t, h, "GET", "/doc", fr), 404, "HIT", "missing-fr")

	calls := origin.seen()
	if len(calls) != 3 || calls[2].language != "en" || calls[2].etag != "" {
		t.Fatalf("expired error was revalidated instead of refetched: %+v", calls)
	}
	report, err := h.journal.Report(observe.Filter{Target: "/doc"})
	if err != nil || report.Counters.OriginAttempts != 3 {
		t.Fatalf("report=%+v error=%v", report, err)
	}
}

func TestErrorWithoutSharedLifetimeIsNotStored(t *testing.T) {
	clock := observe.NewClock(epoch)
	origin := &negativeOrigin{clock: clock, byLang: map[string]negativeState{
		"": {status: http.StatusNotFound, body: "nope", etag: `"nope"`},
	}}
	server := httptest.NewServer(http.HandlerFunc(origin.handle))
	defer server.Close()
	h := start(t, t.TempDir(), server.URL, clock)

	for i := 0; i < 2; i++ {
		expect(t, ask(t, h, "GET", "/doc", nil), 404, "MISS", "nope")
	}
	if calls := origin.seen(); len(calls) != 2 {
		t.Fatalf("errors without a shared lifetime were cached: %+v", calls)
	}

	// An explicit private or no-store policy also prevents storage.
	origin.set("", negativeState{status: http.StatusGone, body: "gone", cacheControl: "private, max-age=60"})
	expect(t, ask(t, h, "GET", "/doc", nil), 410, "MISS", "gone")
	expect(t, ask(t, h, "GET", "/doc", nil), 410, "MISS", "gone")
	origin.set("", negativeState{status: http.StatusGone, body: "gone", cacheControl: "no-store, max-age=60"})
	expect(t, ask(t, h, "GET", "/doc", nil), 410, "MISS", "gone")
	if calls := origin.seen(); len(calls) != 5 {
		t.Fatalf("origin calls: %+v", calls)
	}
}

func TestCachedErrorSurvivesReopen(t *testing.T) {
	clock := observe.NewClock(epoch)
	origin := &negativeOrigin{clock: clock, byLang: map[string]negativeState{
		"": {status: http.StatusGone, body: "retired", cacheControl: "public, max-age=60", etag: `"retired"`},
	}}
	server := httptest.NewServer(http.HandlerFunc(origin.handle))
	defer server.Close()
	root := t.TempDir()
	first := start(t, root, server.URL, clock)
	expect(t, ask(t, first, "GET", "/doc", nil), 410, "MISS", "retired")
	first.stop()

	if _, err := clock.Advance(20); err != nil {
		t.Fatal(err)
	}
	second := start(t, root, server.URL, clock)
	hit := ask(t, second, "GET", "/doc", nil)
	expect(t, hit, 410, "HIT", "retired")
	if hit.header.Get("Age") != "20" {
		t.Fatalf("restored age: %v", hit.header)
	}
	if calls := origin.seen(); len(calls) != 1 {
		t.Fatalf("reopened cache contacted the origin: %+v", calls)
	}
}

func TestExpiredErrorHEADIsReadOnly(t *testing.T) {
	clock := observe.NewClock(epoch)
	origin := &negativeOrigin{clock: clock, byLang: map[string]negativeState{
		"": {status: http.StatusNotFound, body: "missing", cacheControl: "public, max-age=10", etag: `"missing"`},
	}}
	server := httptest.NewServer(http.HandlerFunc(origin.handle))
	defer server.Close()
	h := start(t, t.TempDir(), server.URL, clock)
	expect(t, ask(t, h, "GET", "/doc", nil), 404, "MISS", "missing")
	before := h.cache.Status()
	if _, err := clock.Advance(11); err != nil {
		t.Fatal(err)
	}
	// The stale error is not served, so HEAD goes upstream read-only, returns
	// the origin status without a body, and does not store anything.
	head := ask(t, h, "HEAD", "/doc", nil)
	expect(t, head, 404, "BYPASS", "")
	if len(head.body) != 0 {
		t.Fatalf("HEAD body: %d bytes", len(head.body))
	}
	after := h.cache.Status()
	if after.Writes != before.Writes || after.Variants != before.Variants {
		t.Fatalf("HEAD mutated the store: before=%+v after=%+v", before, after)
	}
	if calls := origin.seen(); len(calls) != 2 || calls[1].etag != "" {
		t.Fatalf("origin calls: %+v", calls)
	}
}
