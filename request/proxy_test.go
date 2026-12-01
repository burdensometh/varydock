package request_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"varydock/observe"
	"varydock/request"
	"varydock/store"
	"varydock/upstream"
)

var epoch = time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)

type attempt struct {
	method   string
	target   string
	language string
	etag     string
}

type fixture struct {
	mu      sync.Mutex
	clock   *observe.Clock
	version int
	fail    int
	calls   []attempt
}

func (f *fixture) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	call := attempt{r.Method, r.URL.RequestURI(), r.Header.Get("Accept-Language"), r.Header.Get("If-None-Match")}
	f.calls = append(f.calls, call)
	version, fail := f.version, f.fail
	f.mu.Unlock()
	w.Header().Set("Date", f.clock.Now().Format(http.TimeFormat))
	w.Header().Set("Cache-Control", "public, max-age=10")
	if fail != 0 {
		w.WriteHeader(fail)
		return
	}
	tag := fmt.Sprintf("\"%s:%s:%d\"", call.target, call.language, version)
	w.Header().Set("ETag", tag)
	w.Header().Set("Vary", "Accept-Language")
	w.Header().Set("Content-Type", "text/plain")
	body := call.target + ":" + call.language + ":" + fmt.Sprint(version)
	http.ServeContent(w, r, "", epoch, strings.NewReader(body))
}

func (f *fixture) update(version, fail int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.version, f.fail = version, fail
}

func (f *fixture) seen() []attempt {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]attempt(nil), f.calls...)
}

type harness struct {
	root    string
	clock   *observe.Clock
	fault   *observe.Faults
	cache   *store.Cache
	journal *observe.Journal
	client  *upstream.Client
	public  *httptest.Server
}

func start(t testing.TB, root, origin string, clock *observe.Clock) *harness {
	t.Helper()
	return startWith(t, root, origin, clock, nil)
}

func startWith(t testing.TB, root, origin string, clock *observe.Clock, configure func(*store.Config)) *harness {
	t.Helper()
	h := &harness{root: root, clock: clock, fault: new(observe.Faults)}
	config := store.Config{Root: root, Now: clock.Now, Hook: h.fault.Check}
	if configure != nil {
		configure(&config)
	}
	var err error
	h.cache, err = store.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	h.journal, err = observe.Open(root)
	if err != nil {
		h.cache.Close()
		t.Fatal(err)
	}
	h.client, err = upstream.Open(upstream.Config{Origin: origin, Now: clock.Now})
	if err != nil {
		h.stop()
		t.Fatal(err)
	}
	proxy, err := request.New(request.Config{Cache: h.cache, Journal: h.journal, Origin: h.client,
		Now: clock.Now, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		h.stop()
		t.Fatal(err)
	}
	h.public = httptest.NewServer(proxy)
	t.Cleanup(h.stop)
	return h
}

func (h *harness) stop() {
	if h.public != nil {
		h.public.Close()
	}
	if h.client != nil {
		h.client.Close()
	}
	if h.journal != nil {
		_ = h.journal.Close()
	}
	if h.cache != nil {
		_ = h.cache.Close()
	}
}

type result struct {
	code   int
	header http.Header
	body   []byte
}

func ask(t testing.TB, h *harness, method, path string, headers http.Header) result {
	t.Helper()
	req, err := http.NewRequest(method, h.public.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header = headers.Clone()
	resp, err := h.public.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return result{resp.StatusCode, resp.Header, body}
}

func expect(t testing.TB, result result, status int, outcome, body string) {
	t.Helper()
	if result.code != status || result.header.Get("X-Varydock-Cache") != outcome || string(result.body) != body {
		t.Fatalf("status=%d cache=%q body=%q, want %d %s %q", result.code, result.header.Get("X-Varydock-Cache"), result.body, status, outcome, body)
	}
}

func TestNativeCacheLifecycle(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	root := t.TempDir()
	first := start(t, root, origin.URL, clock)
	en := http.Header{"Accept-Language": {"en"}}
	fr := http.Header{"Accept-Language": {"fr"}}
	seed := ask(t, first, "GET", "/page?mode=1", en)
	expect(t, seed, 200, "MISS", "/page?mode=1:en:1")
	expect(t, ask(t, first, "GET", "/page?mode=1", fr), 200, "MISS", "/page?mode=1:fr:1")

	hit := ask(t, first, "HEAD", "/page?mode=1", en)
	expect(t, hit, 200, "HIT", "")
	if hit.header.Get("Content-Length") != fmt.Sprint(len(seed.body)) || hit.header.Get("Age") != "0" {
		t.Fatalf("cached HEAD headers: %v", hit.header)
	}
	conditional := en.Clone()
	conditional.Set("If-None-Match", "W/"+seed.header.Get("ETag"))
	conditional.Set("If-Modified-Since", epoch.Add(-time.Hour).Format(http.TimeFormat))
	expect(t, ask(t, first, "GET", "/page?mode=1", conditional), 304, "HIT", "")
	if len(f.seen()) != 2 {
		t.Fatal(f.seen())
	}

	_, _ = clock.Advance(10)
	expect(t, ask(t, first, "GET", "/page?mode=1", en), 200, "REVALIDATED", "/page?mode=1:en:1")
	f.update(2, 0)
	expect(t, ask(t, first, "GET", "/page?mode=1", fr), 200, "MISS", "/page?mode=1:fr:2")
	first.stop()
	second := start(t, root, origin.URL, clock)
	expect(t, ask(t, second, "GET", "/page?mode=1", fr), 200, "HIT", "/page?mode=1:fr:2")
	only := http.Header{"Cache-Control": {"only-if-cached"}}
	miss := ask(t, second, "GET", "/absent", only)
	expect(t, miss, 504, "UNAVAILABLE", "no reusable cached response\n")
	calls := f.seen()
	if len(calls) != 4 || calls[2].etag != seed.header.Get("ETag") || calls[3].language != "fr" {
		t.Fatalf("origin calls: %+v", calls)
	}
	report, err := second.journal.Report(observe.Filter{Target: "/page?mode=1"})
	if err != nil || report.Counters.Events != 7 || report.Counters.OriginAttempts != 4 {
		t.Fatalf("report=%+v error=%v", report, err)
	}
	audit, err := observe.Reconcile(root)
	if err != nil || len(audit.Issues) != 0 || audit.Active != 2 || audit.Events != 8 {
		t.Fatalf("audit=%+v error=%v", audit, err)
	}
}

func TestPublicationControl(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	root := t.TempDir()
	h := start(t, root, origin.URL, clock)
	expect(t, ask(t, h, "GET", "/item", nil), 200, "MISS", "/item::1")
	_, _ = clock.Advance(12)
	err := h.fault.Arm(observe.FaultSpec{Point: store.BeforeManifest, Action: observe.InjectError, Kind: "refresh", Target: "/item"})
	if err != nil {
		t.Fatal(err)
	}
	expect(t, ask(t, h, "GET", "/item", nil), 502, "ERROR", "cache could not confirm the new metadata\n")
	r, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	m, err := r.Manifests()
	if err != nil || len(m) != 1 || m[0].Revision != 1 {
		t.Fatalf("manifest after fault: %+v, %v", m, err)
	}
	if h.fault.Status().Reached == nil || h.fault.Status().Paused {
		t.Fatal(h.fault.Status())
	}
	expect(t, ask(t, h, "GET", "/item", nil), 200, "REVALIDATED", "/item::1")
	after, err := r.Manifests()
	if err != nil || after[0].Revision != 2 || after[0].Records[0].Object != m[0].Records[0].Object {
		t.Fatalf("manifest after retry: %+v, %v", after, err)
	}
	if got := h.journal.Status().ByOutcome[observe.Failure]; got != 1 {
		t.Fatal(got)
	}
}

func TestRangeAndPrivateRelay(t *testing.T) {
	clock := observe.NewClock(epoch)
	var calls atomic.Int64
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Cache-Control", "max-age=300")
		w.Header().Set("Date", epoch.Format(http.TimeFormat))
		if r.URL.Path == "/private" {
			w.Header().Set("Cache-Control", "private, max-age=300")
		}
		http.ServeContent(w, r, "", epoch, bytes.NewReader([]byte("abcdefghijklmnop")))
	}))
	defer origin.Close()
	h := start(t, t.TempDir(), origin.URL, clock)
	expect(t, ask(t, h, "GET", "/file", nil), 200, "MISS", "abcdefghijklmnop")
	got := ask(t, h, "GET", "/file", http.Header{"Range": {"bytes=3-5"}})
	expect(t, got, 206, "BYPASS", "def")
	if got.header.Get("Content-Range") != "bytes 3-5/16" {
		t.Fatal(got.header)
	}
	expect(t, ask(t, h, "GET", "/file", nil), 200, "HIT", "abcdefghijklmnop")
	expect(t, ask(t, h, "GET", "/private", nil), 200, "MISS", "abcdefghijklmnop")
	expect(t, ask(t, h, "GET", "/private", nil), 200, "MISS", "abcdefghijklmnop")
	if calls.Load() != 4 {
		t.Fatal(calls.Load())
	}
}

func TestOriginReplacementDoesNotConsumeFailedResponse(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	h := start(t, t.TempDir(), origin.URL, clock)
	initial := ask(t, h, "GET", "/item", nil)
	_, _ = clock.Advance(11)
	f.update(1, 503)
	expect(t, ask(t, h, "GET", "/item", nil), 503, "MISS", "")
	f.update(2, 0)
	next := ask(t, h, "GET", "/item", nil)
	expect(t, next, 200, "MISS", "/item::2")
	r := h.cache.Status()
	if r.Writes != 2 || r.Variants != 1 {
		t.Fatal(r)
	}
	if reflect.DeepEqual(sha256.Sum256(initial.body), sha256.Sum256(next.body)) {
		t.Fatal("body was reused")
	}
	if _, err := store.Open(store.Config{Root: h.root}); !errors.Is(err, store.ErrLocked) {
		t.Fatalf("writer lock: %v", err)
	}
}

func TestCapacityRejectionStillDeliversOriginResponse(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	h := startWith(t, t.TempDir(), origin.URL, clock, func(c *store.Config) {
		c.MaxTotalBytes = 10
	})
	en := http.Header{"Accept-Language": {"en"}}
	fr := http.Header{"Accept-Language": {"fr"}}
	seed := ask(t, h, "GET", "/page", en)
	expect(t, seed, 200, "MISS", "/page:en:1")
	before := h.cache.Status()
	if before.ActiveBytes != int64(len(seed.body)) {
		t.Fatalf("seed bytes: %+v", before)
	}
	// A different variant would raise the total past the limit.
	rejected := ask(t, h, "GET", "/page", fr)
	expect(t, rejected, 200, "MISS", "/page:fr:1")
	if rejected.header.Get("X-Varydock-Cache") != "MISS" {
		t.Fatalf("delivery outcome changed: %v", rejected.header)
	}
	// The origin bytes still reached the client and the old record is intact.
	expect(t, ask(t, h, "GET", "/page", en), 200, "HIT", "/page:en:1")
	after := h.cache.Status()
	if after.Variants != 1 || after.ActiveBytes != before.ActiveBytes {
		t.Fatalf("old record was not retained: %+v", after)
	}
	if after.CapacityRejections != 1 {
		t.Fatalf("capacity rejection was not counted: %+v", after)
	}
	e := h.journal.Recent(2)[0]
	if e.Failure != "total-capacity-limit" || e.Outcome != observe.Miss {
		t.Fatalf("event %+v", e)
	}
	if e.Delivered != nil {
		t.Fatalf("rejected representation was recorded as delivered: %+v", e.Delivered)
	}
}
