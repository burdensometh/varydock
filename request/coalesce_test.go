package request_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"varydock/observe"
)

// blockingOrigin lets a test hold the first conditional origin exchange open
// while other requests pile up behind it.
type blockingOrigin struct {
	mu      sync.Mutex
	clock   *observe.Clock
	version int
	cond    int
	calls   []attempt
	release chan struct{}
}

func (o *blockingOrigin) handle(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	call := attempt{r.Method, r.URL.RequestURI(), r.Header.Get("Accept-Language"), r.Header.Get("If-None-Match")}
	o.calls = append(o.calls, call)
	version := o.version
	var release chan struct{}
	if r.Method == http.MethodGet && call.etag != "" {
		o.cond++
		if o.cond == 1 {
			release = o.release
		}
	}
	o.mu.Unlock()
	if release != nil {
		<-release
	}
	tag := fmt.Sprintf("\"%s:%s:%d\"", call.target, call.language, version)
	w.Header().Set("Date", o.clock.Now().Format(http.TimeFormat))
	w.Header().Set("Cache-Control", "public, max-age=10")
	w.Header().Set("ETag", tag)
	w.Header().Set("Vary", "Accept-Language")
	w.Header().Set("Content-Type", "text/plain")
	if call.etag == tag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	body := call.target + ":" + call.language + ":" + fmt.Sprint(version)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, body)
	}
}

func (o *blockingOrigin) seen() []attempt {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]attempt(nil), o.calls...)
}

func (o *blockingOrigin) conditionalCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.cond
}

type asyncResult struct {
	code   int
	header http.Header
	body   []byte
	err    error
}

func askAsync(h *harness, ctx context.Context, method, path string, headers http.Header) <-chan asyncResult {
	out := make(chan asyncResult, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, method, h.public.URL+path, nil)
		if err != nil {
			out <- asyncResult{err: err}
			return
		}
		req.Header = headers.Clone()
		resp, err := h.public.Client().Do(req)
		if err != nil {
			out <- asyncResult{err: err}
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		out <- asyncResult{code: resp.StatusCode, header: resp.Header, body: body, err: err}
	}()
	return out
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSharedConditionalRevalidation(t *testing.T) {
	clock := observe.NewClock(epoch)
	origin := &blockingOrigin{clock: clock, version: 1, release: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(origin.handle))
	defer server.Close()
	h := start(t, t.TempDir(), server.URL, clock)

	en := http.Header{"Accept-Language": {"en"}}
	fr := http.Header{"Accept-Language": {"fr"}}
	seed := ask(t, h, "GET", "/page", en)
	expect(t, seed, 200, "MISS", "/page:en:1")

	// Make the represented response stale so the next GETs revalidate.
	_, _ = clock.Advance(10)

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()
	leader := askAsync(h, leaderCtx, "GET", "/page", en)
	waitFor(t, "the shared origin exchange", func() bool { return origin.conditionalCount() == 1 })

	// A HEAD and a different variant must not join the shared GET flight.
	headCh := askAsync(h, context.Background(), "HEAD", "/page", en)
	otherCh := askAsync(h, context.Background(), "GET", "/page", fr)
	head := <-headCh
	if head.err != nil || head.code != 200 || head.header.Get("X-Varydock-Cache") != "BYPASS" {
		t.Fatalf("HEAD during shared revalidation: %+v", head)
	}
	other := <-otherCh
	if other.err != nil || other.code != 200 || other.header.Get("X-Varydock-Cache") != "MISS" || string(other.body) != "/page:fr:1" {
		t.Fatalf("variant during shared revalidation: %+v", other)
	}

	conditional := en.Clone()
	conditional.Set("If-None-Match", seed.header.Get("ETag"))
	plain := askAsync(h, context.Background(), "GET", "/page", en)
	notModified := askAsync(h, context.Background(), "GET", "/page", conditional)
	plain2 := askAsync(h, context.Background(), "GET", "/page", en)

	// Wait until the waiters are parked behind the in-flight exchange, then
	// cancel the leader and let the origin respond.
	time.Sleep(50 * time.Millisecond)
	cancelLeader()
	close(origin.release)

	if got := <-leader; got.err == nil && got.code != 0 {
		t.Fatalf("canceled leader unexpectedly produced a normal response: %+v", got)
	}
	for _, label := range []string{"plain", "plain2"} {
		ch := plain
		if label == "plain2" {
			ch = plain2
		}
		got := <-ch
		if got.err != nil || got.code != 200 || got.header.Get("X-Varydock-Cache") != "REVALIDATED" || string(got.body) != "/page:en:1" {
			t.Fatalf("%s waiter: %+v", label, got)
		}
	}
	got := <-notModified
	if got.err != nil || got.code != 304 || got.header.Get("X-Varydock-Cache") != "REVALIDATED" || len(got.body) != 0 {
		t.Fatalf("conditional waiter: %+v", got)
	}
	if n := origin.conditionalCount(); n != 1 {
		t.Fatalf("origin saw %d conditional exchanges, want 1", n)
	}

	report, err := h.journal.Report(observe.Filter{Target: "/page"})
	if err != nil {
		t.Fatal(err)
	}
	// seed MISS, the single shared exchange, HEAD and the fr MISS each made one
	// origin attempt; the three waiters reused the shared attempt.
	if report.Counters.OriginAttempts != 4 {
		t.Fatalf("origin attempts = %d, want 4", report.Counters.OriginAttempts)
	}
	if report.Counters.SharedDeliveries != 3 {
		t.Fatalf("shared deliveries = %d, want 3", report.Counters.SharedDeliveries)
	}

	// The next staleness round must start a fresh exchange, not reuse a
	// retired flight.
	_, _ = clock.Advance(10)
	next := ask(t, h, "GET", "/page", en)
	expect(t, next, 200, "REVALIDATED", "/page:en:1")
	if n := origin.conditionalCount(); n != 2 {
		t.Fatalf("origin saw %d conditional exchanges after the second round, want 2", n)
	}

	audit, err := observe.Reconcile(h.root)
	if err != nil || len(audit.Issues) != 0 {
		t.Fatalf("audit issues=%v error=%v", audit.Issues, err)
	}
}
