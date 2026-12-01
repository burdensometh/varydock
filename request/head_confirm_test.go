package request_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"varydock/observe"
)

// headOrigin answers GET with a complete body and HEAD with headers only. The
// conditional HEAD answer is configurable so a test can present confirmation,
// a length mismatch or a contradictory validator.
type headOrigin struct {
	mu         sync.Mutex
	clock      *observe.Clock
	body       string
	etag       string
	headStatus int    // status for a conditional HEAD, 304 or 200
	headETag   string // ETag restated by a conditional answer, empty means same
	headLength int    // conditional 200 Content-Length, -1 means len(body)
	vary       string // Vary restated by a conditional answer, empty means none
	gets       int
	heads      int
	conditions []string
	getConds   []string
}

func (o *headOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	conditional := r.Header.Get("If-None-Match")
	if r.Method == http.MethodGet {
		o.gets++
		if conditional != "" {
			o.getConds = append(o.getConds, conditional)
		}
	} else {
		o.heads++
		if conditional != "" {
			o.conditions = append(o.conditions, conditional)
		}
	}
	o.mu.Unlock()
	w.Header().Set("Date", o.clock.Now().Format(http.TimeFormat))
	w.Header().Set("Cache-Control", "public, max-age=10")
	if r.Method == http.MethodGet {
		w.Header().Set("ETag", o.etag)
		_, _ = w.Write([]byte(o.body))
		return
	}
	if conditional == "" {
		w.Header().Set("ETag", o.etag)
		w.Header().Set("Content-Length", fmt.Sprint(len(o.body)))
		w.WriteHeader(http.StatusOK)
		return
	}
	tag := o.headETag
	if tag == "" {
		tag = o.etag
	}
	w.Header().Set("ETag", tag)
	o.mu.Lock()
	vary := o.vary
	o.mu.Unlock()
	if vary != "" {
		w.Header().Set("Vary", vary)
	}
	if o.headStatus == http.StatusNotModified {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if o.headLength >= 0 {
		w.Header().Set("Content-Length", fmt.Sprint(o.headLength))
	}
	w.WriteHeader(http.StatusOK)
}

func (o *headOrigin) counts() (gets, heads int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.gets, o.heads
}

func (o *headOrigin) conditionalCalls() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.conditions...)
}

func (o *headOrigin) conditionalGets() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.getConds...)
}

func headCase(t *testing.T, origin *headOrigin) (*harness, *observe.Clock, string) {
	t.Helper()
	clock := observe.NewClock(epoch)
	origin.clock = clock
	server := httptest.NewServer(origin)
	t.Cleanup(server.Close)
	h := start(t, t.TempDir(), server.URL, clock)
	expect(t, ask(t, h, "GET", "/page", nil), 200, "MISS", origin.body)
	_, _ = clock.Advance(11)
	return h, clock, server.URL
}

func TestHeadNotModifiedRenewsStaleRepresentation(t *testing.T) {
	origin := &headOrigin{body: "alpha", etag: `"v1"`, headStatus: http.StatusNotModified, headLength: -1}
	h, _, _ := headCase(t, origin)

	head := ask(t, h, "HEAD", "/page", nil)
	expect(t, head, 200, "REVALIDATED", "")
	if head.header.Get("Content-Length") != "5" || head.header.Get("Age") != "0" {
		t.Fatalf("confirmed HEAD headers: %v", head.header)
	}
	if conditions := origin.conditionalCalls(); len(conditions) != 1 || conditions[0] != `"v1"` {
		t.Fatalf("conditional HEAD: %v", conditions)
	}

	get := ask(t, h, "GET", "/page", nil)
	expect(t, get, 200, "HIT", "alpha")
	if gets, _ := origin.counts(); gets != 1 {
		t.Fatalf("confirmed GET still contacted the origin: %d", gets)
	}
}

func TestHeadMatchingLengthRenewsStaleRepresentation(t *testing.T) {
	origin := &headOrigin{body: "bravo", etag: `"v2"`, headStatus: http.StatusOK, headLength: 5}
	h, _, _ := headCase(t, origin)

	head := ask(t, h, "HEAD", "/page", nil)
	expect(t, head, 200, "REVALIDATED", "")
	if head.header.Get("ETag") != `"v2"` || head.header.Get("Content-Length") != "5" {
		t.Fatalf("confirmed HEAD headers: %v", head.header)
	}

	expect(t, ask(t, h, "GET", "/page", nil), 200, "HIT", "bravo")
	if gets, _ := origin.counts(); gets != 1 {
		t.Fatalf("confirmed GET still contacted the origin: %d", gets)
	}
}

func TestHeadLengthContradictionForcesCompleteGet(t *testing.T) {
	origin := &headOrigin{body: "charlie", etag: `"v3"`, headStatus: http.StatusOK, headLength: 9}
	h, _, _ := headCase(t, origin)

	head := ask(t, h, "HEAD", "/page", nil)
	expect(t, head, 200, "BYPASS", "")

	origin.mu.Lock()
	origin.body = "charlie!"
	origin.mu.Unlock()
	get := ask(t, h, "GET", "/page", nil)
	expect(t, get, 200, "MISS", "charlie!")
	if gets, _ := origin.counts(); gets != 2 {
		t.Fatalf("contradicted GET did not reach the origin: %d", gets)
	}
}

func TestHeadContradictoryNotModifiedForcesCompleteGet(t *testing.T) {
	origin := &headOrigin{body: "delta", etag: `"v4"`, headStatus: http.StatusNotModified,
		headETag: `"other"`, headLength: -1}
	h, _, _ := headCase(t, origin)

	head := ask(t, h, "HEAD", "/page", nil)
	expect(t, head, 200, "BYPASS", "")
	if _, heads := origin.counts(); heads != 2 {
		t.Fatalf("head attempts: %d", heads)
	}
	get := ask(t, h, "GET", "/page", nil)
	expect(t, get, 200, "MISS", "delta")
	if gets, _ := origin.counts(); gets != 2 {
		t.Fatalf("contradicted GET did not reach the origin: %d", gets)
	}
}

func TestHeadAloneNeverCreatesGetRepresentation(t *testing.T) {
	origin := &headOrigin{body: "echo", etag: `"v5"`, headStatus: http.StatusNotModified, headLength: -1}
	clock := observe.NewClock(epoch)
	origin.clock = clock
	server := httptest.NewServer(origin)
	t.Cleanup(server.Close)
	h := start(t, t.TempDir(), server.URL, clock)

	expect(t, ask(t, h, "HEAD", "/fresh", nil), 200, "BYPASS", "")
	status := h.cache.Status()
	if status.Variants != 0 || status.Writes != 0 {
		t.Fatalf("HEAD created stored state: %+v", status)
	}
	expect(t, ask(t, h, "GET", "/fresh", nil), 200, "MISS", "echo")
	if gets, _ := origin.counts(); gets != 1 {
		t.Fatalf("GET after bare HEAD: %d origin reads", gets)
	}
}

func TestHeadWeakTagDoesNotConfirmCompleteResponse(t *testing.T) {
	origin := &headOrigin{body: "foxtrot", etag: `"v6"`}
	h, _, _ := headCase(t, origin)
	// A complete HEAD answer may only carry a weak tag, which cannot confirm
	// bytes a GET will serve.
	origin.mu.Lock()
	origin.headStatus = http.StatusOK
	origin.headETag = `W/"v6"`
	origin.headLength = -1
	origin.mu.Unlock()

	expect(t, ask(t, h, "HEAD", "/page", nil), 200, "BYPASS", "")
	expect(t, ask(t, h, "GET", "/page", nil), 200, "MISS", "foxtrot")
}

func TestHeadMissingLengthKeepsStoredVariant(t *testing.T) {
	origin := &headOrigin{body: "hotel", etag: `"v8"`, headStatus: http.StatusOK, headLength: -1}
	h, _, _ := headCase(t, origin)
	// Without a representation length the HEAD cannot confirm the bytes. That
	// is inconclusive, not contradictory: the saved variant survives so its
	// next GET can revalidate instead of refetching needlessly.
	origin.mu.Lock()
	origin.headLength = -1
	origin.mu.Unlock()
	head := ask(t, h, "HEAD", "/page", nil)
	expect(t, head, 200, "BYPASS", "")

	if status := h.cache.Status(); status.Variants != 1 {
		t.Fatalf("inconclusive HEAD discarded the variant: %+v", status)
	}
	expect(t, ask(t, h, "GET", "/page", nil), 200, "MISS", "hotel")
	if conditions := origin.conditionalGets(); len(conditions) != 1 || conditions[0] != `"v8"` {
		t.Fatalf("next GET did not revalidate the kept variant: %v", conditions)
	}
}

func TestHeadChangedVaryRetiresStoredVariants(t *testing.T) {
	origin := &headOrigin{body: "india", etag: `"v9"`, headStatus: http.StatusOK, headLength: 5}
	h, _, _ := headCase(t, origin)
	origin.mu.Lock()
	origin.vary = "Accept-Language"
	origin.mu.Unlock()

	expect(t, ask(t, h, "HEAD", "/page", nil), 200, "BYPASS", "")
	if status := h.cache.Status(); status.Variants != 0 {
		t.Fatalf("changed field set left variants behind: %+v", status)
	}
	expect(t, ask(t, h, "GET", "/page", nil), 200, "MISS", "india")
}

func TestHeadConfirmationSurvivesRestart(t *testing.T) {
	origin := &headOrigin{body: "golf", etag: `"v7"`, headStatus: http.StatusNotModified, headLength: -1}
	h, clock, url := headCase(t, origin)

	expect(t, ask(t, h, "HEAD", "/page", nil), 200, "REVALIDATED", "")
	h.stop()
	next := start(t, h.root, url, clock)
	expect(t, ask(t, next, "GET", "/page", nil), 200, "HIT", "golf")
}
