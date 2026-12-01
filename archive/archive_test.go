package archive_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"varydock/archive"
	"varydock/observe"
	"varydock/request"
	"varydock/store"
	"varydock/upstream"
)

var testEpoch = time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)

// controllableOrigin serves a body whose version can be swapped atomically. It
// honors If-None-Match so the proxy's revalidation path returns a real 304.
type controllableOrigin struct {
	mu      sync.Mutex
	clock   *observe.Clock
	version int
	fail    int
}

func (h *controllableOrigin) bodyForPath(path, lang string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return path + "|" + lang + "|v" + itoa(h.version)
}

func (h *controllableOrigin) etagFor(path, lang string) string {
	sum := sha256.Sum256([]byte(h.bodyForPath(path, lang)))
	return "\"" + hex.EncodeToString(sum[:])[:12] + "\""
}

func (h *controllableOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	fail, version := h.fail, h.version
	h.mu.Unlock()
	if fail != 0 {
		w.WriteHeader(fail)
		return
	}
	lang := r.Header.Get("Accept-Language")
	body := r.URL.Path + "|" + lang + "|v" + itoa(version)
	tag := h.etagFor(r.URL.Path, lang)
	w.Header().Set("ETag", tag)
	w.Header().Set("Vary", "Accept-Language")
	w.Header().Set("Content-Type", "text/plain")
	w.Header().Set("Cache-Control", "public, max-age=10")
	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		return
	}
	io.WriteString(w, body)
}

func (h *controllableOrigin) setVersion(v int) { h.mu.Lock(); h.version = v; h.mu.Unlock() }
func (h *controllableOrigin) setFail(code int) { h.mu.Lock(); h.fail = code; h.mu.Unlock() }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

type proxyHarness struct {
	root    string
	cache   *store.Cache
	journal *observe.Journal
	client  *upstream.Client
	server  *httptest.Server
}

func startProxy(t *testing.T, root, originURL string, clock *observe.Clock) *proxyHarness {
	t.Helper()
	cache, err := store.Open(store.Config{Root: root, Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	journal, err := observe.Open(root)
	if err != nil {
		cache.Close()
		t.Fatal(err)
	}
	client, err := upstream.Open(upstream.Config{Origin: originURL, Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := request.New(request.Config{
		Cache: cache, Journal: journal, Origin: client, Now: clock.Now,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(proxy)
	return &proxyHarness{root: root, cache: cache, journal: journal, client: client, server: server}
}

func (h *proxyHarness) stop() {
	h.server.Close()
	h.client.Close()
	_ = h.journal.Close()
	_ = h.cache.Close()
}

func (h *proxyHarness) get(t *testing.T, method, target string, headers http.Header) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, h.server.URL+target, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header = headers.Clone()
	resp, err := h.server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func bodyString(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestExportCompletedDeliveries drives a real proxy through MISS, HIT, HEAD,
// client-304 and a second resource, then exports and checks that completed
// deliveries referencing still-live generations are reconstructed exactly,
// while a separately isolated origin failure stays visible but never counts as
// a delivery.
func TestExportCompletedDeliveries(t *testing.T) {
	clock := observe.NewClock(testEpoch)
	origin := &controllableOrigin{clock: clock, version: 1}
	originServer := httptest.NewServer(origin)
	defer originServer.Close()

	root := t.TempDir()
	h := startProxy(t, root, originServer.URL, clock)
	en := http.Header{"Accept-Language": {"en"}}

	// seq 1: MISS 200 with body
	first := h.get(t, http.MethodGet, "/doc", en)
	firstBody := bodyString(t, first)
	if first.StatusCode != 200 || first.Header.Get("X-Varydock-Cache") != "MISS" {
		t.Fatalf("first: %d %s", first.StatusCode, first.Header.Get("X-Varydock-Cache"))
	}
	firstETag := first.Header.Get("ETag")

	// seq 2: HIT, same generation (no new revision)
	hit := h.get(t, http.MethodGet, "/doc", en)
	if hit.StatusCode != 200 || hit.Header.Get("X-Varydock-Cache") != "HIT" {
		t.Fatalf("hit: %d", hit.StatusCode)
	}
	hit.Body.Close()

	// seq 3: HEAD, same generation, must remain bodyless in the archive
	head := h.get(t, http.MethodHead, "/doc", en)
	if head.StatusCode != 200 {
		t.Fatalf("head: %d", head.StatusCode)
	}
	head.Body.Close()

	// seq 4: client conditional 304, same generation, bodyless
	conditional := en.Clone()
	conditional.Set("If-None-Match", firstETag)
	notModified := h.get(t, http.MethodGet, "/doc", conditional)
	if notModified.StatusCode != http.StatusNotModified {
		t.Fatalf("304: %d", notModified.StatusCode)
	}
	notModified.Body.Close()

	// seq 5: a distinct resource so its generation lives in its own manifest.
	other := h.get(t, http.MethodGet, "/other", en)
	otherBody := bodyString(t, other)
	if other.StatusCode != 200 {
		t.Fatalf("other: %d", other.StatusCode)
	}
	if otherBody == firstBody {
		t.Fatal("distinct resources should have distinct bodies")
	}
	h.stop()

	destination := filepath.Join(t.TempDir(), "archive")
	summary, err := archive.Export(context.Background(), archive.ExportOptions{
		SourceRoot: root, Destination: destination, Now: func() time.Time { return testEpoch },
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Completed != 5 {
		t.Fatalf("completed=%d, want 5: %+v", summary.Completed, summary)
	}
	if summary.Unrecordable != 0 {
		t.Fatalf("main root unrecordable=%d, want 0", summary.Unrecordable)
	}

	// A separate proxy pointed at a closed origin produces one uncompleted,
	// unrecordable sequence on its own cache root.
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()
	failRoot := t.TempDir()
	hDead := startProxy(t, failRoot, deadURL, clock)
	failed := hDead.get(t, http.MethodGet, "/missing", en)
	if failed.StatusCode != http.StatusBadGateway {
		t.Fatalf("failure: %d", failed.StatusCode)
	}
	failed.Body.Close()
	hDead.stop()

	failDestination := filepath.Join(t.TempDir(), "fail-archive")
	failSummary, err := archive.Export(context.Background(), archive.ExportOptions{
		SourceRoot: failRoot, Destination: failDestination,
	})
	if err != nil {
		t.Fatal(err)
	}
	if failSummary.Completed != 0 || failSummary.Unrecordable != 1 ||
		failSummary.Reasons[archive.ReasonUncompleted] != 1 {
		t.Fatalf("failure root summary=%+v", failSummary)
	}

	archived, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	verification, err := archived.Verify()
	if err != nil {
		t.Fatal(err)
	}
	if len(verification.Issues) != 0 {
		t.Fatalf("verify issues: %+v", verification.Issues)
	}
	if verification.Bodyless != 2 { // HEAD + 304
		t.Fatalf("bodyless=%d, want 2", verification.Bodyless)
	}

	sequences := archived.Sequences()
	want := []uint64{1, 2, 3, 4, 5}
	if len(sequences) != len(want) {
		t.Fatalf("sequences=%v", sequences)
	}
	for i := range want {
		if sequences[i] != want[i] {
			t.Fatalf("sequences=%v want %v", sequences, want)
		}
	}

	miss, err := archived.Delivery(1)
	if err != nil {
		t.Fatal(err)
	}
	if miss.Status != 200 || miss.Method != http.MethodGet || miss.Body == nil {
		t.Fatalf("miss delivery: %+v", miss)
	}
	if miss.Body.SHA256 == "" || miss.Body.Bytes != int64(len(firstBody)) {
		t.Fatalf("miss body ref: %+v", miss.Body)
	}
	body, err := archived.ReadBody(miss)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != firstBody {
		t.Fatalf("body=%q want %q", body, firstBody)
	}
	// Stored field names use Go's canonical spelling (ETag -> Etag); the
	// archive preserves the stored end-to-end fields byte-for-byte.
	if fieldValue(miss.Header, "Etag") != firstETag {
		t.Fatalf("etag header not preserved: %+v", miss.Header)
	}
	if fieldValue(miss.Header, "Vary") != "Accept-Language" {
		t.Fatalf("vary header missing: %+v", miss.Header)
	}
	for _, banned := range []string{"Connection", "X-Varydock-Cache", "Cache-Status", "Transfer-Encoding"} {
		if hasField(miss.Header, banned) {
			t.Fatalf("delivery %d carries non-end-to-end field %q", miss.Sequence, banned)
		}
	}

	for _, seq := range []uint64{3, 4} {
		delivery, err := archived.Delivery(seq)
		if err != nil {
			t.Fatal(err)
		}
		if delivery.Body != nil {
			t.Fatalf("sequence %d should be bodyless: %+v", seq, delivery.Body)
		}
		empty, err := archived.ReadBody(delivery)
		if err != nil || empty != nil {
			t.Fatalf("sequence %d body should be empty", seq)
		}
	}

	// The failed sequence lives in the isolated failure archive, discoverable
	// there but never openable as a delivery.
	failArchived, err := archive.Open(failDestination)
	if err != nil {
		t.Fatal(err)
	}
	unrecordable := failArchived.Unrecordable()
	if len(unrecordable) != 1 || unrecordable[0].Reason != archive.ReasonUncompleted {
		t.Fatalf("unrecordable=%+v", unrecordable)
	}
	if _, err := failArchived.Delivery(unrecordable[0].Sequence); err == nil {
		t.Fatal("failed sequence opened as a delivery")
	}

	attemptsData, err := os.ReadFile(filepath.Join(failDestination, "attempts.v1.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !contains(string(attemptsData), "origin") {
		t.Fatalf("attempts trail missing the origin failure: %s", attemptsData)
	}
}

// TestResumeIsIdempotent runs the same export twice and proves completed
// sequences are written once, objects are deduplicated and a resumed run
// converges on the same archive without duplicating anything.
func TestResumeIsIdempotent(t *testing.T) {
	clock := observe.NewClock(testEpoch)
	originServer := httptest.NewServer(&controllableOrigin{clock: clock, version: 1})
	defer originServer.Close()
	root := t.TempDir()
	h := startProxy(t, root, originServer.URL, clock)
	en := http.Header{"Accept-Language": {"en"}}
	for range 3 {
		resp := h.get(t, http.MethodGet, "/repeat", en)
		resp.Body.Close()
	}
	h.stop()

	destination := filepath.Join(t.TempDir(), "archive")
	first, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination})
	if err != nil {
		t.Fatal(err)
	}
	if first.Completed != 3 || first.NewDeliveries != 3 {
		t.Fatalf("first run: %+v", first)
	}
	if first.NewObjects != 1 {
		t.Fatalf("new objects=%d, want 1", first.NewObjects)
	}

	second, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination})
	if err != nil {
		t.Fatal(err)
	}
	if !second.Resumed || second.Completed != 3 || second.NewDeliveries != 0 || second.NewObjects != 0 {
		t.Fatalf("resume run should add nothing: %+v", second)
	}

	objects, _ := os.ReadDir(filepath.Join(destination, "objects"))
	deliveries, _ := os.ReadDir(filepath.Join(destination, "deliveries"))
	if len(objects) != 1 || len(deliveries) != 3 {
		t.Fatalf("objects=%d deliveries=%d", len(objects), len(deliveries))
	}

	archived, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	verification, err := archived.Verify()
	if err != nil || len(verification.Issues) != 0 {
		t.Fatalf("verify: %+v %v", verification.Issues, err)
	}
}

// TestGenerationAndCollectionDoNotChangeArchive proves the archive is a frozen
// snapshot: after export, replacing the representation generation and then
// collecting the old object leaves every archived delivery intact and readable
// without the source cache.
func TestGenerationAndCollectionDoNotChangeArchive(t *testing.T) {
	clock := observe.NewClock(testEpoch)
	origin := &controllableOrigin{clock: clock, version: 1}
	originServer := httptest.NewServer(origin)
	defer originServer.Close()
	root := t.TempDir()
	h := startProxy(t, root, originServer.URL, clock)
	en := http.Header{"Accept-Language": {"en"}}
	resp := h.get(t, http.MethodGet, "/moving", en)
	originalBody := bodyString(t, resp)
	h.stop()

	destination := filepath.Join(t.TempDir(), "archive")
	if _, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination}); err != nil {
		t.Fatal(err)
	}

	// Publish a new generation with a distinct body, then collect the old object.
	origin.setVersion(2)
	_, _ = clock.Advance(40)
	h2 := startProxy(t, root, originServer.URL, clock)
	updated := h2.get(t, http.MethodGet, "/moving", en)
	newBody := bodyString(t, updated)
	if newBody == originalBody {
		t.Fatal("origin did not produce a new generation")
	}
	collected, err := h2.cache.Collect(true)
	if err != nil {
		t.Fatal(err)
	}
	h2.stop()
	if len(collected.Removed) == 0 {
		t.Fatalf("expected the old object to be collectable: %+v", collected)
	}

	archived, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	verification, err := archived.Verify()
	if err != nil || len(verification.Issues) != 0 {
		t.Fatalf("verify after source churn: %+v %v", verification.Issues, err)
	}
	delivery, err := archived.Delivery(1)
	if err != nil {
		t.Fatal(err)
	}
	body, err := archived.ReadBody(delivery)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != originalBody {
		t.Fatalf("archived body changed to %q", body)
	}
}

// TestSupersededGenerationIsUnrecordable covers a generation whose object was
// collected before the first export: the sequence stays traceable but cannot be
// reconstructed as a completed delivery.
func TestSupersededGenerationIsUnrecordable(t *testing.T) {
	clock := observe.NewClock(testEpoch)
	origin := &controllableOrigin{clock: clock, version: 1}
	originServer := httptest.NewServer(origin)
	defer originServer.Close()
	root := t.TempDir()
	h := startProxy(t, root, originServer.URL, clock)
	en := http.Header{"Accept-Language": {"en"}}
	first := h.get(t, http.MethodGet, "/volatile", en)
	first.Body.Close()
	h.stop()

	origin.setVersion(2)
	_, _ = clock.Advance(40)
	h2 := startProxy(t, root, originServer.URL, clock)
	updated := h2.get(t, http.MethodGet, "/volatile", en)
	updated.Body.Close()
	if _, err := h2.cache.Collect(true); err != nil {
		t.Fatal(err)
	}
	h2.stop()

	destination := filepath.Join(t.TempDir(), "archive")
	summary, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Completed != 1 || summary.Unrecordable != 1 {
		t.Fatalf("summary=%+v", summary)
	}
	archived, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	entries := archived.Unrecordable()
	if len(entries) != 1 || entries[0].Sequence != 1 || entries[0].Reason != archive.ReasonSuperseded {
		t.Fatalf("unrecordable=%+v", entries)
	}
}

// TestBypassAndCancelAreNotDeliveries drives a bypassed (Authorization) request
// that the proxy never stores and checks it is recorded as not-stored.
func TestBypassAndCancelAreNotDeliveries(t *testing.T) {
	clock := observe.NewClock(testEpoch)
	originServer := httptest.NewServer(&controllableOrigin{clock: clock, version: 1})
	defer originServer.Close()
	root := t.TempDir()
	h := startProxy(t, root, originServer.URL, clock)
	auth := http.Header{"Authorization": {"Bearer token"}}
	resp := h.get(t, http.MethodGet, "/private", auth)
	if resp.StatusCode != 200 || resp.Header.Get("X-Varydock-Cache") != "BYPASS" {
		t.Fatalf("bypass: %d %s", resp.StatusCode, resp.Header.Get("X-Varydock-Cache"))
	}
	resp.Body.Close()
	h.stop()

	destination := filepath.Join(t.TempDir(), "archive")
	summary, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Completed != 0 || summary.Unrecordable != 1 {
		t.Fatalf("summary=%+v", summary)
	}
	archived, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	entries := archived.Unrecordable()
	if len(entries) != 1 || entries[0].Reason != archive.ReasonBypass {
		t.Fatalf("entries=%+v", entries)
	}
	verification, err := archived.Verify()
	if err != nil || len(verification.Issues) != 0 {
		t.Fatalf("verify: %+v", verification.Issues)
	}
}

func fieldValue(header archive.DeliveryHeader, name string) string {
	for _, field := range header.Fields {
		if field.Name == name {
			return field.Value
		}
	}
	return ""
}

func hasField(header archive.DeliveryHeader, name string) bool {
	for _, field := range header.Fields {
		if field.Name == name {
			return true
		}
	}
	return false
}

func contains(haystack, needle string) bool {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}
