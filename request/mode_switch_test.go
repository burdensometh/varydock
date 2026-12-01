package request_test

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"varydock/observe"
	"varydock/request"
	"varydock/store"
	"varydock/upstream"
)

// modeFixture answers with Vary: Accept-Language while expanded is false and
// Vary: Accept-Encoding, Accept-Language afterwards. A held target parks the
// first request on gate and signals entered before parking; later requests pass.
type heldGate struct {
	entered chan struct{}
	gate    chan struct{}
}

type modeFixture struct {
	mu       sync.Mutex
	clock    *observe.Clock
	expanded bool
	visits   []string
	hold     map[string]*heldGate
	active   map[string]*heldGate
}

func newModeFixture(clock *observe.Clock) *modeFixture {
	return &modeFixture{clock: clock, hold: map[string]*heldGate{}, active: map[string]*heldGate{}}
}

func (f *modeFixture) setExpanded(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.expanded = v
}

// holdTarget arms a one-shot gate for the next request to target. The returned
// gate stays referenceable after the handler consumes the hold entry.
func (f *modeFixture) holdTarget(target string) *heldGate {
	held := &heldGate{entered: make(chan struct{}), gate: make(chan struct{})}
	f.mu.Lock()
	f.hold[target] = held
	f.active[target] = held
	f.mu.Unlock()
	return held
}

func (f *modeFixture) release(target string) {
	f.mu.Lock()
	held := f.active[target]
	delete(f.hold, target)
	delete(f.active, target)
	f.mu.Unlock()
	if held != nil {
		close(held.gate)
	}
}

func (f *modeFixture) handler(w http.ResponseWriter, r *http.Request) {
	lang := r.Header.Get("Accept-Language")
	encoding := r.Header.Get("Accept-Encoding")
	f.mu.Lock()
	expanded := f.expanded
	held := f.hold[r.URL.Path]
	delete(f.hold, r.URL.Path)
	f.visits = append(f.visits, r.URL.Path)
	f.mu.Unlock()
	if held != nil {
		// Signal before parking and never hold f.mu while blocked, otherwise
		// every later request deadlocks against the parked handler. The active
		// map keeps the gate reachable for release while we wait here.
		close(held.entered)
		<-held.gate
	}
	w.Header().Set("Date", f.clock.Now().Format(http.TimeFormat))
	w.Header().Set("Cache-Control", "public, max-age=300")
	if expanded {
		w.Header().Set("Vary", "Accept-Encoding, Accept-Language")
	} else {
		w.Header().Set("Vary", "Accept-Language")
	}
	body := "old-mode:" + lang
	if expanded {
		body = fmt.Sprintf("new-mode:%s:%s", lang, encoding)
	}
	w.Header().Set("ETag", `"`+body+`"`)
	w.Header().Set("Content-Type", "text/plain")
	fmt.Fprint(w, body)
}

func modeHeaders(pairs ...string) http.Header {
	h := http.Header{}
	for i := 0; i < len(pairs); i += 2 {
		h.Set(pairs[i], pairs[i+1])
	}
	return h
}

func startWithTimeout(t testing.TB, root, origin string, clock *observe.Clock, timeout time.Duration) *harness {
	t.Helper()
	h := &harness{root: root, clock: clock, fault: new(observe.Faults)}
	var err error
	h.cache, err = store.Open(store.Config{Root: root, Now: clock.Now, Hook: h.fault.Check})
	if err != nil {
		t.Fatal(err)
	}
	h.journal, err = observe.Open(root)
	if err != nil {
		h.cache.Close()
		t.Fatal(err)
	}
	h.client, err = upstream.Open(upstream.Config{Origin: origin, Now: clock.Now, Timeout: timeout})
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

func TestProxyModeSwitchEndToEnd(t *testing.T) {
	clock := observe.NewClock(epoch)
	fixture := newModeFixture(clock)
	origin := httptest.NewServer(http.HandlerFunc(fixture.handler))
	defer origin.Close()
	h := startWithTimeout(t, t.TempDir(), origin.URL, clock, 30*time.Second)

	en := modeHeaders("Accept-Language", "en")
	fr := modeHeaders("Accept-Language", "fr")
	expect(t, ask(t, h, "GET", "/article", en), 200, "MISS", "old-mode:en")
	expect(t, ask(t, h, "GET", "/article", fr), 200, "MISS", "old-mode:fr")
	// Old mode is served from the cache without origin visits.
	expect(t, ask(t, h, "GET", "/article", en), 200, "HIT", "old-mode:en")

	fixture.setExpanded(true)
	// An unseeded language is a vary-miss under the old mode, so its expanded
	// origin response is the first publication carrying the new field set.
	gzipDe := modeHeaders("Accept-Language", "de", "Accept-Encoding", "gzip")
	expect(t, ask(t, h, "GET", "/article", gzipDe), 200, "MISS", "new-mode:de:gzip")
	// A repeat is now a hit, proving the new record participates in selection.
	expect(t, ask(t, h, "GET", "/article", gzipDe), 200, "HIT", "new-mode:de:gzip")

	// Old-mode requests cannot match any record and therefore go to the origin.
	// Go's transport adds Accept-Encoding: gzip automatically, so the expanded
	// origin response is cached as the (en, gzip) new-mode variant.
	expect(t, ask(t, h, "GET", "/article", en), 200, "MISS", "new-mode:en:gzip")
	// That variant now answers from cache without another origin visit.
	expect(t, ask(t, h, "GET", "/article", en), 200, "HIT", "new-mode:en:gzip")
	// A never-stored combination under the new field set still reaches origin.
	gzipFr := modeHeaders("Accept-Language", "fr", "Accept-Encoding", "gzip")
	expect(t, ask(t, h, "GET", "/article", gzipFr), 200, "MISS", "new-mode:fr:gzip")

	inventory, err := h.cache.Inventory(store.InventoryFilter{Target: "/article"}, clock.Now())
	if err != nil || inventory.Variants != 3 {
		t.Fatalf("inventory: %+v err=%v", inventory, err)
	}
	for _, resource := range inventory.Resources {
		for _, variant := range resource.Variants {
			if len(variant.Vary) != 2 {
				t.Fatalf("old-mode record survived the switch: %+v", variant)
			}
		}
	}
}

// A late old-mode response must not re-enable the old mode after the switch.
func TestProxyLateOldModeResponseKeepsNewMode(t *testing.T) {
	clock := observe.NewClock(epoch)
	fixture := newModeFixture(clock)
	origin := httptest.NewServer(http.HandlerFunc(fixture.handler))
	defer origin.Close()
	h := startWithTimeout(t, t.TempDir(), origin.URL, clock, 30*time.Second)

	en := modeHeaders("Accept-Language", "en")
	expect(t, ask(t, h, "GET", "/article", en), 200, "MISS", "old-mode:en")

	// Hold an old-mode request in the origin. Its language is unseeded, so it
	// is a genuine vary-miss fetch rather than a cache hit.
	lateLang := modeHeaders("Accept-Language", "it")
	held := fixture.holdTarget("/article")
	lateDone := make(chan result, 1)
	go func() {
		lateDone <- ask(t, h, "GET", "/article", lateLang)
	}()
	select {
	case <-held.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("held request never reached the origin")
	}

	fixture.setExpanded(true)
	gzipDe := modeHeaders("Accept-Language", "de", "Accept-Encoding", "gzip")
	expect(t, ask(t, h, "GET", "/article", gzipDe), 200, "MISS", "new-mode:de:gzip")

	// Release the held old-mode response. It is delivered to its own caller but
	// must not be stored or resurrect the old field set.
	fixture.release("/article")
	late := <-lateDone
	if late.code != 200 || string(late.body) != "old-mode:it" ||
		late.header.Get("X-Varydock-Cache") != "MISS" {
		t.Fatalf("late response: code=%d cache=%q body=%q", late.code, late.header.Get("X-Varydock-Cache"), late.body)
	}

	// Old mode remains unselectable; the new mode still serves hits.
	expect(t, ask(t, h, "GET", "/article", gzipDe), 200, "HIT", "new-mode:de:gzip")
	reader, err := store.Inspect(h.root)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := reader.Manifests()
	if err != nil || len(manifests) != 1 {
		t.Fatalf("manifests: %v %v", manifests, err)
	}
	for _, record := range manifests[0].Records {
		if got := record.Identity.FieldNames(); len(got) != 2 {
			t.Fatalf("old mode resurrected: %v", got)
		}
	}
}

// Interrupting the publication before the manifest rename leaves a complete
// old-mode state; reopening shows no partial new mode.
func TestProxyInterruptedSwitchReopensWhole(t *testing.T) {
	clock := observe.NewClock(epoch)
	fixture := newModeFixture(clock)
	origin := httptest.NewServer(http.HandlerFunc(fixture.handler))
	defer origin.Close()
	root := t.TempDir()
	first := start(t, root, origin.URL, clock)

	en := modeHeaders("Accept-Language", "en")
	expect(t, ask(t, first, "GET", "/article", en), 200, "MISS", "old-mode:en")

	fixture.setExpanded(true)
	gzipDe := modeHeaders("Accept-Language", "de", "Accept-Encoding", "gzip")
	if err := first.fault.Arm(observe.FaultSpec{
		Point: store.BeforeManifest, Action: observe.InjectError, Kind: "publish", Target: "/article",
	}); err != nil {
		t.Fatal(err)
	}
	// The origin body is delivered even though the switch publication failed.
	expect(t, ask(t, first, "GET", "/article", gzipDe), 200, "MISS", "new-mode:de:gzip")

	reader, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := reader.Manifests()
	if err != nil || len(manifests) != 1 || len(manifests[0].Records) != 1 {
		t.Fatalf("state after interruption: %v %v", manifests, err)
	}
	if got := manifests[0].Records[0].Identity.FieldNames(); len(got) != 1 {
		t.Fatalf("partial new mode visible before reopen: %v", got)
	}
	// Within the same process the complete old mode still answers hits; the
	// interrupted switch never removed or shadowed it.
	expect(t, ask(t, first, "GET", "/article", en), 200, "HIT", "old-mode:en")
	first.stop()

	// Reopen with the writer still in expanded mode: only complete modes exist,
	// and the next new-mode request performs the switch cleanly.
	second := start(t, root, origin.URL, clock)
	expect(t, ask(t, second, "GET", "/article", gzipDe), 200, "MISS", "new-mode:de:gzip")
	expect(t, ask(t, second, "GET", "/article", gzipDe), 200, "HIT", "new-mode:de:gzip")
}
