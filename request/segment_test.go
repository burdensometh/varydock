package request_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"varydock/observe"
	"varydock/store"
)

// seedAndMigrate populates /corrupt through the proxy, then converts it to
// v2 segments and corrupts the given segment file on disk.
func seedAndMigrate(t *testing.T, h *harness, originURL string) (string, string) {
	t.Helper()
	resource := store.Resource{Origin: originURL, Target: "/corrupt"}
	en := http.Header{"Accept-Language": {"en"}}
	expect(t, ask(t, h, "GET", "/corrupt", en), 200, "MISS", "/corrupt:en:1")
	expect(t, ask(t, h, "GET", "/corrupt", en), 200, "HIT", "/corrupt:en:1")
	if _, err := h.cache.Migrate(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	key := resource.Key()
	path := filepath.Join(h.root, "segments", key, "0.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-20] = 'X'
	if err := os.WriteFile(path, raw, 0o640); err != nil {
		t.Fatal(err)
	}
	return key, path
}

func TestCorruptSegmentFallsBackToOrigin(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	root := t.TempDir()
	h := start(t, root, origin.URL, clock)
	seedAndMigrate(t, h, origin.URL)
	callsBefore := len(f.seen())

	// Reopen so the corruption is detected during load.
	h.stop()
	h = start(t, root, origin.URL, clock)
	if len(h.cache.Corruptions()) != 1 {
		t.Fatalf("expected one corrupt resource, got %+v", h.cache.Corruptions())
	}

	// A normal GET must not serve the bad representation; it re-fetches and
	// repopulates the resource from the origin.
	en := http.Header{"Accept-Language": {"en"}}
	res := ask(t, h, "GET", "/corrupt", en)
	expect(t, res, 200, "MISS", "/corrupt:en:1")
	calls := f.seen()
	if len(calls) != callsBefore+1 {
		t.Fatalf("expected exactly one origin fallback call, got %d total", len(calls))
	}
	// After repair the resource serves hits again and no corruption remains.
	expect(t, ask(t, h, "GET", "/corrupt", en), 200, "HIT", "/corrupt:en:1")
	if len(h.cache.Corruptions()) != 0 {
		t.Fatalf("corruption not cleared: %+v", h.cache.Corruptions())
	}
}

func TestCorruptSegmentOnlyIfCachedMakesNoOriginCall(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	root := t.TempDir()
	h := start(t, root, origin.URL, clock)
	seedAndMigrate(t, h, origin.URL)
	h.stop()
	h = start(t, root, origin.URL, clock)
	callsBefore := len(f.seen())

	// only-if-cached on a corrupt resource fails closed with 504 and must
	// never contact the origin.
	only := http.Header{"Cache-Control": {"only-if-cached"}, "Accept-Language": {"en"}}
	res := ask(t, h, "GET", "/corrupt", only)
	if res.code != http.StatusGatewayTimeout {
		t.Fatalf("status=%d, want 504", res.code)
	}
	if got := res.header.Get("X-Varydock-Cache"); got != string(observe.Unavailable) {
		t.Fatalf("outcome=%q, want UNAVAILABLE", got)
	}
	if len(f.seen()) != callsBefore {
		t.Fatalf("only-if-cached issued an origin call: %+v", f.seen()[callsBefore:])
	}
}

func TestCorruptSegmentDoesNotAffectSiblingResources(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	root := t.TempDir()
	h := start(t, root, origin.URL, clock)
	corruptRes := store.Resource{Origin: origin.URL, Target: "/corrupt"}
	goodRes := store.Resource{Origin: origin.URL, Target: "/healthy"}
	en := http.Header{"Accept-Language": {"en"}}
	expect(t, ask(t, h, "GET", "/corrupt", en), 200, "MISS", "/corrupt:en:1")
	expect(t, ask(t, h, "GET", "/healthy", en), 200, "MISS", "/healthy:en:1")
	for _, r := range []store.Resource{corruptRes, goodRes} {
		if _, err := h.cache.Migrate(context.Background(), r); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(h.root, "segments", corruptRes.Key(), "0.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[10] = 'X'
	if err := os.WriteFile(path, raw, 0o640); err != nil {
		t.Fatal(err)
	}
	h.stop()
	h = start(t, root, origin.URL, clock)

	// The healthy segmented resource keeps serving from cache with no call.
	callsBefore := len(f.seen())
	expect(t, ask(t, h, "GET", "/healthy", en), 200, "HIT", "/healthy:en:1")
	if len(f.seen()) != callsBefore {
		t.Fatalf("sibling hit triggered an origin call: %v", f.seen())
	}
	// The corrupt resource falls back, independently.
	expect(t, ask(t, h, "GET", "/corrupt", en), 200, "MISS", "/corrupt:en:1")
	if len(f.seen()) != callsBefore+1 {
		t.Fatalf("expected one fallback call, got %v", f.seen())
	}
}

func TestV1RemainsReadableAlongsideSegments(t *testing.T) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	root := t.TempDir()
	h := start(t, root, origin.URL, clock)
	en := http.Header{"Accept-Language": {"en"}}
	// One resource stays on v1, the other converts to v2.
	v1Res := store.Resource{Origin: origin.URL, Target: "/legacy"}
	v2Res := store.Resource{Origin: origin.URL, Target: "/modern"}
	expect(t, ask(t, h, "GET", "/legacy", en), 200, "MISS", "/legacy:en:1")
	expect(t, ask(t, h, "GET", "/modern", en), 200, "MISS", "/modern:en:1")
	if _, err := h.cache.Migrate(context.Background(), v2Res); err != nil {
		t.Fatal(err)
	}
	h.stop()

	// Reopen: both formats load and both resources serve cache hits.
	h = start(t, root, origin.URL, clock)
	status := h.cache.Status()
	if status.Segmented != 1 || status.Resources != 2 {
		t.Fatalf("mixed-format status: %+v", status)
	}
	expect(t, ask(t, h, "GET", "/legacy", en), 200, "HIT", "/legacy:en:1")
	expect(t, ask(t, h, "GET", "/modern", en), 200, "HIT", "/modern:en:1")
	if n := len(f.seen()); n != 2 {
		t.Fatalf("reopen made origin calls: %d", n)
	}
	// The v1 file is genuinely still on disk in its original encoding.
	if _, err := os.Stat(filepath.Join(root, "manifests", v1Res.Key()+".json")); err != nil {
		t.Fatalf("v1 manifest missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "segments", v2Res.Key(), "index.json")); err != nil {
		t.Fatalf("v2 index missing: %v", err)
	}
}
