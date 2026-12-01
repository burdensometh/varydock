package store_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"varydock/policy"
	"varydock/store"
	"varydock/variant"
)

var budgetAt = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

func publishText(t testing.TB, cache *store.Cache, resource store.Resource, lang, text string) (*store.Record, error) {
	t.Helper()
	h := http.Header{}
	if lang != "" {
		h.Set("Accept-Language", lang)
	}
	id, err := variant.Capture([]string{"Accept-Language"}, h)
	if err != nil {
		t.Fatal(err)
	}
	change := store.Change{Identity: id,
		Header: http.Header{"Vary": {"Accept-Language"}, "Cache-Control": {"max-age=30"},
			"Date": {budgetAt.Format(http.TimeFormat)}},
		Timing: policy.Timing{Sent: budgetAt, Received: budgetAt}}
	receipt, err := cache.Publish(context.Background(), cache.Select(resource, h), change, []byte(text))
	if err != nil {
		return nil, err
	}
	return receipt.Record, nil
}

func TestTotalBytesChargedOnceAcrossResources(t *testing.T) {
	cache, err := store.Open(store.Config{Root: t.TempDir(), MaxTotalBytes: 10,
		Now: func() time.Time { return budgetAt }})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	a := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/a"}
	b := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/b"}
	if _, err := publishText(t, cache, a, "en", "shared"); err != nil {
		t.Fatal(err)
	}
	if _, err := publishText(t, cache, a, "fr", "shared"); err != nil {
		t.Fatal(err)
	}
	// A second resource reusing the same digest must not be charged again.
	if _, err := publishText(t, cache, b, "en", "shared"); err != nil {
		t.Fatal(err)
	}
	if got := cache.Status(); got.ActiveObjects != 1 || got.ActiveBytes != 6 {
		t.Fatalf("shared body was charged more than once: %+v", got)
	}
	// New bytes that fit: 6 + 4 = 10.
	if _, err := publishText(t, cache, b, "fr", "more"); err != nil {
		t.Fatal(err)
	}
	// Any further distinct body would exceed the total.
	if _, err := publishText(t, cache, b, "de", "extra"); !errors.Is(err, store.ErrCapacity) {
		t.Fatalf("over-limit publish: %v", err)
	}
	if got := cache.Status(); got.CapacityRejections != 1 || got.ActiveBytes != 10 {
		t.Fatalf("status after rejection: %+v", got)
	}
}

func TestReplacementReleasesOldObject(t *testing.T) {
	cache, err := store.Open(store.Config{Root: t.TempDir(), MaxTotalBytes: 8,
		Now: func() time.Time { return budgetAt }})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	a := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/a"}
	if _, err := publishText(t, cache, a, "en", "12345678"); err != nil {
		t.Fatal(err)
	}
	// Replacing the only reference releases the old body before charging.
	if _, err := publishText(t, cache, a, "en", "abcdefgh"); err != nil {
		t.Fatalf("replacement at the limit: %v", err)
	}
	if got := cache.Status(); got.ActiveObjects != 1 || got.ActiveBytes != 8 {
		t.Fatal(got)
	}
	// The old object is no longer active and can be collected.
	removed, err := cache.Collect(true)
	if err != nil || len(removed.Removed) != 1 {
		t.Fatalf("collection %+v, %v", removed, err)
	}
}

func TestConcurrentPublishersShareTotalLimit(t *testing.T) {
	cache, err := store.Open(store.Config{Root: t.TempDir(), MaxTotalBytes: 10,
		Now: func() time.Time { return budgetAt }})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted, rejected := 0, 0
	for i, target := range []string{"/a", "/b", "/c", "/d", "/e"} {
		wg.Add(1)
		go func(i int, target string) {
			defer wg.Done()
			resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: target}
			_, err := publishText(t, cache, resource, "en", string(rune('A'+i))+"234567890")
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				accepted++
			case errors.Is(err, store.ErrCapacity):
				rejected++
			default:
				t.Errorf("publish %s: %v", target, err)
			}
		}(i, target)
	}
	wg.Wait()
	if accepted != 1 || rejected != 4 {
		t.Fatalf("accepted=%d rejected=%d", accepted, rejected)
	}
	if got := cache.Status(); got.ActiveBytes > 10 || got.CapacityRejections != 4 {
		t.Fatalf("limit not held: %+v", got)
	}
}

func TestReopenAboveLimitAllowsOnlyHoldingOrReducing(t *testing.T) {
	root := t.TempDir()
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/old"}
	unlimited, err := store.Open(store.Config{Root: root, Now: func() time.Time { return budgetAt }})
	if err != nil {
		t.Fatal(err)
	}
	// Three 5-byte bodies under two languages; seed an over-limit directory.
	if _, err := publishText(t, unlimited, resource, "en", "en-00"); err != nil {
		t.Fatal(err)
	}
	if _, err := publishText(t, unlimited, resource, "fr", "fr-00"); err != nil {
		t.Fatal(err)
	}
	if err := unlimited.Close(); err != nil {
		t.Fatal(err)
	}

	cache, err := store.Open(store.Config{Root: root, MaxTotalBytes: 8,
		Now: func() time.Time { return budgetAt }})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	// Existing representations stay usable above the configured limit.
	view := cache.Select(resource, http.Header{"Accept-Language": {"en"}})
	if view.Record == nil {
		t.Fatal("old representation was discarded on reopen")
	}
	if body, err := cache.Read(*view.Record); err != nil || string(body) != "en-00" {
		t.Fatalf("read old body %q: %v", body, err)
	}
	// A write that would raise the total is refused even though it is smaller
	// than an individual object already stored.
	if _, err := publishText(t, cache, resource, "de", "de-00"); !errors.Is(err, store.ErrCapacity) {
		t.Fatalf("writes above the reopened total were allowed: %v", err)
	}
	// Replacing one 5-byte body with a 3-byte body lowers the total, so it is
	// allowed and keeps decreasing the standing total.
	if _, err := publishText(t, cache, resource, "en", "en0"); err != nil {
		t.Fatalf("reduction was refused: %v", err)
	}
	if got := cache.Status(); got.ActiveBytes != 8 {
		t.Fatalf("reduction did not lower the total: %+v", got)
	}
	// Now exactly at the limit; any addition is refused, another reduction works.
	if _, err := publishText(t, cache, resource, "es", "es-00"); !errors.Is(err, store.ErrCapacity) {
		t.Fatalf("addition at the limit was allowed: %v", err)
	}
	if _, err := publishText(t, cache, resource, "fr", "f"); err != nil {
		t.Fatalf("further reduction was refused: %v", err)
	}
}
