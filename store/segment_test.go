package store_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"varydock/policy"
	"varydock/store"
	"varydock/variant"
)

func testAt() time.Time { return time.Date(2026, 9, 4, 12, 0, 0, 0, time.UTC) }

func seedVariant(t *testing.T, cache *store.Cache, resource store.Resource, lang, body string, at time.Time) store.Record {
	t.Helper()
	h := http.Header{"Accept-Language": {lang}}
	id, err := variant.Capture([]string{"Accept-Language"}, h)
	if err != nil {
		t.Fatal(err)
	}
	header := http.Header{"Vary": {"Accept-Language"}, "Cache-Control": {"max-age=60"},
		"Date": {at.Format(http.TimeFormat)}}
	change := store.Change{Identity: id, Header: header, Timing: policy.Timing{Sent: at, Received: at}}
	receipt, err := cache.Publish(context.Background(), cache.Select(resource, h), change, []byte(body))
	if err != nil {
		t.Fatalf("publish %s: %v", lang, err)
	}
	return *receipt.Record
}

func openCache(t *testing.T, root string) *store.Cache {
	t.Helper()
	at := testAt()
	cache, err := store.Open(store.Config{Root: root, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	return cache
}

func TestMigratePreservesEveryRepresentation(t *testing.T) {
	root := t.TempDir()
	cache := openCache(t, root)
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/page"}
	at := testAt()
	want := make([]store.Record, 0, 5)
	for i, lang := range []string{"en", "fr", "de", "ja", "es"} {
		want = append(want, seedVariant(t, cache, resource, lang, fmt.Sprintf("body-%s", lang), at.Add(time.Duration(i)*time.Second)))
	}
	// Force several segments by publishing beyond the per-segment capacity
	// is not needed for correctness, but verify multi-segment behavior with
	// a small helper: publish enough variants to cross a segment boundary.
	before := cache.Status()
	if before.Segmented != 0 {
		t.Fatalf("unexpected segmented count: %+v", before)
	}

	receipt, err := cache.Migrate(context.Background(), resource)
	if err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if !receipt.Durable || receipt.Revision != want[len(want)-1].Generation {
		t.Fatalf("migration receipt: %+v", receipt)
	}

	// v1 file must be gone; the segments directory and index must exist.
	key := resource.Key()
	if _, err := os.Stat(filepath.Join(root, "manifests", key+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("v1 manifest still present after migration: %v", err)
	}
	indexPath := filepath.Join(root, "segments", key, "index.json")
	if _, err := os.Stat(indexPath); err != nil {
		t.Fatalf("segment index missing: %v", err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "segments", key))
	if err != nil || len(entries) < 2 {
		t.Fatalf("expected index plus segment files, got %v, %v", entries, err)
	}

	if got := cache.Status(); got.Segmented != 1 || got.Corrupt != 0 || got.Variants != len(want) {
		t.Fatalf("status after migration: %+v", got)
	}

	// Every variant identity, field values and body reference must survive.
	for _, expected := range want {
		lang := expected.Identity.Fields[0].Values[0]
		h := http.Header{"Accept-Language": {lang}}
		view := cache.Select(resource, h)
		if view.Record == nil {
			t.Fatalf("variant missing after migration: %s", expected.Identity.Key)
		}
		if !view.Segmented() {
			t.Fatal("view does not report segmented storage")
		}
		got := *view.Record
		if got.Identity.Key != expected.Identity.Key || got.Generation != expected.Generation ||
			got.Object != expected.Object || !got.Published.Equal(expected.Published) {
			t.Fatalf("record changed by migration:\n got %+v\nwant %+v", got, expected)
		}
		body, err := cache.Read(got)
		if err != nil {
			t.Fatalf("body read after migration: %v", err)
		}
		if wantBody := fmt.Sprintf("body-%s", expected.Identity.Fields[0].Values[0]); string(body) != wantBody {
			t.Fatalf("body changed by migration: got %q want %q", body, wantBody)
		}
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: the segmented resource must load without any v1 manifest.
	reopened := openCache(t, root)
	defer reopened.Close()
	view := reopened.Select(resource, http.Header{"Accept-Language": {"fr"}})
	if view.Record == nil || view.Record.Generation != want[1].Generation {
		t.Fatalf("reopened segmented read failed: %+v", view)
	}
	if got := reopened.Status(); got.Segmented != 1 || got.Resources != 1 {
		t.Fatalf("reopened status: %+v", got)
	}
}

func TestMigrationIsResumableAcrossReopen(t *testing.T) {
	root := t.TempDir()
	cache := openCache(t, root)
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/resume"}
	at := testAt()
	seedVariant(t, cache, resource, "en", "one", at)
	seedVariant(t, cache, resource, "fr", "two", at)
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}

	// Convert, then recreate the exact interrupted state: published v2
	// segments plus a leftover v1 manifest (the removal that normally ends
	// the migration was lost).
	cache = openCache(t, root)
	if _, err := cache.Migrate(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	stale := t.TempDir()
	staleCache := openCache(t, stale)
	seedVariant(t, staleCache, resource, "en", "one", at)
	seedVariant(t, staleCache, resource, "fr", "two", at)
	if err := staleCache.Close(); err != nil {
		t.Fatal(err)
	}
	v1Name := resource.Key() + ".json"
	original, err := os.ReadFile(filepath.Join(stale, "manifests", v1Name))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "manifests", v1Name), original, 0o640); err != nil {
		t.Fatal(err)
	}

	reopened := openCache(t, root)
	defer reopened.Close()
	// v2 already authoritative: the resource reads segmented despite the
	// leftover v1 file.
	view := reopened.Select(resource, http.Header{"Accept-Language": {"en"}})
	if view.Record == nil || !view.Segmented() {
		t.Fatalf("expected segmented view, got %+v", view)
	}
	// Completing the same migration is idempotent and cleans the v1 copy.
	if _, err := reopened.Migrate(context.Background(), resource); err != nil {
		t.Fatalf("resume migration: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "manifests", v1Name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale v1 manifest not removed: %v", err)
	}
	if got := reopened.Status(); got.Segmented != 1 || got.Corrupt != 0 {
		t.Fatalf("status: %+v", got)
	}
}

func TestSegmentWritesStaySegmented(t *testing.T) {
	root := t.TempDir()
	cache := openCache(t, root)
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/growing"}
	at := testAt()
	seedVariant(t, cache, resource, "en", "one", at)
	if _, err := cache.Migrate(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	// A later publication on a segmented resource must keep the v2 format.
	seedVariant(t, cache, resource, "fr", "two", at.Add(time.Second))
	if got := cache.Status(); got.Segmented != 1 {
		t.Fatalf("publication left the v1 format: %+v", got)
	}
	if _, err := os.Stat(filepath.Join(root, "manifests", resource.Key()+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a v1 manifest reappeared after a segmented publication")
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCache(t, root)
	defer reopened.Close()
	for _, lang := range []string{"en", "fr"} {
		if reopened.Select(resource, http.Header{"Accept-Language": {lang}}).Record == nil {
			t.Fatalf("variant %s lost after reopen", lang)
		}
	}
}

func TestRetireEmptiesSegmentedResource(t *testing.T) {
	root := t.TempDir()
	cache := openCache(t, root)
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/retire"}
	at := testAt()
	seedVariant(t, cache, resource, "en", "only", at)
	if _, err := cache.Migrate(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	view := cache.Select(resource, nil)
	receipt, err := cache.Retire(context.Background(), view)
	if err != nil || receipt.Revision == 0 {
		t.Fatalf("retire: %+v %v", receipt, err)
	}
	if cache.Select(resource, nil).Record != nil {
		t.Fatal("retired resource still returns a record")
	}
	if _, err := os.Stat(filepath.Join(root, "segments", resource.Key())); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stale segment directory left behind after retire")
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCache(t, root)
	defer reopened.Close()
	if reopened.Select(resource, nil).Record != nil {
		t.Fatal("retirement did not survive reopen")
	}
}

func TestRemoveKeepsSegmentedFormat(t *testing.T) {
	root := t.TempDir()
	cache := openCache(t, root)
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/shrink"}
	at := testAt()
	seedVariant(t, cache, resource, "en", "one", at)
	seedVariant(t, cache, resource, "fr", "two", at)
	if _, err := cache.Migrate(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	view := cache.Select(resource, http.Header{"Accept-Language": {"fr"}})
	if _, err := cache.Remove(context.Background(), view); err != nil {
		t.Fatal(err)
	}
	if got := cache.Status(); got.Segmented != 1 || got.Variants != 1 {
		t.Fatalf("remove changed format or count: %+v", got)
	}
	if _, err := os.Stat(filepath.Join(root, "manifests", resource.Key()+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("remove downgraded the resource to a v1 manifest")
	}
	if cache.Select(resource, http.Header{"Accept-Language": {"en"}}).Record == nil {
		t.Fatal("remaining variant lost after remove")
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCache(t, root)
	defer reopened.Close()
	if reopened.Select(resource, http.Header{"Accept-Language": {"en"}}).Record == nil {
		t.Fatal("remove result did not survive reopen")
	}
}

func TestCheckpointPreservesSegmentEncoding(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "state")
	saved := filepath.Join(parent, "saved")
	cache := openCache(t, root)
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/file"}
	at := testAt()
	seedVariant(t, cache, resource, "en", "chapter1", at)
	if _, err := cache.Migrate(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	receipt, err := store.FreezeV1(context.Background(), store.CheckpointOptions{Source: root, Destination: saved})
	if err != nil || !receipt.Durable || receipt.Manifests != 1 {
		t.Fatalf("checkpoint: %+v %v", receipt, err)
	}
	key := resource.Key()
	if _, err := os.Stat(filepath.Join(saved, "segments", key, "index.json")); err != nil {
		t.Fatalf("checkpoint did not preserve segment index: %v", err)
	}
	if _, err := os.Stat(filepath.Join(saved, "segments", key, "0.json")); err != nil {
		t.Fatalf("checkpoint did not preserve segment file: %v", err)
	}
	reopened := openCache(t, saved)
	defer reopened.Close()
	view := reopened.Select(resource, http.Header{"Accept-Language": {"en"}})
	if view.Record == nil || !view.Segmented() {
		t.Fatalf("checkpoint lost segmented representation: %+v", view)
	}
	body, err := reopened.Read(*view.Record)
	if err != nil || string(body) != "chapter1" {
		t.Fatalf("checkpoint body: %q %v", body, err)
	}
}

func TestMultiSegmentManifestAcrossBoundary(t *testing.T) {
	root := t.TempDir()
	cache := openCache(t, root)
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/wide"}
	at := testAt()
	const total = store.RecordsPerSegment + 7
	for i := 0; i < total; i++ {
		lang := fmt.Sprintf("lang-%03d", i)
		seedVariant(t, cache, resource, lang, fmt.Sprintf("body-%03d", i), at.Add(time.Duration(i)*time.Second))
	}
	if _, err := cache.Migrate(context.Background(), resource); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "segments", resource.Key()))
	if err != nil {
		t.Fatal(err)
	}
	var segmentFiles int
	for _, e := range entries {
		if e.Name() != "index.json" {
			segmentFiles++
		}
	}
	if segmentFiles != 2 {
		t.Fatalf("expected 2 segment files, got %d", segmentFiles)
	}
	if got := cache.Status(); got.Variants != total || got.Segmented != 1 {
		t.Fatalf("status: %+v", got)
	}
	// Every variant across both segments remains selectable with its body.
	for i := 0; i < total; i++ {
		lang := fmt.Sprintf("lang-%03d", i)
		view := cache.Select(resource, http.Header{"Accept-Language": {lang}})
		if view.Record == nil {
			t.Fatalf("variant %s missing", lang)
		}
		body, err := cache.Read(*view.Record)
		if err != nil || string(body) != fmt.Sprintf("body-%03d", i) {
			t.Fatalf("variant %s body: %q %v", lang, body, err)
		}
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCache(t, root)
	defer reopened.Close()
	if got := reopened.Status(); got.Variants != total || got.Corrupt != 0 {
		t.Fatalf("reopened multi-segment status: %+v", got)
	}
	// A second migrate is a no-op that reuses verified segments.
	if _, err := reopened.Migrate(context.Background(), resource); err != nil {
		t.Fatalf("idempotent migrate: %v", err)
	}
}

func TestMigrationFaultIsResumable(t *testing.T) {
	root := t.TempDir()
	at := testAt()
	faults := newFaultHook(t)
	cache, err := store.Open(store.Config{Root: root, Now: func() time.Time { return at }, Hook: faults.hook})
	if err != nil {
		t.Fatal(err)
	}
	resource := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/faulty"}
	seedVariant(t, cache, resource, "en", "one", at)
	seedVariant(t, cache, resource, "fr", "two", at)

	// Arm a one-shot failure at the index publication. Segment files are
	// already durable; only the atomic index rename is blocked.
	faults.arm(store.BeforeManifest, "migrate", "")
	if _, err := cache.Migrate(context.Background(), resource); err == nil {
		t.Fatal("expected injected migration failure")
	}
	// The v1 manifest must still be fully readable after the interruption.
	if cache.Select(resource, http.Header{"Accept-Language": {"en"}}).Record == nil {
		t.Fatal("v1 resource became unreadable during an interrupted migration")
	}
	// Retrying completes the same migration, reusing the durable segments.
	faults.disarm()
	if _, err := cache.Migrate(context.Background(), resource); err != nil {
		t.Fatalf("resume after fault: %v", err)
	}
	if got := cache.Status(); got.Segmented != 1 || got.Corrupt != 0 {
		t.Fatalf("status after resume: %+v", got)
	}
	if cache.Select(resource, http.Header{"Accept-Language": {"fr"}}).Record == nil {
		t.Fatal("variant lost across faulted migration")
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCache(t, root)
	defer reopened.Close()
	if reopened.Select(resource, http.Header{"Accept-Language": {"en"}}).Record == nil {
		t.Fatal("faulted migration result did not survive reopen")
	}
}
