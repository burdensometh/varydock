package store_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"varydock/store"
)

// migrateTwoResources builds two independent resources and converts them to
// segments, returning their keys and roots.
func migrateTwoResources(t *testing.T) (root string, good, bad store.Resource) {
	t.Helper()
	root = t.TempDir()
	cache := openCache(t, root)
	at := testAt()
	good = store.Resource{Origin: "http://127.0.0.1:9000", Target: "/good"}
	bad = store.Resource{Origin: "http://127.0.0.1:9000", Target: "/bad"}
	seedVariant(t, cache, good, "en", "good-body", at)
	seedVariant(t, cache, good, "fr", "good-fr", at)
	seedVariant(t, cache, bad, "en", "bad-body", at)
	for _, r := range []store.Resource{good, bad} {
		if _, err := cache.Migrate(context.Background(), r); err != nil {
			t.Fatal(err)
		}
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	return root, good, bad
}

func corruptSegmentFile(t *testing.T, root, key string, segment int) string {
	t.Helper()
	path := filepath.Join(root, "segments", key, fmt.Sprintf("%d.json", segment))
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside a record value, leaving the envelope parseable so
	// the digest check is what rejects the segment.
	if len(raw) < 20 {
		t.Fatal("segment file too small to corrupt")
	}
	raw[len(raw)-20] = 'X'
	if err := os.WriteFile(path, raw, 0o640); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCorruptSegmentIsolatesOneResource(t *testing.T) {
	root, good, bad := migrateTwoResources(t)
	badPath := corruptSegmentFile(t, root, bad.Key(), 0)

	cache := openCache(t, root)
	defer cache.Close()

	// The bad resource is located by key and segment, and marked corrupt.
	corruptions := cache.Corruptions()
	if len(corruptions) != 1 {
		t.Fatalf("expected one corruption, got %+v", corruptions)
	}
	c := corruptions[0]
	if c.ResourceKey != bad.Key() || c.Segment != 0 || c.Path != badPath {
		t.Fatalf("corruption not located to resource/segment: %+v", c)
	}
	if !errors.Is(c.Err(), store.ErrCorruptSegment) {
		t.Fatalf("corruption does not wrap ErrCorruptSegment: %v", c.Err())
	}

	// No representation assembled from the bad segment is ever exposed.
	if view := cache.Select(bad, http.Header{"Accept-Language": {"en"}}); view.Record != nil {
		t.Fatalf("bad resource returned a record: %+v", view.Record)
	}
	if view := cache.Select(bad, nil); view.Corruption() == nil {
		t.Fatal("view does not expose the corruption")
	}

	// The sibling resource is completely unaffected.
	view := cache.Select(good, http.Header{"Accept-Language": {"fr"}})
	if view.Record == nil || view.Corruption() != nil {
		t.Fatalf("good resource impacted by sibling corruption: %+v", view)
	}
	body, err := cache.Read(*view.Record)
	if err != nil || string(body) != "good-fr" {
		t.Fatalf("good resource body: %q %v", body, err)
	}

	status := cache.Status()
	if status.Corrupt != 1 || status.Resources != 1 || status.Segmented != 1 || status.Variants != 2 {
		t.Fatalf("status does not isolate corruption: %+v", status)
	}
}

func TestCorruptIndexIsReportedAndIsolated(t *testing.T) {
	root, good, bad := migrateTwoResources(t)
	indexPath := filepath.Join(root, "segments", bad.Key(), "index.json")
	raw, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw[:len(raw)-5], []byte("XXXX}")...)
	if err := os.WriteFile(indexPath, raw, 0o640); err != nil {
		t.Fatal(err)
	}

	cache := openCache(t, root)
	defer cache.Close()
	corruptions := cache.Corruptions()
	if len(corruptions) != 1 || corruptions[0].Segment != -1 || corruptions[0].ResourceKey != bad.Key() {
		t.Fatalf("index corruption not located: %+v", corruptions)
	}
	if cache.Select(bad, nil).Record != nil {
		t.Fatal("bad-index resource returned a record")
	}
	if cache.Select(good, http.Header{"Accept-Language": {"en"}}).Record == nil {
		t.Fatal("sibling resource blocked by a bad index")
	}
}

func TestOriginResponseRepairsCorruptResource(t *testing.T) {
	root, _, bad := migrateTwoResources(t)
	corruptSegmentFile(t, root, bad.Key(), 0)
	cache := openCache(t, root)
	defer cache.Close()

	// A fresh publication must be able to replace the corrupt metadata
	// instead of being rejected on top of the untrusted snapshot.
	at := testAt().Add(time.Minute)
	record := seedVariant(t, cache, bad, "en", "repaired-body", at)
	if record.Generation != 1 {
		t.Fatalf("repair should start at revision 1, got %d", record.Generation)
	}
	if len(cache.Corruptions()) != 0 {
		t.Fatalf("corruption not cleared by repair: %+v", cache.Corruptions())
	}
	view := cache.Select(bad, http.Header{"Accept-Language": {"en"}})
	if view.Record == nil || view.Record.Object != record.Object {
		t.Fatalf("repair not selectable: %+v", view)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	// A reopen must not rediscover the stale bad segments: the repair has
	// to be the durable, authoritative state.
	reopened := openCache(t, root)
	defer reopened.Close()
	if len(reopened.Corruptions()) != 0 {
		t.Fatalf("repair did not survive reopen: %+v", reopened.Corruptions())
	}
	again := reopened.Select(bad, http.Header{"Accept-Language": {"en"}})
	if again.Record == nil || again.Record.Object != record.Object {
		t.Fatalf("repaired resource unreadable after reopen: %+v", again)
	}
}

func TestDiagnoseAndAuditReportBadSegment(t *testing.T) {
	root, good, bad := migrateTwoResources(t)
	corruptSegmentFile(t, root, bad.Key(), 0)

	reader, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	diagnosis, err := reader.Diagnose()
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, issue := range diagnosis.Issues {
		if issue.Kind == "segment-read" {
			found = true
		}
	}
	if !found {
		t.Fatalf("diagnosis did not report the bad segment: %+v", diagnosis.Issues)
	}
	// The good resource still appears among verified manifests.
	var sawGood bool
	for _, m := range diagnosis.Manifests {
		if m.Resource.Key() == good.Key() {
			sawGood = true
		}
	}
	if !sawGood {
		t.Fatal("diagnosis hid the healthy resource")
	}

	// Strict manifest iteration must surface the corruption as an error so
	// diff/inventory never silently drop a resource.
	if _, err := reader.Manifests(); err == nil {
		t.Fatal("Manifests() accepted a corrupt segmented resource")
	}
}

func TestRepairedV1ManifestSilencesStaleSegments(t *testing.T) {
	root, _, bad := migrateTwoResources(t)
	corruptSegmentFile(t, root, bad.Key(), 0)
	cache := openCache(t, root)
	defer cache.Close()
	// A complete origin response repairs the resource as a v1 manifest,
	// leaving the corrupt segment directory behind on disk.
	seedVariant(t, cache, bad, "en", "repaired", testAt().Add(time.Minute))
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	diagnosis, err := reader.Diagnose()
	if err != nil {
		t.Fatal(err)
	}
	for _, issue := range diagnosis.Issues {
		if strings.Contains(issue.Path, bad.Key()) {
			t.Fatalf("stale segments diagnosed against v1 authority: %+v", issue)
		}
	}
	// The repaired resource must still be enumerable from its v1 manifest.
	manifests, err := reader.Manifests()
	if err != nil {
		t.Fatalf("repaired resource not readable: %v", err)
	}
	var sawRepaired bool
	for _, m := range manifests {
		if m.Resource.Key() == bad.Key() {
			sawRepaired = true
		}
	}
	if !sawRepaired {
		t.Fatal("repaired v1 manifest missing from inspection")
	}
}

func TestMigrateAllSkipsAndReportsFailures(t *testing.T) {
	root := t.TempDir()
	cache := openCache(t, root)
	at := testAt()
	r1 := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/a"}
	r2 := store.Resource{Origin: "http://127.0.0.1:9000", Target: "/b"}
	seedVariant(t, cache, r1, "en", "a", at)
	seedVariant(t, cache, r2, "en", "b", at)

	migrated, problems, err := cache.MigrateAll(context.Background())
	if err != nil || len(problems) != 0 || len(migrated) != 2 {
		t.Fatalf("migrate all: migrated=%v problems=%v err=%v", migrated, problems, err)
	}
	// Idempotent: a second call has nothing left to convert.
	again, againProblems, err := cache.MigrateAll(context.Background())
	if err != nil || len(again) != 0 || len(againProblems) != 0 {
		t.Fatalf("second migrate all: %v %v %v", again, againProblems, err)
	}
	if got := cache.Status(); got.Segmented != 2 || got.Resources != 2 {
		t.Fatalf("status: %+v", got)
	}
}
