package store_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"varydock/policy"
	"varydock/store"
	"varydock/variant"
)

var publishClock = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

func languageChange(lang string, at time.Time) (store.Change, error) {
	request := http.Header{}
	if lang != "" {
		request.Set("Accept-Language", lang)
	}
	id, err := variant.Capture([]string{"Accept-Language"}, request)
	if err != nil {
		return store.Change{}, err
	}
	return store.Change{
		Identity: id,
		Header:   http.Header{"Vary": {"Accept-Language"}, "Cache-Control": {"max-age=30"}},
		Timing:   policy.Timing{Sent: at, Received: at},
	}, nil
}

func selectLanguage(cache *store.Cache, resource store.Resource, lang string) store.View {
	header := http.Header{}
	if lang != "" {
		header.Set("Accept-Language", lang)
	}
	return cache.Select(resource, header)
}

// Body publication and metadata refresh share one commit contract: each
// write is conflict-checked against the representation generation the
// caller read, independent variants stay writable, and the receipt reports
// how far the commit advanced.
func TestSharedCommitContract(t *testing.T) {
	at := publishClock
	cache, err := store.Open(store.Config{Root: t.TempDir(), Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	ctx := context.Background()
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/doc"}
	changeEn, err := languageChange("en", at)
	if err != nil {
		t.Fatal(err)
	}
	changeFr, err := languageChange("fr", at)
	if err != nil {
		t.Fatal(err)
	}

	staleEn := selectLanguage(cache, resource, "en")
	first, err := cache.Publish(ctx, staleEn, changeEn, []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	if first.State() != store.Durable || first.Record.Generation != 1 {
		t.Fatalf("first publication %+v", first)
	}
	frView := selectLanguage(cache, resource, "fr")
	second, err := cache.Publish(ctx, selectLanguage(cache, resource, "en"), changeEn, []byte("two"))
	if err != nil {
		t.Fatal(err)
	}

	// The fr view read no fr generation, and the concurrent en publication
	// does not block an independent variant.
	third, err := cache.Publish(ctx, frView, changeFr, []byte("trois"))
	if err != nil {
		t.Fatalf("independent variant: %v", err)
	}
	if third.Record.Generation != 3 || third.Record.Object == second.Record.Object {
		t.Fatalf("independent publication %+v", third)
	}

	// A body publication is checked against the generation it read.
	if _, err := cache.Publish(ctx, staleEn, changeEn, []byte("three")); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale publication: %v", err)
	}

	// A metadata refresh reuses the persisted body and follows the same
	// contract.
	viewEn := selectLanguage(cache, resource, "en")
	if viewEn.Record == nil || viewEn.Record.Generation != 2 {
		t.Fatalf("selection %+v", viewEn.Record)
	}
	refreshed, err := cache.Refresh(ctx, viewEn, http.Header{
		"Vary":          {"Accept-Language"},
		"Cache-Control": {"max-age=60"},
		"Etag":          {`"v2"`},
	}, policy.Timing{Sent: at, Received: at})
	if err != nil {
		t.Fatal(err)
	}
	if refreshed.State() != store.Durable || refreshed.Record.Generation != 4 {
		t.Fatalf("refresh %+v", refreshed)
	}
	if refreshed.Record.Object != second.Record.Object {
		t.Fatalf("refresh replaced the body: %+v", refreshed.Record.Object)
	}

	// The refresh is checked against the generation it read as well.
	if _, err := cache.Refresh(ctx, viewEn, refreshed.Record.Header, refreshed.Record.Timing); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale refresh: %v", err)
	}
	if _, err := cache.Refresh(ctx, store.View{Resource: resource}, refreshed.Record.Header, refreshed.Record.Timing); err == nil {
		t.Fatal("refresh without a selection was accepted")
	}

	status := cache.Status()
	if status.Writes != 3 || status.MetadataUpdates != 1 || status.Conflicts != 2 {
		t.Fatalf("counters %+v", status)
	}
	if got := (store.Receipt{}).State(); got != store.Uncommitted {
		t.Fatalf("empty receipt state %v", got)
	}
}
