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

func modeIdentity(t *testing.T, names []string, headers http.Header) variant.Identity {
	t.Helper()
	id, err := variant.Capture(names, headers)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func modeChange(t *testing.T, names []string, headers http.Header, at time.Time, body string) store.Change {
	t.Helper()
	header := http.Header{}
	for _, name := range names {
		header.Add("Vary", name)
	}
	header["Cache-Control"] = []string{"max-age=60"}
	header["Date"] = []string{at.Format(http.TimeFormat)}
	return store.Change{
		Identity: modeIdentity(t, names, headers),
		Header:   header,
		Timing:   policy.Timing{Sent: at, Received: at},
	}
}

func newModeCache(t *testing.T) (*store.Cache, string, store.Resource) {
	t.Helper()
	root := t.TempDir()
	cache, err := store.Open(store.Config{Root: root, Now: func() time.Time { return modeAt }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cache.Close() })
	return cache, root, store.Resource{Origin: "http://127.0.0.1:8000", Target: "/doc"}
}

func mustManifests(t *testing.T, root string) []store.Manifest {
	t.Helper()
	reader, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := reader.Manifests()
	if err != nil {
		t.Fatal(err)
	}
	return manifests
}

var modeAt = time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)

// The first new-mode publication replaces the whole manifest atomically: the
// new body is stored and every old-mode record leaves selection at once.
func TestModeSwitchReplacesAllRecords(t *testing.T) {
	ctx := context.Background()
	cache, root, resource := newModeCache(t)
	en := http.Header{"Accept-Language": {"en"}}
	fr := http.Header{"Accept-Language": {"fr"}}

	oldEn := modeChange(t, []string{"Accept-Language"}, en, modeAt, "old-en")
	if _, err := cache.Publish(ctx, cache.Select(resource, en), oldEn, []byte("old-en")); err != nil {
		t.Fatal(err)
	}
	oldFr := modeChange(t, []string{"Accept-Language"}, fr, modeAt, "old-fr")
	if _, err := cache.Publish(ctx, cache.Select(resource, fr), oldFr, []byte("old-fr")); err != nil {
		t.Fatal(err)
	}
	if got := cache.Status(); got.Variants != 2 || got.Writes != 2 {
		t.Fatalf("seed state: %+v", got)
	}

	// A request captured before the switch selects the old mode.
	before := cache.Select(resource, en)
	if before.Record == nil || before.Record.Identity.Key != oldEn.Identity.Key {
		t.Fatalf("pre-switch selection: %+v", before)
	}

	gzip := http.Header{"Accept-Language": {"en"}, "Accept-Encoding": {"gzip"}}
	switched := modeChange(t, []string{"Accept-Encoding", "Accept-Language"}, gzip, modeAt, "new-en-gzip")
	receipt, err := cache.Publish(ctx, before, switched, []byte("new-en-gzip"))
	if err != nil {
		t.Fatalf("mode switch publish: %v", err)
	}
	if receipt.Revision != 3 || receipt.Record == nil || receipt.Record.Generation != 3 {
		t.Fatalf("switch receipt: %+v", receipt)
	}

	// The new manifest carries exactly one record and the new field set.
	manifests := mustManifests(t, root)
	manifest := manifests[0]
	if manifest.Revision != 3 || len(manifest.Records) != 1 {
		t.Fatalf("manifest after switch: %+v", manifest)
	}
	if !manifest.Records[0].Identity.SameNames(switched.Identity.FieldNames()) {
		t.Fatalf("stored field set: %v", manifest.Records[0].Identity.FieldNames())
	}
	body, err := cache.Read(*receipt.Record)
	if err != nil || string(body) != "new-en-gzip" {
		t.Fatalf("new body %q: %v", body, err)
	}

	// Old mode records no longer participate in selection.
	if view := cache.Select(resource, en); view.Record != nil {
		t.Fatalf("old mode still selectable: %+v", view.Record)
	}
	if view := cache.Select(resource, fr); view.Record != nil {
		t.Fatalf("second old variant still selectable: %+v", view.Record)
	}
	if view := cache.Select(resource, gzip); view.Record == nil ||
		view.Record.Identity.Key != switched.Identity.Key {
		t.Fatalf("new mode not selectable: %+v", view)
	}
}

// A never-stored combination under the new field set must remain a miss so the
// proxy still visits the origin for it.
func TestModeSwitchUnknownCombinationStillMisses(t *testing.T) {
	ctx := context.Background()
	cache, _, resource := newModeCache(t)
	en := http.Header{"Accept-Language": {"en"}}
	old := modeChange(t, []string{"Accept-Language"}, en, modeAt, "old-en")
	if _, err := cache.Publish(ctx, cache.Select(resource, en), old, []byte("old-en")); err != nil {
		t.Fatal(err)
	}

	gzip := http.Header{"Accept-Language": {"en"}, "Accept-Encoding": {"gzip"}}
	next := modeChange(t, []string{"Accept-Encoding", "Accept-Language"}, gzip, modeAt, "new-en-gzip")
	if _, err := cache.Publish(ctx, cache.Select(resource, en), next, []byte("new-en-gzip")); err != nil {
		t.Fatal(err)
	}

	br := http.Header{"Accept-Language": {"en"}, "Accept-Encoding": {"br"}}
	if view := cache.Select(resource, br); view.Record != nil || view.Matches != 0 {
		t.Fatalf("unwritten new combination selected: %+v", view)
	}
	otherLang := http.Header{"Accept-Language": {"fr"}, "Accept-Encoding": {"gzip"}}
	if view := cache.Select(resource, otherLang); view.Record != nil {
		t.Fatalf("unwritten language selected: %+v", view)
	}
}

// An old-mode response published from a view that predates the switch is
// rejected once the switch is visible, and it cannot restore the old mode.
func TestLateOldModeResponseCannotReenableMode(t *testing.T) {
	ctx := context.Background()
	cache, root, resource := newModeCache(t)
	en := http.Header{"Accept-Language": {"en"}}
	oldView := cache.Select(resource, en)
	old := modeChange(t, []string{"Accept-Language"}, en, modeAt, "old-en")
	if _, err := cache.Publish(ctx, oldView, old, []byte("old-en")); err != nil {
		t.Fatal(err)
	}

	gzip := http.Header{"Accept-Language": {"en"}, "Accept-Encoding": {"gzip"}}
	switchView := cache.Select(resource, en)
	next := modeChange(t, []string{"Accept-Encoding", "Accept-Language"}, gzip, modeAt, "new-en-gzip")
	if _, err := cache.Publish(ctx, switchView, next, []byte("new-en-gzip")); err != nil {
		t.Fatal(err)
	}

	// Same old view, late old-mode response: rejected without any state change.
	late := modeChange(t, []string{"Accept-Language"}, en, modeAt, "old-en-again")
	if _, err := cache.Publish(ctx, oldView, late, []byte("old-en-again")); !errors.Is(err, store.ErrModeChanged) {
		t.Fatalf("late old mode error = %v, want ErrModeChanged", err)
	}
	manifests := mustManifests(t, root)
	if len(manifests[0].Records) != 1 ||
		!manifests[0].Records[0].Identity.SameNames(next.Identity.FieldNames()) {
		t.Fatalf("state changed by rejected publication: %+v", manifests[0])
	}
	if view := cache.Select(resource, en); view.Record != nil {
		t.Fatal("old mode was re-enabled by a late response")
	}

	// A never-stored combination of the active mode still publishes normally:
	// its variant was absent from every view, so no generation guard applies.
	other := http.Header{"Accept-Language": {"en"}, "Accept-Encoding": {"br"}}
	otherChange := modeChange(t, []string{"Accept-Encoding", "Accept-Language"}, other, modeAt, "new-en-br")
	if _, err := cache.Publish(ctx, cache.Select(resource, other), otherChange, []byte("new-en-br")); err != nil {
		t.Fatalf("new combination under active mode rejected: %v", err)
	}
	manifests = mustManifests(t, root)
	if len(manifests[0].Records) != 2 {
		t.Fatalf("active-mode variants: %+v", manifests[0].Records)
	}
	for _, record := range manifests[0].Records {
		if !record.Identity.SameNames(next.Identity.FieldNames()) {
			t.Fatalf("late publication restored an old field set: %v", record.Identity.FieldNames())
		}
	}
}

// Same-mode publications keep working after a switch, including additional
// variants under the new field set and refreshes of the switched record.
func TestSameModePublicationsAfterSwitch(t *testing.T) {
	ctx := context.Background()
	cache, root, resource := newModeCache(t)
	en := http.Header{"Accept-Language": {"en"}}
	old := modeChange(t, []string{"Accept-Language"}, en, modeAt, "old-en")
	if _, err := cache.Publish(ctx, cache.Select(resource, en), old, []byte("old-en")); err != nil {
		t.Fatal(err)
	}

	gzip := http.Header{"Accept-Language": {"en"}, "Accept-Encoding": {"gzip"}}
	first := modeChange(t, []string{"Accept-Encoding", "Accept-Language"}, gzip, modeAt, "new-en-gzip")
	receipt, err := cache.Publish(ctx, cache.Select(resource, en), first, []byte("new-en-gzip"))
	if err != nil {
		t.Fatal(err)
	}

	frGzip := http.Header{"Accept-Language": {"fr"}, "Accept-Encoding": {"gzip"}}
	second := modeChange(t, []string{"Accept-Encoding", "Accept-Language"}, frGzip, modeAt, "new-fr-gzip")
	if _, err := cache.Publish(ctx, cache.Select(resource, frGzip), second, []byte("new-fr-gzip")); err != nil {
		t.Fatalf("second new-mode variant: %v", err)
	}
	if got := cache.Status(); got.Variants != 2 || got.Writes != 3 {
		t.Fatalf("counters: %+v", got)
	}

	// A refresh of the switched record stays in the new mode and reuses the body.
	view := cache.Select(resource, gzip)
	refreshed, err := cache.Refresh(ctx, view, receipt.Record.Header, policy.Timing{Sent: modeAt, Received: modeAt})
	if err != nil {
		t.Fatalf("refresh after switch: %v", err)
	}
	if refreshed.Record.Object != receipt.Record.Object {
		t.Fatal("refresh changed the object")
	}
	manifests := mustManifests(t, root)
	for _, record := range manifests[0].Records {
		if !record.Identity.SameNames(first.Identity.FieldNames()) {
			t.Fatalf("refresh resurrected another mode: %v", record.Identity.FieldNames())
		}
	}
}
