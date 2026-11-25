package store_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"varydock/policy"
	"varydock/store"
	"varydock/variant"
)

func TestCheckpointAndDiff(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "state")
	saved := filepath.Join(parent, "saved")
	ctx := context.Background()
	opts := store.CheckpointOptions{Source: root, Destination: saved}
	at := time.Date(2026, 8, 12, 10, 0, 0, 0, time.UTC)
	cache, err := store.Open(store.Config{Root: root, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	rs := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/file"}
	header := http.Header{"Cache-Control": {"max-age=30"}, "Date": {at.Format(http.TimeFormat)}}
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	change := store.Change{Identity: id, Header: header, Timing: policy.Timing{Sent: at, Received: at}}
	old, err := cache.Publish(ctx, cache.Select(rs, nil), change, []byte("chapter1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.FreezeV1(ctx, opts); !errors.Is(err, store.ErrLocked) {
		t.Fatalf("snapshot active writer: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	receipt, err := store.FreezeV1(ctx, opts)
	if err != nil || !receipt.Durable || receipt.Objects != 1 || receipt.Manifests != 1 {
		t.Fatalf("snapshot %+v: %v", receipt, err)
	}
	if _, err := store.FreezeV1(ctx, opts); err == nil {
		t.Fatal("existing checkpoint was accepted")
	}
	path := filepath.Join("manifests", rs.Key()+".json")
	left, err := os.ReadFile(filepath.Join(root, path))
	if err != nil {
		t.Fatal(err)
	}
	right, err := os.ReadFile(filepath.Join(saved, path))
	if err != nil || !bytes.Equal(left, right) {
		t.Fatalf("original v1 data differed: %v", err)
	}

	copy, err := store.Open(store.Config{Root: saved})
	if err != nil {
		t.Fatal(err)
	}
	view := copy.Select(rs, nil)
	raw, err := copy.Read(*view.Record)
	if err != nil || string(raw) != "chapter1" {
		t.Fatalf("checkpoint read %q: %v", raw, err)
	}
	newer, err := copy.Publish(ctx, view, change, []byte("chapter2"))
	if err != nil {
		t.Fatal(err)
	}
	if err := copy.Close(); err != nil {
		t.Fatal(err)
	}
	a, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.Inspect(saved)
	if err != nil {
		t.Fatal(err)
	}
	d, err := store.Compare(a, b, store.InventoryFilter{Target: "/file"})
	if err != nil || d.ChangedVariants != 1 || len(d.Resources) != 1 {
		t.Fatalf("diff %+v, %v", d, err)
	}
	row := d.Resources[0].Variants[0]
	if *row.BeforeObject != old.Record.Object || *row.AfterObject != newer.Record.Object {
		t.Fatalf("wrong diff: %+v", row)
	}
}

func TestSharedBodyBudgetAndCollection(t *testing.T) {
	at := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	cache, err := store.Open(store.Config{Root: t.TempDir(), MaxResourceBytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/styles"}
	seed := func(lang, text string) store.Record {
		t.Helper()
		h := http.Header{"Accept-Language": {lang}}
		id, err := variant.Capture([]string{"Accept-Language"}, h)
		if err != nil {
			t.Fatal(err)
		}
		meta := store.Change{Identity: id, Header: http.Header{"Vary": {"Accept-Language"}},
			Timing: policy.Timing{Sent: at, Received: at}}
		r, err := cache.Publish(context.Background(), cache.Select(resource, h), meta, []byte(text))
		if err != nil {
			t.Fatal(err)
		}
		return *r.Record
	}
	old := seed("en", "shared")
	seed("fr", "shared")
	if got := cache.Status(); got.Variants != 2 || got.ActiveObjects != 1 || got.ActiveBytes != 6 {
		t.Fatal(got)
	}
	handle, err := cache.Pin(old)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	seed("de", "another")
	if got := cache.Status(); got.Variants != 1 || got.ActiveBytes != 7 {
		t.Fatal(got)
	}
	removed, err := cache.Collect(true)
	if err != nil || len(removed.Removed) != 1 || removed.Removed[0] != old.Object {
		t.Fatalf("collection %+v, %v", removed, err)
	}
	raw, err := handle.Read()
	if err != nil || string(raw) != "shared" {
		t.Fatalf("pinned read %q, %v", raw, err)
	}
	second, err := cache.Collect(true)
	if err != nil || len(second.Removed) != 0 {
		t.Fatalf("repeat collection %+v, %v", second, err)
	}
}
