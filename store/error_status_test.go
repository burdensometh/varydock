package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"varydock/policy"
	"varydock/store"
	"varydock/variant"
)

func legacyManifest(resource store.Resource, key, body string, at time.Time) store.Manifest {
	sum := sha256.Sum256([]byte(body))
	return store.Manifest{
		Version:  store.FormatVersion,
		Resource: resource,
		Revision: 1,
		Records: []store.Record{{
			Identity:   variant.Identity{Key: key},
			Generation: 1,
			Header:     http.Header{"Cache-Control": {"public, max-age=30"}, "Date": {at.Format(http.TimeFormat)}},
			Timing:     policy.Timing{Sent: at, Received: at},
			Object:     store.Object{SHA256: hex.EncodeToString(sum[:]), Bytes: int64(len(body))},
			Published:  at,
		}},
	}
}

func identityKey(t *testing.T) string {
	t.Helper()
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return id.Key
}

func writeManifest(t *testing.T, root string, resource store.Resource, data store.Manifest) {
	t.Helper()
	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "manifests", resource.Key()+".json")
	if err := os.WriteFile(path, append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyManifestReadsAsOK(t *testing.T) {
	at := time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)
	root := t.TempDir()
	// Create the directory layout through an initial open, then write a v1
	// manifest that predates the status field and omits it entirely.
	cache, err := store.Open(store.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/old"}
	manifest := legacyManifest(resource, identityKey(t), "legacy", at)
	writeManifest(t, root, resource, manifest)

	// The encoded form must not contain a status key, mirroring an old writer.
	raw, err := os.ReadFile(filepath.Join(root, "manifests", resource.Key()+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	records := fields["records"].([]any)
	if _, present := records[0].(map[string]any)["status"]; present {
		t.Fatalf("legacy manifest unexpectedly carries a status: %s", raw)
	}

	reopened, err := store.Open(store.Config{Root: root, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	view := reopened.Select(resource, nil)
	if view.Record == nil {
		t.Fatal("legacy manifest was not selectable")
	}
	if got := view.Record.StatusCode(); got != http.StatusOK {
		t.Fatalf("legacy status = %d, want 200", got)
	}
	inventory, err := reopened.Inventory(store.InventoryFilter{Target: "/old"}, at)
	if err != nil || len(inventory.Resources) != 1 || inventory.Resources[0].Variants[0].Status != http.StatusOK {
		t.Fatalf("inventory %+v, %v", inventory, err)
	}
}

func TestErrorStatusRoundTrips(t *testing.T) {
	at := time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)
	root := t.TempDir()
	cache, err := store.Open(store.Config{Root: root, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/gone"}
	timing := policy.Timing{Sent: at, Received: at}
	header := http.Header{"Cache-Control": {"public, max-age=60"}, "Date": {at.Format(http.TimeFormat)}}
	identity, err := variant.Capture(nil, http.Header{"Accept-Language": {"en"}})
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := cache.Publish(context.Background(), cache.Select(resource, nil), store.Change{
		Identity: identity, Status: http.StatusGone, Header: header, Timing: timing,
	}, []byte("retired"))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Record.StatusCode() != http.StatusGone {
		t.Fatalf("published status = %d", receipt.Record.StatusCode())
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := store.Open(store.Config{Root: root, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	record := reopened.Select(resource, http.Header{"Accept-Language": {"en"}}).Record
	if record == nil || record.StatusCode() != http.StatusGone {
		t.Fatalf("reopened record: %+v", record)
	}
	if body, err := reopened.Read(*record); err != nil || string(body) != "retired" {
		t.Fatalf("reopened body %q, %v", body, err)
	}
}

func TestUnsupportedStoredStatusRejected(t *testing.T) {
	root := t.TempDir()
	cache, err := store.Open(store.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/bad"}
	manifest := legacyManifest(resource, identityKey(t), "bad", at)
	manifest.Records[0].Status = http.StatusBadGateway
	writeManifest(t, root, resource, manifest)
	if _, err := store.Open(store.Config{Root: root}); err == nil {
		t.Fatal("unsupported stored status was accepted")
	}
}
