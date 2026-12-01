package store

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"varydock/policy"
	"varydock/variant"
)

func legacyV1Manifest(t *testing.T, m Manifest) []byte {
	t.Helper()
	type legacyField struct {
		Name   string   `json:"name"`
		Values []string `json:"values,omitempty"`
	}
	type legacyRecord struct {
		Identity   []legacyField `json:"variant"`
		Generation uint64        `json:"generation"`
		Header     http.Header   `json:"header"`
		Timing     policy.Timing `json:"timing"`
		Object     Object        `json:"object"`
		Published  time.Time     `json:"published"`
	}
	type legacyManifest struct {
		Version  int            `json:"version"`
		Resource Resource       `json:"resource"`
		Revision uint64         `json:"revision"`
		Records  []legacyRecord `json:"records"`
	}
	out := legacyManifest{Version: m.Version, Resource: m.Resource, Revision: m.Revision, Records: []legacyRecord{}}
	for _, record := range m.Records {
		fields := make([]legacyField, 0, len(record.Identity.Fields))
		for _, f := range record.Identity.Fields {
			fields = append(fields, legacyField{Name: f.Name, Values: f.Values})
		}
		out.Records = append(out.Records, legacyRecord{
			Identity:   fields,
			Generation: record.Generation,
			Header:     record.Header,
			Timing:     record.Timing,
			Object:     record.Object,
			Published:  record.Published,
		})
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(raw, '\n')
}

func seedManifest(t *testing.T, root string, at time.Time, values map[string][]string) (Manifest, Resource) {
	return seedManifestAt(t, root, at, "/page", values)
}

func seedManifestAt(t *testing.T, root string, at time.Time, target string, values map[string][]string) (Manifest, Resource) {
	t.Helper()
	cache, err := Open(Config{Root: root, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	resource := Resource{Origin: "http://127.0.0.1:8000", Target: target}
	header := make(http.Header)
	names := make([]string, 0, len(values))
	for name, vals := range values {
		canonical := http.CanonicalHeaderKey(name)
		names = append(names, canonical)
		header[canonical] = vals
	}
	// Capture requires the canonical, ascending field order that Names()
	// produces; map iteration order is randomized.
	sort.Strings(names)
	id, err := variant.Capture(names, header)
	if err != nil {
		t.Fatal(err)
	}
	header.Set("Vary", strings.Join(names, ", "))
	header.Set("Cache-Control", "max-age=30")
	header.Set("Date", at.Format(http.TimeFormat))
	change := Change{Identity: id, Header: header, Timing: policy.Timing{Sent: at, Received: at}}
	if _, err := cache.Publish(context.Background(), cache.Select(resource, nil), change, []byte("body-1")); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := reader.Manifests()
	if err != nil {
		t.Fatal(err)
	}
	return manifests[0], resource
}

func writeLegacyV1(t *testing.T, root string, m Manifest) {
	t.Helper()
	p := paths(root)
	if err := os.WriteFile(p.statePath(m.Resource.Key()), legacyV1Manifest(t, m), 0o640); err != nil {
		t.Fatal(err)
	}
}

func TestRecordJSONReadsBothEncodingsWritesV2(t *testing.T) {
	at := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	root := t.TempDir()
	manifest, _ := seedManifest(t, root, at, map[string][]string{"Accept-Language": {"en", ""}})
	writeLegacyV1(t, root, manifest)

	reader, err := Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := reader.Manifests()
	if err != nil {
		t.Fatalf("legacy v1 manifest must still read: %v", err)
	}
	record := loaded[0].Records[0]
	if got := record.IdentityVersion(); got != variant.VersionV1 {
		t.Fatalf("decoded version = %q, want v1", got)
	}
	if record.Identity.Key != manifest.Records[0].Identity.Key {
		t.Fatal("v1 decode changed the variant fingerprint")
	}
	if !reflect.DeepEqual(record.Identity.Fields, manifest.Records[0].Identity.Fields) {
		t.Fatalf("value semantics lost: %+v", record.Identity.Fields)
	}

	// Reopening through the live cache and selecting must still find the body.
	cache, err := Open(Config{Root: root, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	view := cache.Select(manifest.Resource, http.Header{"Accept-Language": {"en", ""}})
	if view.Record == nil {
		t.Fatal("selector did not match the legacy v1 variant")
	}
	body, err := cache.Read(*view.Record)
	if err != nil || string(body) != "body-1" {
		t.Fatalf("body read after mixed decode: %q %v", body, err)
	}

	// A fresh publication serializes through MarshalJSON, i.e. the v2 envelope.
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	other := Resource{Origin: "http://127.0.0.1:8000", Target: "/other"}
	otherHeader := http.Header{"Cache-Control": {"max-age=30"}, "Date": {at.Format(http.TimeFormat)}}
	if _, err := cache.Publish(context.Background(), cache.Select(other, nil), Change{
		Identity: id, Header: otherHeader, Timing: policy.Timing{Sent: at, Received: at},
	}, []byte("body-2")); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(paths(root).statePath(other.Key()))
	if err != nil {
		t.Fatal(err)
	}
	var onDisk struct {
		Records []struct {
			Variant json.RawMessage `json:"variant"`
		} `json:"records"`
	}
	if err := json.Unmarshal(raw, &onDisk); err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(onDisk.Records[0].Variant, &envelope); err != nil || envelope.Version != "v2" {
		t.Fatalf("new writes must use v2 envelope, got %s", onDisk.Records[0].Variant)
	}
}

func TestMigrationIsIdempotentAndKeepsVariantKeys(t *testing.T) {
	at := time.Date(2026, 7, 2, 0, 0, 0, 0, time.UTC)
	root := t.TempDir()
	manifest, resource := seedManifest(t, root, at, map[string][]string{
		"Accept-Language": {"en"},
		"X-Tenant":        {""},
	})
	writeLegacyV1(t, root, manifest)
	originalKeys := map[string]uint64{}
	for _, record := range manifest.Records {
		originalKeys[record.Identity.Key] = record.Generation
	}

	report, err := MigrateIdentityEncoding(root)
	if err != nil {
		t.Fatalf("first migration: %v", err)
	}
	if report.Manifests != 1 || report.Converted != 1 || report.V1Records != 1 ||
		report.V2Records != 0 || report.ConvertedRecord != 1 || report.SkippedCurrent != 0 {
		t.Fatalf("unexpected first report: %+v", report)
	}

	// On-disk identity is now a v2 envelope.
	raw, err := os.ReadFile(paths(root).statePath(resource.Key()))
	if err != nil {
		t.Fatal(err)
	}
	var onDisk struct {
		Records []struct {
			Variant json.RawMessage `json:"variant"`
		} `json:"records"`
	}
	if err := json.Unmarshal(raw, &onDisk); err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Version string `json:"version"`
		Key     string `json:"key"`
	}
	if err := json.Unmarshal(onDisk.Records[0].Variant, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Version != "v2" {
		t.Fatalf("migrated encoding = %q, want v2", envelope.Version)
	}
	if envelope.Key != manifest.Records[0].Identity.Key {
		t.Fatal("migration changed the variant fingerprint")
	}

	// Retrying must be a no-op and never duplicate a variant.
	repeat, err := MigrateIdentityEncoding(root)
	if err != nil {
		t.Fatalf("retry migration: %v", err)
	}
	if repeat.Converted != 0 || repeat.SkippedCurrent != 1 || repeat.V2Records != 1 || repeat.V1Records != 0 {
		t.Fatalf("retry should skip current manifests: %+v", repeat)
	}
	reader, err := Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	after, err := reader.Manifests()
	if err != nil {
		t.Fatal(err)
	}
	if len(after[0].Records) != 1 {
		t.Fatalf("migration duplicated variants: %d records", len(after[0].Records))
	}
	if after[0].Records[0].IdentityVersion() != variant.VersionV2 {
		t.Fatal("migrated record not marked v2 after reload")
	}
	for key, generation := range originalKeys {
		if after[0].Records[0].Identity.Key != key || after[0].Records[0].Generation != generation {
			t.Fatal("variant identity or generation did not survive migration")
		}
	}
}

func TestMigrationResumesAcrossMixedEncodings(t *testing.T) {
	at := time.Date(2026, 7, 3, 0, 0, 0, 0, time.UTC)
	parent := t.TempDir()
	firstRoot := filepath.Join(parent, "a")
	secondRoot := filepath.Join(parent, "b")
	first, _ := seedManifestAt(t, firstRoot, at, "/english", map[string][]string{"Accept-Language": {"en"}})
	second, _ := seedManifestAt(t, secondRoot, at, "/french", map[string][]string{"Accept-Language": {"fr"}})
	writeLegacyV1(t, firstRoot, first)
	writeLegacyV1(t, secondRoot, second)

	// Simulate a migration interrupted after exactly one manifest by
	// converting one directory, then combining both under a fresh root.
	combined := filepath.Join(parent, "combined")
	if err := os.MkdirAll(filepath.Join(combined, "manifests"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(combined, "objects"), 0o750); err != nil {
		t.Fatal(err)
	}
	// Migration requires the standard writer lock to be present.
	for _, root := range []string{firstRoot, secondRoot} {
		if err := os.WriteFile(filepath.Join(root, ".writer.lock"), nil, 0o640); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := MigrateIdentityEncoding(firstRoot); err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{firstRoot, secondRoot} {
		p := paths(root)
		entries, err := os.ReadDir(p.manifests)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			data, err := os.ReadFile(filepath.Join(p.manifests, entry.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(combined, "manifests", entry.Name()), data, 0o640); err != nil {
				t.Fatal(err)
			}
		}
	}
	// A lock file is required for exclusiveRead.
	if err := os.WriteFile(filepath.Join(combined, ".writer.lock"), nil, 0o640); err != nil {
		t.Fatal(err)
	}

	reader, err := Inspect(combined)
	if err != nil {
		t.Fatal(err)
	}
	before, err := reader.Manifests()
	if err != nil {
		t.Fatal(err)
	}
	var sawV1, sawV2 bool
	for _, m := range before {
		for _, record := range m.Records {
			switch record.IdentityVersion() {
			case variant.VersionV1:
				sawV1 = true
			case variant.VersionV2:
				sawV2 = true
			}
		}
	}
	if !sawV1 || !sawV2 {
		t.Fatalf("mixed-read setup failed: v1=%v v2=%v", sawV1, sawV2)
	}

	report, err := MigrateIdentityEncoding(combined)
	if err != nil {
		t.Fatalf("resume migration: %v", err)
	}
	if report.Manifests != 2 || report.Converted != 1 || report.SkippedCurrent != 1 ||
		report.V1Records != 1 || report.V2Records != 1 {
		t.Fatalf("resume report wrong: %+v", report)
	}
	after, err := reader.Manifests()
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, m := range after {
		for _, record := range m.Records {
			total++
			if record.IdentityVersion() != variant.VersionV2 {
				t.Fatal("resume left a legacy record behind")
			}
		}
	}
	if total != 2 {
		t.Fatalf("variant count changed across resume: %d", total)
	}
}

func TestMigrationRequiresWriterStopped(t *testing.T) {
	at := time.Date(2026, 7, 4, 0, 0, 0, 0, time.UTC)
	root := t.TempDir()
	manifest, _ := seedManifest(t, root, at, map[string][]string{"Accept-Language": {"en"}})
	writeLegacyV1(t, root, manifest)

	cache, err := Open(Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	if _, err := MigrateIdentityEncoding(root); !errors.Is(err, ErrLocked) {
		t.Fatalf("migration against live writer: %v", err)
	}
}
