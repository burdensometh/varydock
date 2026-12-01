package observe

import (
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

func journalEvent(t *testing.T, j *Journal, resource store.Resource, subject *Subject, outcome Outcome, status int) Event {
	t.Helper()
	event := Event{
		At:       time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC),
		Resource: resource,
		Method:   http.MethodGet,
		Rules:    policy.RequestRules{},
		Decision: policy.Decision{Mode: policy.ModeUse, Reason: policy.Reason("")},
		Selected: subject,
		Delivered: func() *Subject {
			if outcome == Hit {
				copy := *subject
				return &copy
			}
			return nil
		}(),
		Outcome:   outcome,
		Status:    status,
		BodyBytes: subject.Object.Bytes,
	}
	saved, err := j.Append(event)
	if err != nil {
		t.Fatal(err)
	}
	return saved
}

func TestNewEventsCarryIdentityVersion(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	cache, err := store.Open(store.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/v"}
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 8, 1, 9, 0, 0, 0, time.UTC)
	header := http.Header{"Cache-Control": {"max-age=60"}, "Date": {at.Format(http.TimeFormat)}}
	receipt, err := cache.Publish(t.Context(), cache.Select(resource, nil), store.Change{
		Identity: id, Header: header, Timing: policy.Timing{Sent: at, Received: at},
	}, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	subject := SubjectOf(receipt.Record)
	if subject.IdentityVersion != variant.VersionV2 {
		t.Fatalf("new subject version = %q, want v2", subject.IdentityVersion)
	}
	event := journalEvent(t, j, resource, subject, Hit, http.StatusOK)
	if event.Selected.IdentityVersion != variant.VersionV2 ||
		event.Delivered.IdentityVersion != variant.VersionV2 {
		t.Fatal("journaled event lost its identity version")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// The on-disk line carries the explicit version marker.
	raw, err := os.ReadFile(JournalPath(root))
	if err != nil {
		t.Fatal(err)
	}
	var line struct {
		Selected struct {
			IdentityVersion string `json:"identity_version"`
		} `json:"selected"`
	}
	if err := json.Unmarshal(raw, &line); err != nil {
		t.Fatal(err)
	}
	if line.Selected.IdentityVersion != "v2" {
		t.Fatalf("journal line version = %q, want v2", line.Selected.IdentityVersion)
	}

	// Reopening the journal must accept and preserve the versioned event.
	reopened, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	recent := reopened.Recent(1)
	if len(recent) != 1 || recent[0].Selected.IdentityVersion != variant.VersionV2 {
		t.Fatalf("reopen lost version: %+v", recent)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyEventsWithoutVersionStillValidate(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/legacy"}
	subject := &Subject{
		Variant:    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Generation: 1,
		Object:     store.Object{SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Bytes: 3},
	}
	event := journalEvent(t, j, resource, subject, Hit, http.StatusOK)
	if event.Selected.IdentityVersion != "" {
		t.Fatal("legacy-style subject should have no explicit version")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Strip any identity_version fields to simulate a genuine pre-migration
	// journal line, then confirm strict decode still accepts it as v1.
	raw, err := os.ReadFile(JournalPath(root))
	if err != nil {
		t.Fatal(err)
	}
	var generic map[string]any
	if err := json.Unmarshal(raw, &generic); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"selected", "delivered"} {
		if node, ok := generic[key].(map[string]any); ok {
			delete(node, "identity_version")
		}
	}
	legacy, err := json.Marshal(generic)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(JournalPath(root), append(legacy, '\n'), 0o640); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root)
	if err != nil {
		t.Fatalf("legacy journal line rejected: %v", err)
	}
	defer reopened.Close()
	recent := reopened.Recent(1)
	if len(recent) != 1 || recent[0].Selected.IdentityVersion != "" {
		t.Fatalf("legacy event not read back verbatim: %+v", recent)
	}
}

func TestAuditReconcilesAcrossEncodingVersions(t *testing.T) {
	root := t.TempDir()
	cache, err := store.Open(store.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/reconcile"}
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 8, 1, 9, 0, 0, 0, time.UTC)
	header := http.Header{"Cache-Control": {"max-age=60"}, "Date": {at.Format(http.TimeFormat)}}
	receipt, err := cache.Publish(t.Context(), cache.Select(resource, nil), store.Change{
		Identity: id, Header: header, Timing: policy.Timing{Sent: at, Received: at},
	}, []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}

	// Rewrite the manifest as legacy v1 while keeping the same fingerprint.
	reader, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := reader.Manifests()
	if err != nil {
		t.Fatal(err)
	}
	legacy := legacyAuditManifest(t, manifests[0])
	if err := os.WriteFile(filepath.Join(root, "manifests", resource.Key()+".json"), legacy, 0o640); err != nil {
		t.Fatal(err)
	}

	// Journal 1: an old event (no version). Journal 2, written after
	// migration, references the same key with the v2 marker.
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	legacySubject := SubjectOf(receipt.Record)
	legacySubject.IdentityVersion = ""
	journalEvent(t, j, resource, legacySubject, Hit, http.StatusOK)

	if _, err := store.MigrateIdentityEncoding(root); err != nil {
		t.Fatal(err)
	}
	migrated, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	after, err := migrated.Manifests()
	if err != nil {
		t.Fatal(err)
	}
	newSubject := SubjectOf(&after[0].Records[0])
	if newSubject.IdentityVersion != variant.VersionV2 {
		t.Fatal("migration did not produce a v2 subject for new events")
	}
	journalEvent(t, j, resource, newSubject, Hit, http.StatusOK)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	audit, err := Reconcile(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(audit.Issues) != 0 {
		t.Fatalf("cross-version reconciliation reported issues: %+v", audit.Issues)
	}
	if audit.IdentityV1References != 2 || audit.IdentityV2References != 2 {
		t.Fatalf("reference counts wrong: v1=%d v2=%d", audit.IdentityV1References, audit.IdentityV2References)
	}
	if audit.Active != 1 || audit.Events != 2 {
		t.Fatalf("unexpected audit totals: %+v", audit)
	}
}

// legacyAuditManifest emits the pre-migration bare-array identity shape.
func legacyAuditManifest(t *testing.T, m store.Manifest) []byte {
	t.Helper()
	type field struct {
		Name   string   `json:"name"`
		Values []string `json:"values,omitempty"`
	}
	type record struct {
		Identity   []field       `json:"variant"`
		Generation uint64        `json:"generation"`
		Header     http.Header   `json:"header"`
		Timing     policy.Timing `json:"timing"`
		Object     store.Object  `json:"object"`
		Published  time.Time     `json:"published"`
	}
	type manifest struct {
		Version  int            `json:"version"`
		Resource store.Resource `json:"resource"`
		Revision uint64         `json:"revision"`
		Records  []record       `json:"records"`
	}
	out := manifest{Version: m.Version, Resource: m.Resource, Revision: m.Revision, Records: []record{}}
	for _, r := range m.Records {
		fields := make([]field, 0, len(r.Identity.Fields))
		for _, f := range r.Identity.Fields {
			fields = append(fields, field{Name: f.Name, Values: f.Values})
		}
		out.Records = append(out.Records, record{
			Identity: fields, Generation: r.Generation, Header: r.Header,
			Timing: r.Timing, Object: r.Object, Published: r.Published,
		})
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(raw, '\n')
}
