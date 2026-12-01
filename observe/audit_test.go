package observe_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"varydock/observe"
	"varydock/policy"
	"varydock/store"
	"varydock/variant"
)

var auditClock = time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC)

func commitPair(t *testing.T, root string, resource store.Resource) {
	t.Helper()
	cache, err := store.Open(store.Config{Root: root, Now: func() time.Time { return auditClock }})
	if err != nil {
		t.Fatal(err)
	}
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	timing := policy.Timing{Sent: auditClock, Received: auditClock}
	change := store.Change{Identity: id, Timing: timing,
		Header: http.Header{"Cache-Control": {"max-age=30"}, "Date": {auditClock.Format(http.TimeFormat)}}}
	ctx := context.Background()
	if _, err := cache.Publish(ctx, cache.Select(resource, nil), change, []byte("one")); err != nil {
		t.Fatal(err)
	}
	change.Header.Set("Cache-Control", "max-age=60")
	if _, err := cache.Refresh(ctx, cache.Select(resource, nil), change.Header, timing); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
}

func publicationEvent(resource store.Resource, revision uint64) observe.Event {
	return observe.Event{
		At: auditClock, Resource: resource, Method: http.MethodGet,
		Decision:    policy.Decision{Mode: policy.ModeFetch, Reason: policy.ReasonMiss},
		Outcome:     observe.Miss,
		Status:      http.StatusOK,
		Publication: &observe.Publication{Kind: "refresh", Revision: revision, Durable: true},
	}
}

// A commit persisted before the process exited — before its request event
// reached the journal — is found by the reopened audit and reported as
// undelivered, never as delivered. Journaling the publication later would
// be impossible after a crash, so the classification flips only when a
// delivery record exists.
func TestAuditDistinguishesPersistedFromDelivered(t *testing.T) {
	root := t.TempDir()
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/doc"}
	commitPair(t, root, resource)

	audit, err := observe.Reconcile(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(audit.Issues) != 0 {
		t.Fatalf("issues %+v", audit.Issues)
	}
	if audit.DeliveredCommits != 0 {
		t.Fatalf("persisted commit was recorded as delivered: %+v", audit)
	}
	want := []observe.Commit{{Resource: resource, Revision: 2}}
	if fmt.Sprint(audit.UndeliveredCommits) != fmt.Sprint(want) {
		t.Fatalf("undelivered commits %+v, want %+v", audit.UndeliveredCommits, want)
	}

	journal, err := observe.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Append(publicationEvent(resource, 2)); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	audit, err = observe.Reconcile(root)
	if err != nil {
		t.Fatal(err)
	}
	if audit.DeliveredCommits != 1 || len(audit.UndeliveredCommits) != 0 || len(audit.Issues) != 0 {
		t.Fatalf("audit after delivery %+v", audit)
	}
}

// A process that exits before the manifest replacement leaves no commit:
// the previous revision stands, the torn file is reported as pending, and
// nothing new is classified.
func TestAuditPendingFileIsNotACommit(t *testing.T) {
	root := t.TempDir()
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/doc"}
	cache, err := store.Open(store.Config{Root: root, Now: func() time.Time { return auditClock }})
	if err != nil {
		t.Fatal(err)
	}
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	change := store.Change{Identity: id, Timing: policy.Timing{Sent: auditClock, Received: auditClock},
		Header: http.Header{"Cache-Control": {"max-age=30"}, "Date": {auditClock.Format(http.TimeFormat)}}}
	if _, err := cache.Publish(context.Background(), cache.Select(resource, nil), change, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err := observe.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Append(publicationEvent(resource, 1)); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	// The writer died before the next replacement: only a torn pending
	// file remains.
	pending := filepath.Join(root, "manifests", ".pending-184467")
	if err := os.WriteFile(pending, []byte("{\"version\":1"), 0o600); err != nil {
		t.Fatal(err)
	}
	audit, err := observe.Reconcile(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(audit.PendingFiles) != 1 || audit.PendingFiles[0] != "manifests/.pending-184467" {
		t.Fatalf("pending files %+v", audit.PendingFiles)
	}
	if audit.Manifests != 1 || audit.DeliveredCommits != 1 || len(audit.UndeliveredCommits) != 0 {
		t.Fatalf("audit %+v", audit)
	}
	if len(audit.Issues) != 0 {
		t.Fatalf("issues %+v", audit.Issues)
	}
}

// Native v1 manifests and journal lines stay readable: the exact byte
// layout a v1 writer produced is accepted by the inspection, journal and
// audit paths.
func TestV1ManifestAndJournalRemainReadable(t *testing.T) {
	root := t.TempDir()
	resource := store.Resource{Origin: "http://127.0.0.1:8000", Target: "/doc"}
	id, err := variant.Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("one"))
	object := hex.EncodeToString(sum[:])
	for _, dir := range []string{"manifests", "objects"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	manifest := fmt.Sprintf(`{
  "version": 1,
  "resource": {"origin": "http://127.0.0.1:8000", "target": "/doc"},
  "revision": 1,
  "records": [
    {
      "variant": {"key": %q, "fields": []},
      "generation": 1,
      "header": {"Cache-Control": ["max-age=30"], "Date": ["Mon, 14 Sep 2026 00:00:00 GMT"]},
      "timing": {"sent": "2026-09-14T00:00:00Z", "received": "2026-09-14T00:00:00Z"},
      "object": {"sha256": %q, "bytes": 3},
      "published": "2026-09-14T00:00:00Z"
    }
  ]
}
`, id.Key, object)
	if err := os.WriteFile(filepath.Join(root, "manifests", resource.Key()+".json"), []byte(manifest), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "objects", object), []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	line := `{"version":1,"sequence":1,"at":"2026-09-14T00:00:00Z",` +
		`"resource":{"origin":"http://127.0.0.1:8000","target":"/doc"},"method":"GET",` +
		`"rules":{"force":false,"bypass":false,"only_cached":false,"no_write":false},` +
		`"decision":{"mode":"fetch","reason":"miss","age":{"seconds":0,"initial":0,"residence":0},"limit":0,"validator":{}},` +
		`"compared":0,"publication":{"kind":"publish","revision":1,"durable":true},` +
		`"outcome":"MISS","status":200,"body_bytes":3}` + "\n"
	if err := os.WriteFile(observe.JournalPath(root), []byte(line), 0o640); err != nil {
		t.Fatal(err)
	}

	reader, err := store.Inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := reader.Manifests()
	if err != nil || len(manifests) != 1 || manifests[0].Revision != 1 {
		t.Fatalf("v1 manifests %+v, %v", manifests, err)
	}
	journal, err := observe.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	// The v1 line is consumed and the sequence continues after it.
	if _, err := journal.Append(publicationEvent(resource, 1)); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	audit, err := observe.Reconcile(root)
	if err != nil {
		t.Fatal(err)
	}
	if audit.Events != 2 || audit.DeliveredCommits != 1 ||
		len(audit.UndeliveredCommits) != 0 || len(audit.Issues) != 0 {
		t.Fatalf("v1 audit %+v", audit)
	}
}
