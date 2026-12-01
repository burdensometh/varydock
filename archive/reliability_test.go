package archive_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"varydock/archive"
	"varydock/observe"
)

func freshCache(t *testing.T, target string) (string, *proxyHarness, *observe.Clock) {
	t.Helper()
	clock := observe.NewClock(testEpoch)
	originServer := httptest.NewServer(&controllableOrigin{clock: clock, version: 1})
	t.Cleanup(originServer.Close)
	root := t.TempDir()
	h := startProxy(t, root, originServer.URL, clock)
	resp := h.get(t, http.MethodGet, target, http.Header{"Accept-Language": {"en"}})
	resp.Body.Close()
	h.stop()
	return root, h, clock
}

// TestExportLockRejectsConcurrentWriter holds an archive lock through one
// exporter and proves a second exporter to the same destination is refused.
func TestExportLockRejectsConcurrentWriter(t *testing.T) {
	root, _, _ := freshCache(t, "/locked")
	destination := filepath.Join(t.TempDir(), "archive")
	if err := os.MkdirAll(destination, 0o750); err != nil {
		t.Fatal(err)
	}

	release, err := archive.HoldLockForTest(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	_, err = archive.Export(context.Background(), archive.ExportOptions{
		SourceRoot: root, Destination: destination,
	})
	if !errors.Is(err, archive.ErrArchiveLocked) {
		t.Fatalf("concurrent export err=%v, want ErrArchiveLocked", err)
	}
}

// TestSelfHealsTamperedObject corrupts an archived body and proves a re-export
// recopies it from the source and the archive verifies clean again.
func TestSelfHealsTamperedObject(t *testing.T) {
	root, _, _ := freshCache(t, "/heal")
	destination := filepath.Join(t.TempDir(), "archive")
	if _, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination}); err != nil {
		t.Fatal(err)
	}

	objects, err := os.ReadDir(filepath.Join(destination, "objects"))
	if err != nil || len(objects) != 1 {
		t.Fatalf("objects: %v %v", objects, err)
	}
	objPath := filepath.Join(destination, "objects", objects[0].Name())
	if err := os.Chmod(objPath, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(objPath, []byte("corrupt-bytes-here"), 0o600); err != nil {
		t.Fatal(err)
	}

	archived, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	bad, err := archived.Verify()
	if err != nil || len(bad.Issues) == 0 {
		t.Fatalf("expected corruption to be detected: %+v %v", bad.Issues, err)
	}

	if _, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination}); err != nil {
		t.Fatal(err)
	}
	archived2, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	clean, err := archived2.Verify()
	if err != nil || len(clean.Issues) != 0 {
		t.Fatalf("archive did not self-heal: %+v %v", clean.Issues, err)
	}
}

// TestInterruptedExportResumes simulates a crash after a delivery and object
// were written but before the index advertised them, then proves the next run
// completes with every sequence present exactly once.
func TestInterruptedExportResumes(t *testing.T) {
	root, _, _ := freshCache(t, "/interrupt")
	destination := filepath.Join(t.TempDir(), "archive")

	// First run establishes a complete, consistent archive.
	first, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination})
	if err != nil {
		t.Fatal(err)
	}
	if first.Completed != 1 {
		t.Fatalf("first run: %+v", first)
	}

	// Simulate an interrupted write: delete the index while leaving the
	// delivery and object files in place.
	if err := os.Remove(filepath.Join(destination, "index.json")); err != nil {
		t.Fatal(err)
	}

	// The next run rebuilds the index and converges on the same single delivery.
	second, err := archive.Export(context.Background(), archive.ExportOptions{SourceRoot: root, Destination: destination})
	if err != nil {
		t.Fatal(err)
	}
	if second.Completed != 1 || second.NewDeliveries != 1 {
		t.Fatalf("resume after crash: %+v", second)
	}
	archived, err := archive.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	verification, err := archived.Verify()
	if err != nil || len(verification.Issues) != 0 {
		t.Fatalf("verify after resume: %+v %v", verification.Issues, err)
	}
	if sequences := archived.Sequences(); len(sequences) != 1 || sequences[0] != 1 {
		t.Fatalf("sequences=%v, want [1]", sequences)
	}
}
