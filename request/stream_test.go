package request_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"varydock/observe"
)

// blob fills size bytes with a deterministic non-repeating pattern, so a
// response that mixed generations or offsets would not compare equal.
func blob(size int, seed byte) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = seed + byte(i)*31
	}
	return data
}

func blobOrigin(clock *observe.Clock, version *atomic.Int32, v1, v2 []byte) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, tag := v1, `"v1"`
		if version.Load() == 2 {
			body, tag = v2, `"v2"`
		}
		w.Header().Set("Date", clock.Now().Format(http.TimeFormat))
		w.Header().Set("Cache-Control", "public, max-age=10")
		w.Header().Set("ETag", tag)
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}))
}

// Concurrent readers of the same cached object must each stay within a fixed
// heap budget, whether the object is 8 MiB or 32 MiB.
func TestConcurrentCachedHitMemoryBound(t *testing.T) {
	const concurrency = 4
	for _, size := range []int{8 << 20, 32 << 20} {
		t.Run(fmt.Sprintf("%dMiB", size>>20), func(t *testing.T) {
			clock := observe.NewClock(epoch)
			var version atomic.Int32
			data := blob(size, 7)
			origin := blobOrigin(clock, &version, data, nil)
			defer origin.Close()
			h := start(t, t.TempDir(), origin.URL, clock)
			expect(t, ask(t, h, "GET", "/blob", nil), 200, "MISS", string(data))
			expect(t, ask(t, h, "GET", "/blob", nil), 200, "HIT", string(data))

			release := make(chan struct{})
			errs := make(chan error, concurrency)
			var wg sync.WaitGroup
			for i := 0; i < concurrency; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-release
					req, err := http.NewRequest(http.MethodGet, h.public.URL+"/blob", nil)
					if err != nil {
						errs <- err
						return
					}
					resp, err := h.public.Client().Do(req)
					if err != nil {
						errs <- err
						return
					}
					defer resp.Body.Close()
					if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Varydock-Cache") != "HIT" {
						errs <- fmt.Errorf("status=%d cache=%q", resp.StatusCode, resp.Header.Get("X-Varydock-Cache"))
						return
					}
					n, err := io.Copy(io.Discard, resp.Body)
					if err != nil {
						errs <- err
						return
					}
					if n != int64(size) {
						errs <- fmt.Errorf("streamed %d of %d bytes", n, size)
					}
				}()
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			close(release)
			wg.Wait()
			runtime.ReadMemStats(&after)
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatal(err)
				}
			}
			// TotalAlloc growth bounds the peak extra heap the responses
			// could have held at once: every byte still live was allocated
			// inside the measured window.
			limit := uint64(concurrency * 2 << 20)
			t.Logf("%d concurrent %d-byte hits allocated %d bytes, limit %d",
				concurrency, size, after.TotalAlloc-before.TotalAlloc, limit)
			if after.TotalAlloc-before.TotalAlloc > limit {
				t.Fatalf("over the %d bytes per response heap budget", 2<<20)
			}
		})
	}
}

// A slow reader keeps the generation selected when its response started: the
// complete original body, length and validators, even when a refresh
// publishes a new generation while the body is still streaming.
func TestSlowReaderKeepsSelectedGeneration(t *testing.T) {
	clock := observe.NewClock(epoch)
	var version atomic.Int32
	v1 := blob(16<<20, 3)
	v2 := blob(8<<20+777, 9)
	origin := blobOrigin(clock, &version, v1, v2)
	defer origin.Close()
	h := start(t, t.TempDir(), origin.URL, clock)
	expect(t, ask(t, h, "GET", "/blob", nil), 200, "MISS", string(v1))

	req, err := http.NewRequest(http.MethodGet, h.public.URL+"/blob", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := h.public.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Varydock-Cache") != "HIT" {
		t.Fatalf("status=%d cache=%q", resp.StatusCode, resp.Header.Get("X-Varydock-Cache"))
	}
	if resp.Header.Get("ETag") != `"v1"` || resp.Header.Get("Content-Length") != strconv.Itoa(len(v1)) {
		t.Fatalf("selected generation headers: %v", resp.Header)
	}
	first := make([]byte, 64<<10)
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatal(err)
	}

	// The cached representation goes stale and the origin replaces it; a
	// second client publishes the new generation mid-stream.
	_, _ = clock.Advance(11)
	version.Store(2)
	expect(t, ask(t, h, "GET", "/blob", nil), 200, "MISS", string(v2))

	rest, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := append(first, rest...); !bytes.Equal(got, v1) {
		t.Fatalf("slow reader received %d bytes that are not the selected generation", len(got))
	}
	expect(t, ask(t, h, "GET", "/blob", nil), 200, "HIT", string(v2))
}

// A cached body is verified before the success status: a corrupt object
// keeps the original fallback behavior instead of serving bad bytes.
func TestCorruptCachedBodyFallsBack(t *testing.T) {
	clock := observe.NewClock(epoch)
	var version atomic.Int32
	body := []byte("chapter-one: the cached bytes stay intact")
	origin := blobOrigin(clock, &version, body, nil)
	defer origin.Close()
	h := start(t, t.TempDir(), origin.URL, clock)
	expect(t, ask(t, h, "GET", "/item", nil), 200, "MISS", string(body))

	corrupt := func() {
		sum := sha256.Sum256(body)
		path := filepath.Join(h.root, "objects", hex.EncodeToString(sum[:]))
		file, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if _, err := file.WriteAt([]byte("CORRUPTED"), 0); err != nil {
			t.Fatal(err)
		}
	}

	corrupt()
	expect(t, ask(t, h, "GET", "/item", nil), 200, "MISS", string(body))
	if got := h.cache.Status().ReadFailures; got != 1 {
		t.Fatalf("read failures after corrupt hit: %d", got)
	}

	corrupt()
	only := http.Header{"Cache-Control": {"only-if-cached"}}
	expect(t, ask(t, h, "GET", "/item", only), 504, "UNAVAILABLE", "cached response body is unavailable\n")
	if got := h.cache.Status().ReadFailures; got != 2 {
		t.Fatalf("read failures after only-if-cached: %d", got)
	}
}
