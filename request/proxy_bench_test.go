package request_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"varydock/observe"
)

func BenchmarkHotRevalidate(b *testing.B) {
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	h := start(b, b.TempDir(), origin.URL, clock)
	expect(b, ask(b, h, "GET", "/hot", nil), 200, "MISS", "/hot::1")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = clock.Advance(10)
		expect(b, ask(b, h, "GET", "/hot", nil), 200, "REVALIDATED", "/hot::1")
	}
	b.StopTimer()
	b.ReportMetric(float64(len(f.seen())-1)/float64(b.N), "origin/op")
}

func BenchmarkWideVariantHit(b *testing.B) {
	const width = 512
	clock := observe.NewClock(epoch)
	f := &fixture{clock: clock, version: 1}
	origin := httptest.NewServer(http.HandlerFunc(f.handle))
	defer origin.Close()
	h := start(b, b.TempDir(), origin.URL, clock)
	for i := 0; i < width; i++ {
		lang := "x-" + strconv.Itoa(i)
		value := ask(b, h, "GET", "/wide", http.Header{"Accept-Language": {lang}})
		expect(b, value, 200, "MISS", "/wide:"+lang+":1")
	}
	before := h.cache.Status()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lang := "x-" + strconv.Itoa((i*29)%width)
		expect(b, ask(b, h, "GET", "/wide", http.Header{"Accept-Language": {lang}}), 200, "HIT", "/wide:"+lang+":1")
	}
	b.StopTimer()
	after := h.cache.Status()
	b.ReportMetric(float64(after.Comparisons-before.Comparisons)/float64(b.N), "candidates/op")
	b.ReportMetric(float64(after.BodyOpens-before.BodyOpens)/float64(b.N), "opens/op")
}

func BenchmarkLargeObject(b *testing.B) {
	const size = 2 << 20
	clock := observe.NewClock(epoch)
	data := bytes.Repeat([]byte("0123456789abcdef"), size/16)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", epoch.Format(http.TimeFormat))
		w.Header().Set("Cache-Control", "max-age=60")
		http.ServeContent(w, r, "", epoch, bytes.NewReader(data))
	}))
	defer origin.Close()
	h := start(b, b.TempDir(), origin.URL, clock)
	if got := ask(b, h, "GET", "/blob", nil); got.code != 200 || len(got.body) != size {
		b.Fatal("could not preload object")
	}
	for _, span := range []struct {
		name, header string
		count        int
		status       int
		outcome      string
	}{
		{"full-hit", "", size, 200, "HIT"},
		{"source-range", "bytes=524288-528383", 4096, 206, "BYPASS"},
	} {
		b.Run(span.name, func(b *testing.B) {
			headers := make(http.Header)
			if span.header != "" {
				headers.Set("Range", span.header)
			}
			before := h.cache.Status()
			b.SetBytes(int64(span.count))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got := ask(b, h, "GET", "/blob", headers)
				if got.code != span.status || len(got.body) != span.count || got.header.Get("X-Varydock-Cache") != span.outcome {
					b.Fatalf("response %s", fmt.Sprint(got.code, len(got.body), got.header))
				}
			}
			b.StopTimer()
			after := h.cache.Status()
			b.ReportMetric(float64(after.BodyBytes-before.BodyBytes)/float64(b.N), "disk-B/op")
		})
	}
}
