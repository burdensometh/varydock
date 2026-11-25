package upstream

import (
	"net/http/httptrace"
	"sync"
	"time"
)

// TransportTiming uses the process clock and is separate from the timestamps
// used to evaluate freshness. A fixture can advance the cache clock without
// making a network round trip appear longer.
type TransportTiming struct {
	ElapsedMicros    int64 `json:"elapsed_us"`
	HeadersMicros    int64 `json:"headers_us,omitempty"`
	FirstByteMicros  int64 `json:"first_byte_us,omitempty"`
	ConnectionMicros int64 `json:"connection_us,omitempty"`
	ConnectionReused bool  `json:"connection_reused,omitempty"`
	WireAttempts     int   `json:"wire_attempts"`
}

type transportTrace struct {
	mu        sync.Mutex
	started   time.Time
	requested time.Time
	connected time.Time
	firstByte time.Time
	headers   time.Time
	reused    bool
	writes    int
}

func newTrace() *transportTrace {
	return &transportTrace{started: time.Now()}
}

func (t *transportTrace) callbacks() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GetConn:              t.getConn,
		GotConn:              t.gotConn,
		GotFirstResponseByte: t.gotFirstByte,
		WroteRequest:         t.wrote,
	}
}

func (t *transportTrace) getConn(_ string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.requested = time.Now()
	t.connected = time.Time{}
	t.reused = false
}

func (t *transportTrace) gotConn(info httptrace.GotConnInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.connected = time.Now()
	t.reused = info.Reused
}

func (t *transportTrace) gotFirstByte() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.firstByte.IsZero() {
		t.firstByte = time.Now()
	}
}

func (t *transportTrace) wrote(_ httptrace.WroteRequestInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.writes++
}

func (t *transportTrace) markHeaders() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.headers = time.Now()
}

func (t *transportTrace) timing() TransportTiming {
	t.mu.Lock()
	defer t.mu.Unlock()
	return TransportTiming{
		ElapsedMicros:    nonnegativeMicros(t.started, time.Now()),
		HeadersMicros:    nonnegativeMicros(t.started, t.headers),
		FirstByteMicros:  nonnegativeMicros(t.started, t.firstByte),
		ConnectionMicros: nonnegativeMicros(t.requested, t.connected),
		ConnectionReused: t.reused, WireAttempts: t.writes,
	}
}

func nonnegativeMicros(from, to time.Time) int64 {
	if from.IsZero() || to.IsZero() {
		return 0
	}
	return max(0, to.Sub(from).Microseconds())
}
