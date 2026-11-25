package observe

import "math/bits"

// Bucket boundaries retain whole distributions in a bounded report. Buckets
// represent observed real transport time and do not move with the cache clock.
var latencyBounds = [...]uint64{100, 500, 1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000}

type Latency struct {
	Count     uint64          `json:"count"`
	MinMicros uint64          `json:"min_us"`
	MaxMicros uint64          `json:"max_us"`
	SumMicros uint64          `json:"sum_us"`
	Buckets   []LatencyBucket `json:"buckets"`
}

type LatencyBucket struct {
	UpperMicros uint64 `json:"upper_us,omitempty"`
	Count       uint64 `json:"count"`
}

func newLatency() Latency {
	result := Latency{Buckets: make([]LatencyBucket, len(latencyBounds)+1)}
	for i, upper := range latencyBounds {
		result.Buckets[i].UpperMicros = upper
	}
	return result
}

func (l *Latency) add(value uint64) {
	if l.Count == 0 || value < l.MinMicros {
		l.MinMicros = value
	}
	if value > l.MaxMicros {
		l.MaxMicros = value
	}
	l.Count++
	next, overflow := bits.Add64(l.SumMicros, value, 0)
	if overflow != 0 {
		next = ^uint64(0)
	}
	l.SumMicros = next

	for i := range l.Buckets {
		bucket := &l.Buckets[i]
		if bucket.UpperMicros == 0 || value <= bucket.UpperMicros {
			bucket.Count++
			return
		}
	}
}
