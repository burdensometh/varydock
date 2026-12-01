package archive

import (
	"time"

	"varydock/observe"
	"varydock/store"
)

// Meta describes the immutable identity and progress of an archive.
type Meta struct {
	Version   int       `json:"version"`
	Origin    string    `json:"origin"`
	Source    string    `json:"source_cache"`
	Journal   string    `json:"journal"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Delivery is the complete, self-contained record of one request sequence that
// produced a full client response. The response line, end-to-end fields and
// body are sufficient to reconstruct what the proxy wrote for that request
// without the origin or the live cache.
type Delivery struct {
	Version    int             `json:"version"`
	Sequence   uint64          `json:"sequence"`
	At         time.Time       `json:"at"`
	Resource   store.Resource  `json:"resource"`
	Method     string          `json:"method"`
	Status     int             `json:"status"`
	Outcome    observe.Outcome `json:"outcome"`
	Header     DeliveryHeader  `json:"header"`
	Body       *BodyReference  `json:"body,omitempty"`
	Generation uint64          `json:"generation"`
	Variant    string          `json:"variant"`
}

// DeliveryHeader carries the end-to-end response fields in their original
// order. Field names follow the canonical spelling used by the v1 store.
type DeliveryHeader struct {
	Fields []HeaderField `json:"fields"`
}

// HeaderField is one HTTP field line; repeated fields keep their wire order.
type HeaderField struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// BodyReference points at a content-addressed object inside the archive. A
// delivery that must not carry a body (HEAD, 304, 204) has no reference.
type BodyReference struct {
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// Unrecordable keeps a journal sequence that has no archived delivery
// discoverable, without treating it as a completed delivery.
type Unrecordable struct {
	Sequence uint64          `json:"sequence"`
	At       time.Time       `json:"at"`
	Resource store.Resource  `json:"resource"`
	Method   string          `json:"method"`
	Outcome  observe.Outcome `json:"outcome"`
	Status   int             `json:"status,omitempty"`
	Reason   string          `json:"reason"`
	Detail   string          `json:"detail,omitempty"`
}

// Index is the atomic progress marker of an archive. Completed sequences are
// listed exactly once and never removed by a later export run.
type Index struct {
	Version      int            `json:"version"`
	Completed    []uint64       `json:"completed"`
	Unrecordable []Unrecordable `json:"unrecordable"`
	// LastScannedSequence is the highest journal sequence examined by the last
	// run. The journal is append-only, so resuming re-scans only to find new
	// tails while every handled sequence is already deduped above.
	LastScannedSequence uint64 `json:"last_scanned_sequence"`
	LastSequence        uint64 `json:"last_sequence"`
	Deliveries          int    `json:"deliveries"`
	Objects             int    `json:"objects"`
	ObjectBytes         int64  `json:"object_bytes"`
}
