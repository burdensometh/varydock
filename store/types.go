package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"varydock/policy"
	"varydock/variant"
)

const FormatVersion = 1
const MaxObjectBytes = 1 << 30

var (
	ErrClosed      = errors.New("store is closed")
	ErrConflict    = errors.New("selection changed before publication")
	ErrModeChanged = errors.New("the response changed the resource's vary fields")
	ErrTooLarge    = errors.New("object exceeds configured limit")
	ErrCorrupt     = errors.New("cached data failed verification")
	ErrLocked      = errors.New("store already has an active writer")
)

type Resource struct {
	Origin string `json:"origin"`
	Target string `json:"target"`
}

func (r Resource) Key() string {
	return digest([]byte(r.Origin + "\x00" + r.Target))
}

func (r Resource) Validate() error {
	origin, err := url.Parse(r.Origin)
	if err != nil || origin.Scheme != "http" || origin.Host == "" || origin.User != nil ||
		origin.Path != "" || origin.RawQuery != "" || origin.ForceQuery || origin.Fragment != "" ||
		origin.Opaque != "" {
		return errors.New("invalid stored origin")
	}
	if !strings.HasPrefix(r.Target, "/") || strings.ContainsAny(r.Target, "#\x00\r\n") || len(r.Target) > 16<<10 {
		return errors.New("invalid stored request target")
	}
	return nil
}

type Object struct {
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

func (o Object) Validate() error {
	if o.Bytes < 0 || o.Bytes > MaxObjectBytes || !isHash(o.SHA256) {
		return fmt.Errorf("%w: invalid object reference", ErrCorrupt)
	}
	return nil
}

type Record struct {
	Identity   variant.Identity `json:"variant"`
	Generation uint64           `json:"generation"`
	Header     http.Header      `json:"header"`
	Timing     policy.Timing    `json:"timing"`
	Object     Object           `json:"object"`
	Published  time.Time        `json:"published"`

	// encoding records the wire format the identity was decoded from. New
	// records and migrations use the versioned v2 envelope. It is not part of
	// the logical record and never serialized directly.
	encoding variant.WireVersion
}

// recordWire keeps a stable JSON field order for both encoding generations.
type recordWire struct {
	Identity   json.RawMessage `json:"variant"`
	Generation uint64          `json:"generation"`
	Header     http.Header     `json:"header"`
	Timing     policy.Timing   `json:"timing"`
	Object     Object          `json:"object"`
	Published  time.Time       `json:"published"`
}

// IdentityVersion reports the on-disk encoding backing this record's variant
// identity. Records built in memory default to the current v2 encoding.
func (r Record) IdentityVersion() variant.WireVersion {
	if r.encoding == "" {
		return variant.VersionV2
	}
	return r.encoding
}

// MarshalJSON always emits the versioned, reversible v2 identity envelope,
// even when the record was originally decoded from a legacy v1 manifest.
func (r Record) MarshalJSON() ([]byte, error) {
	encoded, err := variant.EncodeV2(r.Identity)
	if err != nil {
		return nil, err
	}
	return json.Marshal(recordWire{
		Identity:   encoded,
		Generation: r.Generation,
		Header:     r.Header,
		Timing:     r.Timing,
		Object:     r.Object,
		Published:  r.Published,
	})
}

// UnmarshalJSON accepts both the legacy v1 bare-array identity and the v2
// versioned envelope, remembering which one was on disk.
func (r *Record) UnmarshalJSON(data []byte) error {
	var wire recordWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	id, version, err := variant.DecodeWire(wire.Identity)
	if err != nil {
		return err
	}
	*r = Record{
		Identity:   id,
		Generation: wire.Generation,
		Header:     wire.Header,
		Timing:     wire.Timing,
		Object:     wire.Object,
		Published:  wire.Published,
		encoding:   version,
	}
	return nil
}

func (r Record) clone() Record {
	r.Identity = r.Identity.Clone()
	r.Header = r.Header.Clone()
	return r
}

func (r Record) validate() error {
	if r.Generation == 0 || !r.Timing.Valid() || r.Published.IsZero() || r.Published.Before(r.Timing.Received) {
		return fmt.Errorf("%w: invalid representation generation or timing", ErrCorrupt)
	}
	if err := r.Identity.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if err := r.Object.Validate(); err != nil {
		return err
	}
	if err := validateFields(r.Header, r.Object); err != nil {
		return err
	}
	names, err := variant.Names(r.Header)
	if err != nil || !r.Identity.SameNames(names) {
		return fmt.Errorf("%w: header and variant fields disagree", ErrCorrupt)
	}
	return nil
}

type Manifest struct {
	Version  int      `json:"version"`
	Resource Resource `json:"resource"`
	Revision uint64   `json:"revision"`
	Records  []Record `json:"records"`
}

func (m Manifest) validate(key string) error {
	if m.Version != FormatVersion {
		return fmt.Errorf("unsupported cache format version %d", m.Version)
	}
	if err := m.Resource.Validate(); err != nil {
		return err
	}
	if m.Resource.Key() != key || m.Revision == 0 {
		return fmt.Errorf("%w: manifest key or revision mismatch", ErrCorrupt)
	}
	keys := make(map[string]struct{}, len(m.Records))
	revisions := make(map[uint64]struct{}, len(m.Records))
	for _, record := range m.Records {
		if err := record.validate(); err != nil {
			return err
		}
		if _, duplicate := keys[record.Identity.Key]; duplicate {
			return fmt.Errorf("%w: duplicate variant key", ErrCorrupt)
		}
		if _, duplicate := revisions[record.Generation]; duplicate || record.Generation > m.Revision {
			return fmt.Errorf("%w: invalid generation order", ErrCorrupt)
		}
		keys[record.Identity.Key] = struct{}{}
		revisions[record.Generation] = struct{}{}
	}
	return nil
}

type snapshot struct {
	data       Manifest
	candidates []variant.Candidate
	byKey      map[string]int
}

func snapshotOf(m Manifest) *snapshot {
	s := &snapshot{
		data:       m,
		candidates: make([]variant.Candidate, 0, len(m.Records)),
		byKey:      make(map[string]int, len(m.Records)),
	}
	for i, record := range m.Records {
		s.byKey[record.Identity.Key] = i
		s.candidates = append(s.candidates, variant.Candidate{ID: record.Identity, Generation: record.Generation})
	}
	return s
}

type View struct {
	Resource Resource
	Record   *Record
	Compared int
	Matches  int
	snapshot *snapshot
}

func (v View) revision() uint64 {
	if v.snapshot == nil {
		return 0
	}
	return v.snapshot.data.Revision
}

func (v View) generation(id string) uint64 {
	return generation(v.snapshot, id)
}

func generation(s *snapshot, id string) uint64 {
	if s != nil {
		if i, ok := s.byKey[id]; ok {
			return s.data.Records[i].Generation
		}
	}
	return 0
}

func nextRevision(s *snapshot) (uint64, error) {
	if s == nil {
		return 1, nil
	}
	if s.data.Revision == math.MaxUint64 {
		return 0, errors.New("resource generation exhausted")
	}
	return s.data.Revision + 1, nil
}

type Receipt struct {
	ResourceKey string  `json:"resource_key"`
	Revision    uint64  `json:"revision"`
	Record      *Record `json:"record,omitempty"`
	Durable     bool    `json:"durable"`
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func isHash(s string) bool {
	if len(s) != sha256.Size*2 || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
