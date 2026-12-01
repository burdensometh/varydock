package store

import (
	"crypto/sha256"
	"encoding/hex"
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

// State is the persistence state a write request reached under the store's
// single commit contract, which body publications and metadata-only
// refreshes share.
type State int

const (
	// Uncommitted means the write never replaced the manifest: the stored
	// revision is unchanged and no commit exists.
	Uncommitted State = iota
	// Visible means the new manifest replaced the previous file but the
	// directory sync did not confirm durability; a reopen may find either
	// revision.
	Visible
	// Durable means the replacement is synced to stable storage. The
	// request event recording the delivery is journaled only after the
	// commit returns, so a process exit in between leaves a persisted
	// commit that no request log ever marks as delivered.
	Durable
)

func (s State) String() string {
	switch s {
	case Visible:
		return "visible"
	case Durable:
		return "durable"
	default:
		return "uncommitted"
	}
}

// Receipt is the outcome of a write request under the commit contract.
// Revision is zero when the request left no commit. Durable reports whether
// the commit's manifest replacement reached stable storage; the request
// journal records the delivery separately, once the response is done.
type Receipt struct {
	ResourceKey string  `json:"resource_key"`
	Revision    uint64  `json:"revision"`
	Record      *Record `json:"record,omitempty"`
	Durable     bool    `json:"durable"`
}

// State classifies how far the write request advanced through the commit
// contract.
func (r Receipt) State() State {
	switch {
	case r.Revision == 0:
		return Uncommitted
	case r.Durable:
		return Durable
	default:
		return Visible
	}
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
