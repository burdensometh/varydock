package variant

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"net/http"
	"sort"
	"strings"
)

var (
	ErrWildcard = errors.New("wildcard vary")
	ErrField    = errors.New("invalid vary field")
	ErrLimit    = errors.New("vary identity exceeds allowed size")
)

const (
	maxFields     = 16
	maxValueBytes = 16 << 10
)

// Field names one Vary field and the ordered request values captured for it.
// Values is always serialized, including as an explicit empty array, so a
// present field with an empty value stays distinguishable from an absent
// field. Repeated header lines appear as multiple entries, in wire order.
type Field struct {
	Name   string   `json:"name"`
	Values []string `json:"values"`
}

type Identity struct {
	Key    string  `json:"key"`
	Fields []Field `json:"fields"`
}

// Names reads every Vary field line. The result preserves the field set, even
// if the origin changes its spelling, order, or the number of field lines.
func Names(h http.Header) ([]string, error) {
	fields := make(map[string]struct{})
	for _, line := range h.Values("Vary") {
		for _, item := range strings.Split(line, ",") {
			name := strings.TrimSpace(item)
			if name == "" {
				continue
			}
			if name == "*" {
				return nil, ErrWildcard
			}
			if !fieldName(name) {
				return nil, ErrField
			}
			fields[http.CanonicalHeaderKey(name)] = struct{}{}
			if len(fields) > maxFields {
				return nil, ErrLimit
			}
		}
	}
	result := make([]string, 0, len(fields))
	for name := range fields {
		result = append(result, name)
	}
	sort.Strings(result)
	return result, nil
}

func Capture(names []string, h http.Header) (Identity, error) {
	id := Identity{Fields: make([]Field, 0, len(names))}
	bytes := 0
	for _, name := range names {
		values := h.Values(name)
		field := Field{Name: name, Values: make([]string, len(values))}
		for i, value := range values {
			field.Values[i] = strings.Trim(value, " \t")
			bytes += len(field.Values[i]) + 1
		}
		if bytes > maxValueBytes {
			return Identity{}, ErrLimit
		}
		id.Fields = append(id.Fields, field)
	}
	id.Key = fingerprint(id.Fields)
	return id, id.Validate()
}

func (id Identity) Validate() error {
	if len(id.Fields) > maxFields {
		return ErrLimit
	}
	var previous string
	bytes := 0
	for _, f := range id.Fields {
		if f.Name <= previous || !fieldName(f.Name) || f.Name != http.CanonicalHeaderKey(f.Name) {
			return ErrField
		}
		previous = f.Name
		for _, value := range f.Values {
			bytes += len(value) + 1
			if bytes > maxValueBytes {
				return ErrLimit
			}
		}
	}
	if id.Key != fingerprint(id.Fields) {
		return errors.New("vary identity fingerprint mismatch")
	}
	return nil
}

func (id Identity) Matches(h http.Header) bool {
	for _, f := range id.Fields {
		values := h.Values(f.Name)
		if len(values) != len(f.Values) {
			return false
		}
		for i, value := range values {
			if strings.Trim(value, " \t") != f.Values[i] {
				return false
			}
		}
	}
	return true
}

func (id Identity) FieldNames() []string {
	names := make([]string, len(id.Fields))
	for i, f := range id.Fields {
		names[i] = f.Name
	}
	return names
}

func (id Identity) SameNames(names []string) bool {
	if len(names) != len(id.Fields) {
		return false
	}
	for i, name := range names {
		if name != id.Fields[i].Name {
			return false
		}
	}
	return true
}

func (id Identity) Clone() Identity {
	copyID := Identity{Key: id.Key, Fields: make([]Field, len(id.Fields))}
	for i, field := range id.Fields {
		copyID.Fields[i] = Field{Name: field.Name, Values: append([]string(nil), field.Values...)}
	}
	return copyID
}

func fingerprint(fields []Field) string {
	h := sha256.New()
	writeLength(h, len(fields))
	for _, f := range fields {
		writeString(h, f.Name)
		writeLength(h, len(f.Values))
		for _, v := range f.Values {
			writeString(h, v)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeLength(h hash.Hash, n int) {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], uint64(n))
	_, _ = h.Write(encoded[:])
}

func writeString(h hash.Hash, s string) {
	writeLength(h, len(s))
	_, _ = h.Write([]byte(s))
}

func fieldName(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			strings.ContainsRune("!#$%&'+-.^`_|~", c) {
			continue
		}
		return false
	}
	return true
}
