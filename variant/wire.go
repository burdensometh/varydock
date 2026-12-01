package variant

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// WireVersion labels the on-disk encoding of a variant identity's field
// values. VersionV1 is the legacy bare-array encoding; VersionV2 adds an
// explicit reversible envelope so missing fields, present empty values and
// repeated field lines keep distinct, round-trippable representations.
type WireVersion string

const (
	VersionV1 WireVersion = "v1"
	VersionV2 WireVersion = "v2"
)

// wireV2 is the reversible v2 envelope. JSON field order is fixed so the
// emitted bytes are stable across processes.
type wireV2 struct {
	Version WireVersion `json:"version"`
	Key     string      `json:"key"`
	Fields  []Field     `json:"fields"`
}

// EncodeV2 renders an identity with the versioned reversible encoding. The
// fingerprint (Identity.Key) is recomputed and must match, so an identity
// cannot silently change variant while being transcoded.
func EncodeV2(id Identity) (json.RawMessage, error) {
	if err := id.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(wireV2{
		Version: VersionV2,
		Key:     id.Key,
		Fields:  normalizeFields(id.Fields),
	})
	if err != nil {
		return nil, err
	}
	return raw, nil
}

// DecodeWire parses either the legacy v1 bare-array encoding or the versioned
// v2 envelope. The returned version reports which encoding was present. Both
// paths run the same structural and fingerprint validation.
func DecodeWire(raw json.RawMessage) (Identity, WireVersion, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return Identity{}, "", errors.New("empty variant identity encoding")
	}
	if trimmed[0] == '{' {
		var envelope wireV2
		if err := json.Unmarshal(trimmed, &envelope); err != nil {
			return Identity{}, "", fmt.Errorf("decode v2 variant identity: %w", err)
		}
		switch envelope.Version {
		case VersionV2:
		case VersionV1:
			return Identity{}, "", errors.New("v1 variant identity uses the legacy array encoding")
		case "":
			return Identity{}, "", errors.New("variant identity encoding is missing its version")
		default:
			return Identity{}, "", fmt.Errorf("unsupported variant identity encoding %q", envelope.Version)
		}
		id := Identity{Key: envelope.Key, Fields: normalizeFields(envelope.Fields)}
		if err := id.Validate(); err != nil {
			return Identity{}, "", err
		}
		return id, VersionV2, nil
	}
	// Legacy v1 shape: {"name": ..., "values": ...} entries without an envelope.
	var fields []Field
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return Identity{}, "", fmt.Errorf("decode v1 variant identity: %w", err)
	}
	id := Identity{Fields: normalizeFields(fields)}
	id.Key = fingerprint(id.Fields)
	if err := id.Validate(); err != nil {
		return Identity{}, "", err
	}
	return id, VersionV1, nil
}

// normalizeFields guarantees every field carries a non-nil, possibly empty
// values slice. JSON unmarshalling turns an explicit "values":[] (and an
// omitted legacy values key) into a nil slice; collapsing both keeps the
// in-memory model canonical so an empty value always re-encodes to [] rather
// than null.
func normalizeFields(fields []Field) []Field {
	if fields == nil {
		return []Field{}
	}
	for i := range fields {
		if fields[i].Values == nil {
			fields[i].Values = []string{}
		}
	}
	return fields
}
