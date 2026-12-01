package variant

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestWireRoundTripPreservesValueSemantics(t *testing.T) {
	// The three shapes the encoding must keep apart: an absent field, a
	// present-but-empty value, and repeated lines for one field.
	cases := []struct {
		name   string
		names  []string
		header http.Header
	}{
		{
			name:   "no vary fields",
			names:  nil,
			header: http.Header{"Accept-Language": {"en"}},
		},
		{
			name:   "present single empty value",
			names:  []string{"Accept-Language"},
			header: http.Header{"Accept-Language": {""}},
		},
		{
			name:   "repeated field lines",
			names:  []string{"Accept-Language"},
			header: http.Header{"Accept-Language": {"en", "fr"}},
		},
		{
			name:   "empty value among repeated lines",
			names:  []string{"Accept-Language", "X-Tenant"},
			header: http.Header{"Accept-Language": {"", "en"}, "X-Tenant": {"acme"}},
		},
		{
			name:   "field present with whitespace-trimmed empty value",
			names:  []string{"X-Tenant"},
			header: http.Header{"X-Tenant": {"  "}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, err := Capture(tc.names, tc.header)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := EncodeV2(id)
			if err != nil {
				t.Fatal(err)
			}
			decoded, version, err := DecodeWire(raw)
			if err != nil {
				t.Fatal(err)
			}
			if version != VersionV2 {
				t.Fatalf("version = %q, want v2", version)
			}
			if !reflect.DeepEqual(decoded, id) {
				t.Fatalf("round trip changed identity\n got %+v\nwant %+v", decoded, id)
			}
			if decoded.Key != id.Key {
				t.Fatalf("fingerprint drifted: %q vs %q", decoded.Key, id.Key)
			}
			// Selection semantics survive the re-encoding.
			if !decoded.Matches(tc.header) {
				t.Fatal("decoded identity no longer matches the request headers")
			}
		})
	}
}

func TestLegacyV1DecodeMatchesV2Fingerprint(t *testing.T) {
	header := http.Header{"Accept-Language": {"en", "fr"}, "X-Tenant": {""}}
	id, err := Capture([]string{"Accept-Language", "X-Tenant"}, header)
	if err != nil {
		t.Fatal(err)
	}
	// Reproduce the pre-migration on-disk shape: a bare array of fields.
	legacy, err := json.Marshal(id.Fields)
	if err != nil {
		t.Fatal(err)
	}
	fromV1, version, err := DecodeWire(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if version != VersionV1 {
		t.Fatalf("version = %q, want v1", version)
	}
	if fromV1.Key != id.Key {
		t.Fatalf("v1 key %q != canonical key %q", fromV1.Key, id.Key)
	}
	if !reflect.DeepEqual(fromV1.Fields, id.Fields) {
		t.Fatalf("v1 decode lost value semantics: %+v vs %+v", fromV1.Fields, id.Fields)
	}

	// Re-encoding the decoded legacy identity as v2 keeps the same key.
	upgraded, err := EncodeV2(fromV1)
	if err != nil {
		t.Fatal(err)
	}
	fromV2, version, err := DecodeWire(upgraded)
	if err != nil || version != VersionV2 {
		t.Fatalf("v2 decode: version=%q err=%v", version, err)
	}
	if fromV2.Key != id.Key {
		t.Fatalf("v2 transcoding changed variant identity: %q vs %q", fromV2.Key, id.Key)
	}
}

func TestV2EnvelopeDistinguishesAbsentFromEmpty(t *testing.T) {
	// A field carrying one empty value serializes with an explicit empty
	// values array; an absent field produces no entry at all.
	empty, err := Capture([]string{"X-Tenant"}, http.Header{"X-Tenant": {""}})
	if err != nil {
		t.Fatal(err)
	}
	absent, err := Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	emptyRaw, err := EncodeV2(empty)
	if err != nil {
		t.Fatal(err)
	}
	absentRaw, err := EncodeV2(absent)
	if err != nil {
		t.Fatal(err)
	}
	var emptyEnvelope, absentEnvelope wireV2
	if err := json.Unmarshal(emptyRaw, &emptyEnvelope); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(absentRaw, &absentEnvelope); err != nil {
		t.Fatal(err)
	}
	if len(emptyEnvelope.Fields) != 1 || emptyEnvelope.Fields[0].Name != "X-Tenant" {
		t.Fatalf("present empty value must keep its field entry: %+v", emptyEnvelope.Fields)
	}
	if len(absentEnvelope.Fields) != 0 {
		t.Fatalf("absent field must produce no entries: %+v", absentEnvelope.Fields)
	}
	// The two shapes must not collide on the wire: the empty value carries an
	// explicit "values":[] while the absent identity has no field entry.
	var emptyShape, absentShape map[string]any
	if err := json.Unmarshal(emptyRaw, &emptyShape); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(absentRaw, &absentShape); err != nil {
		t.Fatal(err)
	}
	if _, hasValues := emptyShape["fields"].([]any)[0].(map[string]any)["values"]; !hasValues {
		t.Fatal("empty-value encoding lost its explicit values array")
	}
	if string(emptyRaw) == string(absentRaw) {
		t.Fatal("absent field and empty value share an encoding")
	}
	decodedEmpty, _, err := DecodeWire(emptyRaw)
	if err != nil {
		t.Fatal(err)
	}
	if !decodedEmpty.Matches(http.Header{"X-Tenant": {""}}) {
		t.Fatal("empty-value identity lost its match after round trip")
	}
	// The present-empty identity must not match a request that omits the field.
	if decodedEmpty.Matches(nil) {
		t.Fatal("empty-value identity incorrectly matched an absent field")
	}
	// An identity with no Vary fields correctly serves any request header set
	// (RFC 7234: with no Vary, the response does not vary by request headers).
	decodedAbsent, _, err := DecodeWire(absentRaw)
	if err != nil {
		t.Fatal(err)
	}
	if !decodedAbsent.Matches(nil) || !decodedAbsent.Matches(http.Header{"X-Tenant": {""}}) {
		t.Fatal("no-vary identity should match any request header set")
	}
	if decodedEmpty.Key == decodedAbsent.Key {
		t.Fatal("empty-value and absent identities must keep distinct fingerprints")
	}
}

func TestV2EnvelopeCarriesVersionMarker(t *testing.T) {
	id, err := Capture(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeV2(id)
	if err != nil {
		t.Fatal(err)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatal(err)
	}
	if string(envelope["version"]) != `"v2"` {
		t.Fatalf("missing v2 marker in %s", raw)
	}
	if len(envelope["key"]) != 66 {
		t.Fatalf("key field missing from envelope: %s", raw)
	}
}

func TestDecodeRejectsUnknownAndTamperedEncodings(t *testing.T) {
	id, err := Capture([]string{"Accept-Language"}, http.Header{"Accept-Language": {"en"}})
	if err != nil {
		t.Fatal(err)
	}
	good, err := EncodeV2(id)
	if err != nil {
		t.Fatal(err)
	}
	var bad []json.RawMessage
	if err := json.Unmarshal(good, &bad); err == nil {
		t.Fatal("v2 envelope must not decode as a bare array")
	}
	for _, raw := range []json.RawMessage{
		json.RawMessage(`{}`),
		json.RawMessage(`{"version":"v3","key":"x","fields":[]}`),
		json.RawMessage(`{"version":"v1","key":"x","fields":[]}`),
		json.RawMessage(`{"version":"v2","key":"deadbeef","fields":[]}`),
		json.RawMessage(``),
		json.RawMessage(`not-json`),
	} {
		if _, _, err := DecodeWire(raw); err == nil {
			t.Fatalf("accepted invalid encoding %s", raw)
		}
	}
	// A legacy v1 payload decodes but cannot match a different request.
	other, err := json.Marshal([]Field{{Name: "Accept-Language", Values: []string{"fr"}}})
	if err != nil {
		t.Fatal(err)
	}
	decoded, version, err := DecodeWire(other)
	if err != nil || version != VersionV1 {
		t.Fatalf("legacy decode: version=%q err=%v", version, err)
	}
	if decoded.Matches(http.Header{"Accept-Language": {"en"}}) {
		t.Fatal("decoded identity matched the wrong request")
	}
	if !strings.Contains(string(good), "version") {
		t.Fatal("envelope shape regression")
	}
}
