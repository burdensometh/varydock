package upstream

import (
	"net/http"
	"testing"

	"varydock/policy"
	"varydock/variant"
)

func savedRepresentation(t *testing.T, header http.Header) variant.Identity {
	t.Helper()
	names, err := variant.Names(header)
	if err != nil {
		t.Fatal(err)
	}
	id, err := variant.Capture(names, header)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func strongValidator(tag string) policy.Validator {
	return policy.Validator{ETag: tag}
}

func TestMergeHeadValidationRequiresStrongMatchingTagAndLength(t *testing.T) {
	saved := http.Header{"Etag": {`"v1"`}}
	saved.Set("Content-Length", "3")
	id := savedRepresentation(t, saved)
	timing := policy.Timing{}
	cases := []struct {
		name   string
		header http.Header
		used   policy.Validator
		status int
		want   Validation
	}{
		{"matching", http.Header{"Etag": {`"v1"`}, "Content-Length": {"3"}}, strongValidator(`"v1"`), 200, Validated},
		{"length", http.Header{"Etag": {`"v1"`}, "Content-Length": {"4"}}, strongValidator(`"v1"`), 200, Contradicted},
		{"tag", http.Header{"Etag": {`"v2"`}, "Content-Length": {"3"}}, strongValidator(`"v1"`), 200, Contradicted},
		{"weak answer", http.Header{"Etag": {`W/"v1"`}, "Content-Length": {"3"}}, strongValidator(`"v1"`), 200, Contradicted},
		{"weak request", http.Header{"Etag": {`W/"v1"`}, "Content-Length": {"3"}}, strongValidator(`W/"v1"`), 200, Unsuitable},
		{"no length", http.Header{"Etag": {`"v1"`}}, strongValidator(`"v1"`), 200, Unsuitable},
		{"unparsable length", http.Header{"Etag": {`"v1"`}, "Content-Length": {"n/a"}}, strongValidator(`"v1"`), 200, Unsuitable},
		{"not complete", http.Header{"Etag": {`"v1"`}, "Content-Length": {"3"}}, strongValidator(`"v1"`), 304, Unsuitable},
		{"set cookie", http.Header{"Etag": {`"v1"`}, "Content-Length": {"3"}, "Set-Cookie": {"a=b"}}, strongValidator(`"v1"`), 200, Unsuitable},
	}
	for _, c := range cases {
		response := Response{Status: c.status, Header: c.header, Timing: timing}
		got := MergeHeadValidation(saved, id, 3, c.used, response)
		if got.Decision != c.want {
			t.Errorf("%s: decision=%q, want %q", c.name, got.Decision, c.want)
		}
		if c.want == Validated && got.Header.Get("Content-Length") != "3" {
			t.Errorf("%s: merged header lost the representation length: %v", c.name, got.Header)
		}
	}
}

func TestMergeHeadValidationDetectsChangedVary(t *testing.T) {
	saved := http.Header{"Etag": {`"v1"`}, "Vary": {"Accept-Language"}}
	saved.Set("Content-Length", "3")
	names, err := variant.Names(http.Header{"Vary": {"Accept-Language"}})
	if err != nil {
		t.Fatal(err)
	}
	id, err := variant.Capture(names, http.Header{"Accept-Language": {"en"}})
	if err != nil {
		t.Fatal(err)
	}
	timing := policy.Timing{}
	header := http.Header{"Etag": {`"v1"`}, "Content-Length": {"3"}, "Vary": {"Accept-Language, Accept-Encoding"}}
	got := MergeHeadValidation(saved, id, 3, strongValidator(`"v1"`), Response{Status: 200, Header: header, Timing: timing})
	if got.Decision != ChangedVary {
		t.Fatalf("decision=%q, want %q", got.Decision, ChangedVary)
	}
}
