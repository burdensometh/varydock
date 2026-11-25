package policy

import (
	"net/http"
	"testing"
)

func TestConditionalTagLists(t *testing.T) {
	withBackslash := string([]byte{'"', 'a', '\\', '"'})
	withComma := "\"b,c\""
	saved := http.Header{"Last-Modified": {"Mon, 15 Jun 2026 12:00:00 GMT"}}
	saved.Set("ETag", withComma)
	r := make(http.Header)
	r.Set("If-None-Match", withBackslash+", W/"+withComma)
	if !NotModified(r, saved) {
		t.Fatal("comma tag after an opaque backslash tag did not match")
	}
	r.Set("If-None-Match", "\"different\"")
	r.Set("If-Modified-Since", "Tue, 16 Jun 2026 12:00:00 GMT")
	if NotModified(r, saved) {
		t.Fatal("nonmatching ETag was overridden by If-Modified-Since")
	}
	r.Del("If-None-Match")
	if !NotModified(r, saved) {
		t.Fatal("last modification time did not match")
	}
}
