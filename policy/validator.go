package policy

import (
	"net/http"
	"strings"
)

type Validator struct {
	ETag         string `json:"etag,omitempty"`
	LastModified string `json:"last_modified,omitempty"`
}

func FromHeaders(h http.Header) Validator {
	result := Validator{}
	if ParseTag(h.Get("ETag")).Valid {
		result.ETag = h.Get("ETag")
	}
	if _, err := http.ParseTime(h.Get("Last-Modified")); err == nil {
		result.LastModified = h.Get("Last-Modified")
	}
	return result
}

func (v Validator) Available() bool {
	return v.ETag != "" || v.LastModified != ""
}

func (v Validator) Apply(h http.Header) {
	h.Del("If-None-Match")
	h.Del("If-Modified-Since")
	if v.ETag != "" {
		h.Set("If-None-Match", v.ETag)
		return
	}
	if v.LastModified != "" {
		h.Set("If-Modified-Since", v.LastModified)
	}
}

type Tag struct {
	Opaque string
	Weak   bool
	Valid  bool
}

func ParseTag(s string) Tag {
	s = strings.TrimSpace(s)
	weak := strings.HasPrefix(s, "W/")
	if weak {
		s = strings.TrimPrefix(s, "W/")
	}
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return Tag{}
	}
	for i := 1; i < len(s)-1; i++ {
		if s[i] <= ' ' || s[i] == '"' || s[i] == 127 {
			return Tag{}
		}
	}
	return Tag{Opaque: s[1 : len(s)-1], Weak: weak, Valid: true}
}

func WeakEqual(left, right string) bool {
	a, b := ParseTag(left), ParseTag(right)
	return a.Valid && b.Valid && a.Opaque == b.Opaque
}

// StrongTag reports whether the field value is a syntactically valid entity
// tag without the W/ weakness prefix. Two strong tags denote the same bytes
// only when their opaque values are identical.
func StrongTag(s string) bool {
	t := ParseTag(s)
	return t.Valid && !t.Weak
}

func NotModified(request, stored http.Header) bool {
	raw := request.Values("If-None-Match")
	if len(raw) != 0 {
		for _, value := range raw {
			for _, candidate := range tagList(value) {
				if candidate == "*" || WeakEqual(candidate, stored.Get("ETag")) {
					return true
				}
			}
		}
		return false
	}
	date, err := http.ParseTime(request.Get("If-Modified-Since"))
	if err != nil {
		return false
	}
	modified, err := http.ParseTime(stored.Get("Last-Modified"))
	return err == nil && !modified.After(date)
}

func tagList(s string) []string {
	var tags []string
	quoted := false
	start := 0
	for i, r := range s {
		switch r {
		case '"':
			// A backslash in an opaque ETag has no escape semantics.
			quoted = !quoted
		case ',':
			if !quoted {
				tags = append(tags, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	return append(tags, strings.TrimSpace(s[start:]))
}
