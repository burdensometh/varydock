package upstream

import (
	"net/http"
	"strings"

	"varydock/policy"
	"varydock/variant"
)

var hopByHop = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

func EndToEnd(headers http.Header) http.Header {
	result := headers.Clone()
	if result == nil {
		result = make(http.Header)
	}
	for _, line := range headers.Values("Connection") {
		for _, item := range strings.Split(line, ",") {
			result.Del(strings.TrimSpace(item))
		}
	}
	for _, name := range hopByHop {
		result.Del(name)
	}
	return result
}

func RequestHeaders(source http.Header) http.Header {
	headers := EndToEnd(source)
	// An explicit empty field suppresses Transport's automatic user agent.
	if len(headers.Values("User-Agent")) == 0 {
		headers.Set("User-Agent", "")
	}
	return headers
}

func Identity(header http.Header, sent http.Header) (variant.Identity, error) {
	names, err := variant.Names(header)
	if err != nil {
		return variant.Identity{}, err
	}
	for _, name := range names {
		switch name {
		case "If-None-Match", "If-Modified-Since", "If-Match", "If-Unmodified-Since",
			"Range", "If-Range", "Cache-Control", "Pragma", "Connection", "Transfer-Encoding",
			"Content-Length":
			// Our origin conditional request can carry different values.
			return variant.Identity{}, variant.ErrField
		}
	}
	return variant.Capture(names, RequestHeaders(sent))
}

type Validation string

const (
	Validated          Validation = "validated"
	ChangedVary        Validation = "changed-vary"
	DifferentValidator Validation = "different-validator"
	Unsuitable         Validation = "unsuitable-304"
)

type Merge struct {
	Header   http.Header
	Decision Validation
}

// MergeNotModified updates fields used by the v1 freshness model. A successful
// validation can change the metadata age anchor but never the object's bytes.
func MergeNotModified(saved http.Header, id variant.Identity, used policy.Validator, response Response) Merge {
	if response.Status != http.StatusNotModified || !used.Available() {
		return Merge{Decision: Unsuitable}
	}
	h := response.Header
	if len(h.Values("Vary")) != 0 {
		names, err := variant.Names(h)
		if err != nil || !id.SameNames(names) {
			return Merge{Decision: ChangedVary}
		}
	}
	if tag := h.Get("ETag"); tag != "" && used.ETag != "" && !policy.WeakEqual(tag, used.ETag) {
		return Merge{Decision: DifferentValidator}
	}
	if used.ETag == "" {
		if modified := h.Get("Last-Modified"); modified != "" && modified != used.LastModified {
			return Merge{Decision: DifferentValidator}
		}
	}
	merged := saved.Clone()
	merged.Del("Age")
	for _, name := range []string{"Age", "Date", "Cache-Control", "Expires", "Etag", "Last-Modified", "Vary"} {
		if values := h.Values(name); len(values) != 0 {
			merged[http.CanonicalHeaderKey(name)] = append([]string(nil), values...)
		}
	}
	if len(h.Values("Set-Cookie")) != 0 || !policy.Continuous(merged, response.Timing) {
		return Merge{Decision: Unsuitable}
	}
	return Merge{Header: merged, Decision: Validated}
}
