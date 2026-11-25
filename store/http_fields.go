package store

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

const (
	maxStoredFields     = 256
	maxStoredFieldBytes = 1 << 20
)

func validateFields(headers http.Header, object Object) error {
	count := 0
	size := 0
	for name, values := range headers {
		if !validFieldName(name) || http.CanonicalHeaderKey(name) != name {
			return fmt.Errorf("%w: invalid stored HTTP field name", ErrCorrupt)
		}
		for _, value := range values {
			count++
			size += len(name) + len(value)
			if count > maxStoredFields || size > maxStoredFieldBytes || !validFieldValue(value) {
				return fmt.Errorf("%w: invalid stored HTTP field value", ErrCorrupt)
			}
		}
		switch name {
		case "Connection", "Keep-Alive", "Proxy-Connection", "Te", "Trailer", "Transfer-Encoding", "Upgrade", "Set-Cookie":
			return fmt.Errorf("%w: non-storable field %q", ErrCorrupt, name)
		}
	}
	lengths := headers.Values("Content-Length")
	if len(lengths) != 0 {
		n, err := strconv.ParseInt(lengths[0], 10, 64)
		if len(lengths) != 1 || err != nil || n != object.Bytes {
			return fmt.Errorf("%w: Content-Length disagrees with object size", ErrCorrupt)
		}
	}
	return nil
}

func validFieldName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		lower := ch >= 'a' && ch <= 'z'
		upper := ch >= 'A' && ch <= 'Z'
		digit := ch >= '0' && ch <= '9'
		if !lower && !upper && !digit && !strings.ContainsRune("!#$%&'*+-.^\x60_|~", rune(ch)) {
			return false
		}
	}
	return true
}

func validFieldValue(s string) bool {
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch < 32 && ch != '\t') || ch == 127 {
			return false
		}
	}
	return true
}
