package policy

import (
	"net/http"
	"strconv"
	"strings"
)

const MaxAgeSeconds = int64(1<<31 - 1)

type Directives struct {
	present map[string][]string
}

func ParseDirectives(h http.Header) Directives {
	result := Directives{present: make(map[string][]string)}
	for _, line := range h.Values("Cache-Control") {
		for _, word := range splitList(line) {
			name, value, _ := strings.Cut(word, "=")
			name = strings.ToLower(strings.TrimSpace(name))
			if name != "" {
				result.present[name] = append(result.present[name], strings.TrimSpace(value))
			}
		}
	}
	return result
}

func (d Directives) Has(name string) bool {
	return len(d.present[name]) != 0
}

func (d Directives) Seconds(name string) (int64, bool) {
	values := d.present[name]
	if len(values) != 1 {
		return 0, false
	}
	value := values[0]
	if strings.HasPrefix(value, "\"") && strings.HasSuffix(value, "\"") && len(value) > 1 {
		value = value[1 : len(value)-1]
	}
	return ParseSeconds(value)
}

func ParseSeconds(value string) (int64, bool) {
	if value == "" {
		return 0, false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil || n > uint64(MaxAgeSeconds) {
		return MaxAgeSeconds, true
	}
	return int64(n), true
}

func splitList(s string) []string {
	var parts []string
	var quote, escaped bool
	var from int
	for i, c := range s {
		if escaped {
			escaped = false
			continue
		}
		if quote && c == '\\' {
			escaped = true
			continue
		}
		if c == '"' {
			quote = !quote
		}
		if c == ',' && !quote {
			parts = append(parts, strings.TrimSpace(s[from:i]))
			from = i + 1
		}
	}
	return append(parts, strings.TrimSpace(s[from:]))
}
