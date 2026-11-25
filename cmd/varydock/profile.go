package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const maxProfile = 16 << 10

// Profile keys use the same names as serve flags. Applying an already parsed
// profile through FlagSet keeps the command line and file validation in sync.
func applyProfile(flags *flag.FlagSet, filename string) error {
	if filename == "" {
		return nil
	}
	values, err := readProfile(filename)
	if err != nil {
		return fmt.Errorf("profile %s: %w", filename, err)
	}
	explicit := make(map[string]bool)
	flags.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	var names []string
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		item := flags.Lookup(name)
		if item == nil || name == "config" {
			return fmt.Errorf("unknown serve profile field %q", name)
		}
		getter, ok := item.Value.(flag.Getter)
		if !ok {
			return fmt.Errorf("field %q cannot be configured from a profile", name)
		}
		text, err := profileFlag(getter.Get(), values[name])
		if err != nil {
			return fmt.Errorf("profile field %q: %w", name, err)
		}
		if explicit[name] {
			continue
		}
		if name == "cache-dir" && text != "" && !filepath.IsAbs(text) {
			text = filepath.Join(filepath.Dir(filename), text)
		}
		if err := flags.Set(name, text); err != nil {
			return fmt.Errorf("profile field %q: %w", name, err)
		}
	}
	return nil
}

func readProfile(path string) (map[string]json.RawMessage, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxProfile+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxProfile {
		return nil, errors.New("profile exceeds 16 KiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') {
		return nil, errors.New("expected a JSON object")
	}
	result := make(map[string]json.RawMessage)
	for decoder.More() {
		k, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		name := k.(string)
		if _, duplicate := result[name]; duplicate {
			return nil, fmt.Errorf("repeated profile field %q", name)
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		result[name] = value
	}
	if last, err := decoder.Token(); err != nil || last != json.Delim('}') {
		return nil, errors.New("unclosed profile object")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("trailing data after profile object")
	}
	return result, nil
}

func profileFlag(value any, raw json.RawMessage) (string, error) {
	data := strings.TrimSpace(string(raw))
	switch value.(type) {
	case bool:
		if data == "true" || data == "false" {
			return data, nil
		}
		return "", errors.New("expected a JSON boolean")
	case int, int64:
		if _, err := strconv.ParseInt(data, 10, 64); err != nil {
			return "", errors.New("expected a JSON integer")
		}
		return data, nil
	default:
		var text string
		if !strings.HasPrefix(data, "\"") || json.Unmarshal(raw, &text) != nil {
			return "", errors.New("expected a JSON string")
		}
		return text, nil
	}
}
