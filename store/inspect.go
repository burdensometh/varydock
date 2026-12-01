package store

import (
	"errors"
	"fmt"
	"os"
	"sort"
)

type Reader struct {
	layout layout
}

func Inspect(root string) (*Reader, error) {
	if root == "" {
		return nil, errors.New("cache directory is required")
	}
	l := paths(root)
	for _, dir := range []string{l.manifests, l.objects} {
		info, err := os.Stat(dir)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("inspect path is not a directory: %s", dir)
		}
	}
	return &Reader{layout: l}, nil
}

func (r *Reader) Manifests() ([]Manifest, error) {
	keys, err := r.layout.stateKeys()
	if err != nil {
		return nil, err
	}
	data := make([]Manifest, 0, len(keys))
	for _, key := range keys {
		manifest, _, err := r.layout.loadState(key)
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", key, err)
		}
		data = append(data, manifest)
	}
	sort.Slice(data, func(i, j int) bool {
		a, b := data[i].Resource, data[j].Resource
		if a.Origin != b.Origin {
			return a.Origin < b.Origin
		}
		return a.Target < b.Target
	})
	return data, nil
}

// stateKeys lists every resource key regardless of its on-disk format.
func (p layout) stateKeys() ([]string, error) {
	v1, err := p.keys()
	if err != nil {
		return nil, err
	}
	v2, err := p.segmentKeys()
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(v1)+len(v2))
	result := make([]string, 0, len(v1)+len(v2))
	for _, key := range append(append([]string{}, v1...), v2...) {
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, key)
	}
	sort.Strings(result)
	return result, nil
}

func (r *Reader) Objects() ([]Object, error) {
	return listedObjects(r.layout.objects)
}

func (r *Reader) Verify(ref Object) error {
	lease, err := r.layout.pin(ref)
	if err != nil {
		return err
	}
	defer lease.Close()
	return lease.Verify()
}

func (r *Reader) Contains(ref Object) bool {
	lease, err := r.layout.pin(ref)
	if err != nil {
		return false
	}
	lease.Close()
	return true
}
