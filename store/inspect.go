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
	keys, err := r.layout.keys()
	if err != nil {
		return nil, err
	}
	data := make([]Manifest, 0, len(keys))
	for _, key := range keys {
		manifest, err := r.layout.read(key)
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
