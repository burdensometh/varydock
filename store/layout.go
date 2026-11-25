package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const maxManifestBytes = 64 << 20

type layout struct {
	root      string
	manifests string
	objects   string
}

func paths(root string) layout {
	return layout{
		root:      root,
		manifests: filepath.Join(root, "manifests"),
		objects:   filepath.Join(root, "objects"),
	}
}

func (p layout) create() error {
	for _, dir := range []string{p.root, p.manifests, p.objects} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return err
		}
	}
	return syncDirectory(p.root)
}

func (p layout) statePath(key string) string {
	return filepath.Join(p.manifests, key+".json")
}

func (p layout) objectPath(key string) string {
	return filepath.Join(p.objects, key)
}

func (p layout) keys() ([]string, error) {
	entries, err := os.ReadDir(p.manifests)
	if err != nil {
		return nil, err
	}
	result := make([]string, 0, len(entries))
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || !isHash(name) {
			continue
		}
		if !entry.Type().IsRegular() {
			return nil, fmt.Errorf("%w: manifest is not a regular file: %s", ErrCorrupt, entry.Name())
		}
		result = append(result, name)
	}
	return result, nil
}

func (p layout) read(key string) (Manifest, error) {
	if !isHash(key) {
		return Manifest{}, errors.New("invalid resource key")
	}
	path := p.statePath(key)
	file, err := os.Open(path)
	if err != nil {
		return Manifest{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Manifest{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxManifestBytes {
		return Manifest{}, fmt.Errorf("%w: invalid manifest size", ErrCorrupt)
	}
	decoder := json.NewDecoder(io.LimitReader(file, maxManifestBytes+1))
	decoder.DisallowUnknownFields()
	var data Manifest
	if err := decoder.Decode(&data); err != nil {
		return data, fmt.Errorf("%w: decode %s: %v", ErrCorrupt, key, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return data, fmt.Errorf("%w: trailing manifest data", ErrCorrupt)
	}
	return data, data.validate(key)
}

func (p layout) write(key string, data Manifest, beforeRename func() error) (bool, error) {
	if err := data.validate(key); err != nil {
		return false, err
	}
	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return false, err
	}
	if len(raw)+1 > maxManifestBytes {
		return false, errors.New("manifest exceeds file size limit")
	}
	return replace(p.statePath(key), append(raw, '\n'), beforeRename)
}

// Once rename succeeds readers may see the new file, even if the following
// directory sync reports a durability error.
func replace(path string, raw []byte, beforeRename func() error) (visible bool, err error) {
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return false, err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if _, err := file.Write(raw); err != nil {
		return false, err
	}
	if err := file.Sync(); err != nil {
		return false, err
	}
	if err := file.Close(); err != nil {
		return false, err
	}
	if beforeRename != nil {
		if err := beforeRename(); err != nil {
			return false, err
		}
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return false, err
	}
	return true, syncDirectory(dir)
}

func syncDirectory(dir string) error {
	fd, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer fd.Close()
	return fd.Sync()
}

func (p layout) cleanPending() error {
	var problems []error
	for _, dir := range []string{p.manifests, p.objects} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		changed := false
		for _, entry := range entries {
			if entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), ".pending-") {
				if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
					problems = append(problems, err)
				} else {
					changed = true
				}
			}
		}
		if changed {
			problems = append(problems, syncDirectory(dir))
		}
	}
	return errors.Join(problems...)
}

func listedObjects(dir string) ([]Object, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var objects []Object
	for _, entry := range entries {
		if !isHash(entry.Name()) || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		objects = append(objects, Object{SHA256: entry.Name(), Bytes: info.Size()})
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].SHA256 < objects[j].SHA256 })
	return objects, nil
}
