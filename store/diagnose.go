package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type Diagnostic struct {
	Path   string `json:"path"`
	Kind   string `json:"kind"`
	Detail string `json:"detail"`
}

type Diagnosis struct {
	Manifests []Manifest   `json:"manifests"`
	Objects   []Object     `json:"objects"`
	Pending   []string     `json:"pending"`
	Issues    []Diagnostic `json:"issues"`
}

// Diagnose inspects entries independently. A bad manifest does not hide valid
// resources or object files from the operator's report.
func (r *Reader) Diagnose() (Diagnosis, error) {
	d := Diagnosis{Manifests: []Manifest{}, Objects: []Object{}, Pending: []string{}, Issues: []Diagnostic{}}
	if err := examine(r.layout.manifests, "manifests", &d, func(entry os.DirEntry, relative string) error {
		key, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || !isHash(key) {
			return addDiagnostic(&d, relative, "manifest-name", errors.New("unexpected manifest file name"))
		}
		manifest, err := r.layout.read(key)
		if err != nil {
			return addDiagnostic(&d, relative, "manifest-read", err)
		}
		d.Manifests = append(d.Manifests, manifest)
		return nil
	}); err != nil {
		return d, err
	}
	if err := examine(r.layout.objects, "objects", &d, func(entry os.DirEntry, relative string) error {
		if !isHash(entry.Name()) {
			return addDiagnostic(&d, relative, "object-name", errors.New("unexpected object file name"))
		}
		info, err := entry.Info()
		if err != nil {
			return addDiagnostic(&d, relative, "object-stat", err)
		}
		ref := Object{SHA256: entry.Name(), Bytes: info.Size()}
		if err := ref.Validate(); err != nil {
			return addDiagnostic(&d, relative, "object-size", err)
		}
		d.Objects = append(d.Objects, ref)
		return nil
	}); err != nil {
		return d, err
	}
	sort.Strings(d.Pending)
	return d, nil
}

func examine(dir, prefix string, result *Diagnosis, visit func(os.DirEntry, string) error) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read %s: %w", prefix, err)
	}
	for _, entry := range entries {
		relative := filepath.ToSlash(filepath.Join(prefix, entry.Name()))
		switch {
		case !entry.Type().IsRegular():
			_ = addDiagnostic(result, relative, "file-type", errors.New("expected a regular v1 data file"))
		case strings.HasPrefix(entry.Name(), ".pending-"):
			result.Pending = append(result.Pending, relative)
		default:
			if err := visit(entry, relative); err != nil {
				return err
			}
		}
	}
	return nil
}

func addDiagnostic(result *Diagnosis, path, kind string, err error) error {
	result.Issues = append(result.Issues, Diagnostic{Path: path, Kind: kind, Detail: err.Error()})
	return nil
}
