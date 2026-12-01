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

// Diagnose inspects entries independently. A bad manifest or segment does
// not hide valid resources or object files from the operator's report.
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
	if err := r.diagnoseSegments(&d); err != nil {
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

// diagnoseSegments walks every segmented resource. The index and each
// segment are verified independently so a bad segment is located precisely
// while sibling resources remain readable.
func (r *Reader) diagnoseSegments(d *Diagnosis) error {
	entries, err := os.ReadDir(r.layout.segments)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read segments: %w", err)
	}
	for _, entry := range entries {
		relative := filepath.ToSlash(filepath.Join("segments", entry.Name()))
		if !entry.IsDir() {
			if strings.HasPrefix(entry.Name(), ".pending-") {
				d.Pending = append(d.Pending, relative)
				continue
			}
			_ = addDiagnostic(d, relative, "segment-name", errors.New("unexpected segments entry"))
			continue
		}
		key := entry.Name()
		if !isHash(key) {
			_ = addDiagnostic(d, relative, "segment-name", errors.New("unexpected resource directory name"))
			continue
		}
		// A resource repaired or retired back to a v1 manifest is no longer
		// segmented; its leftover segment directory is inert and must not
		// be diagnosed against the v1 authority.
		if _, err := os.Stat(r.layout.statePath(key)); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			_ = addDiagnostic(d, relative, "segment-stat", err)
			continue
		}
		manifest, _, err := r.layout.readSegmented(key)
		if err != nil {
			var bad Corruption
			if errors.As(err, &bad) {
				kind := "segment-read"
				if bad.Segment < 0 {
					kind = "segment-index"
				}
				_ = addDiagnostic(d, filepath.ToSlash(bad.Path), kind, errors.New(bad.Detail))
				continue
			}
			return err
		}
		d.Manifests = append(d.Manifests, manifest)
	}
	return nil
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
