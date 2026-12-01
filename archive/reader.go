package archive

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"varydock/store"
)

// Archive is a read-only handle to a portable delivery archive. It needs no
// source cache or origin: every delivery and object lives under Root.
type Archive struct {
	Root   string
	meta   Meta
	index  Index
	layout layout
}

// Open validates an archive directory and loads its index.
func Open(root string) (*Archive, error) {
	if root == "" {
		return nil, errors.New("archive directory is required")
	}
	l := paths(root)
	for _, dir := range []string{l.deliveries, l.objects} {
		info, err := os.Stat(dir)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("archive path is not a directory: %s", dir)
		}
	}
	a := &Archive{Root: root, layout: l}
	if err := readJSON(filepath.Join(root, metaFile), &a.meta); err != nil {
		return nil, fmt.Errorf("read archive meta: %w", err)
	}
	if a.meta.Version != FormatVersion {
		return nil, fmt.Errorf("unsupported archive format version %d", a.meta.Version)
	}
	if err := readJSON(filepath.Join(root, indexFile), &a.index); err != nil {
		return nil, fmt.Errorf("read archive index: %w", err)
	}
	if a.index.Version != FormatVersion {
		return nil, fmt.Errorf("unsupported archive index version %d", a.index.Version)
	}
	return a, nil
}

// Meta returns the archive identity bookkeeping.
func (a *Archive) Meta() Meta { return a.meta }

// Index returns a copy of the archive progress index.
func (a *Archive) Index() Index {
	completed := append([]uint64(nil), a.index.Completed...)
	unrecordable := append([]Unrecordable(nil), a.index.Unrecordable...)
	index := a.index
	index.Completed = completed
	index.Unrecordable = unrecordable
	return index
}

// Sequences returns every completed delivery sequence in ascending order.
func (a *Archive) Sequences() []uint64 {
	return append([]uint64(nil), a.index.Completed...)
}

// Delivery reads one archived delivery by request sequence. A sequence that is
// absent or was recorded as unrecordable returns an error rather than a partial
// delivery.
func (a *Archive) Delivery(sequence uint64) (Delivery, error) {
	if !slices.Contains(a.index.Completed, sequence) {
		if entry, ok := a.unrecordable(sequence); ok {
			return Delivery{}, fmt.Errorf("sequence %d has no delivery: %s (%s)", sequence, entry.Reason, entry.Outcome)
		}
		return Delivery{}, fmt.Errorf("sequence %d is not in the archive", sequence)
	}
	var delivery Delivery
	if err := readJSON(a.layout.deliveryPath(sequence), &delivery); err != nil {
		return Delivery{}, fmt.Errorf("read delivery %d: %w", sequence, err)
	}
	if delivery.Sequence != sequence || delivery.Version != FormatVersion {
		return Delivery{}, fmt.Errorf("delivery %d is corrupt", sequence)
	}
	return delivery, nil
}

// OpenBody opens the verified body object of one delivery. Bodyless deliveries
// (HEAD, 204, 304) return a nil handle and nil error. The caller closes the
// returned file.
func (a *Archive) OpenBody(delivery Delivery) (*os.File, error) {
	if delivery.Body == nil {
		return nil, nil
	}
	path := a.layout.objectPath(delivery.Body.SHA256)
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != delivery.Body.Bytes {
		return nil, errors.Join(store.ErrCorrupt, fmt.Errorf("body for sequence %d has wrong size", delivery.Sequence))
	}
	if err := verifyObject(path, store.Object{SHA256: delivery.Body.SHA256, Bytes: delivery.Body.Bytes}); err != nil {
		return nil, fmt.Errorf("body for sequence %d: %w", delivery.Sequence, err)
	}
	return os.Open(path)
}

// ReadBody returns the full verified body bytes for convenience.
func (a *Archive) ReadBody(delivery Delivery) ([]byte, error) {
	file, err := a.OpenBody(delivery)
	if err != nil {
		return nil, err
	}
	if file == nil {
		return nil, nil
	}
	defer file.Close()
	buf := make([]byte, delivery.Body.Bytes)
	if _, err := file.ReadAt(buf, 0); err != nil {
		return nil, err
	}
	return buf, nil
}

func (a *Archive) unrecordable(sequence uint64) (Unrecordable, bool) {
	for _, entry := range a.index.Unrecordable {
		if entry.Sequence == sequence {
			return entry, true
		}
	}
	return Unrecordable{}, false
}

// Unrecordable returns the non-delivery entries, which keep failed and canceled
// attempts discoverable without counting them as completed deliveries.
func (a *Archive) Unrecordable() []Unrecordable {
	return append([]Unrecordable(nil), a.index.Unrecordable...)
}
