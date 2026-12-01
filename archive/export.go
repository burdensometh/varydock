package archive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"varydock/observe"
	"varydock/store"
)

// ExportOptions configures one export run into a portable archive.
type ExportOptions struct {
	// SourceRoot is the v1 cache directory holding manifests/, objects/ and
	// the event journal. It is opened read-only; the source writer should be
	// stopped for a consistent multi-file snapshot.
	SourceRoot string
	// Destination is created if absent and resumed if it already holds an
	// archive produced from the same source identity.
	Destination string
	// Origin optionally restricts the export to one configured origin.
	Origin string
	// Target optionally restricts the export to one request target.
	Target string
	// Now stamps archive bookkeeping; defaults to time.Now.
	Now func() time.Time
}

// ExportSummary reports what one export run changed or found already present.
type ExportSummary struct {
	Version       int    `json:"version"`
	Destination   string `json:"destination"`
	EventsScanned uint64 `json:"events_scanned"`
	// Completed is the total number of completed deliveries in the archive.
	Completed int `json:"completed"`
	// NewDeliveries is the number of delivery files written by this run.
	NewDeliveries int `json:"new_deliveries"`
	// NewObjects is the number of unique body objects copied by this run.
	NewObjects  int   `json:"new_objects"`
	ObjectBytes int64 `json:"object_bytes"`
	// Unrecordable is the total count of sequences kept as non-deliveries.
	Unrecordable int            `json:"unrecordable"`
	Reasons      map[string]int `json:"unrecordable_reasons"`
	Resumed      bool           `json:"resumed"`
}

// Exporter performs resumable, idempotent archive construction.
type Exporter struct {
	options ExportOptions
	now     func() time.Time
	source  *store.Reader
	target  layout
	index   Index
	meta    Meta
	lock    *os.File
	known   map[uint64]struct{}
	skipped map[uint64]struct{}
	reasons map[string]int
	origins map[string]struct{}
}

// Export runs one pass over the source journal and returns the run summary.
func Export(ctx context.Context, options ExportOptions) (ExportSummary, error) {
	if options.SourceRoot == "" || options.Destination == "" {
		return ExportSummary{}, errors.New("source cache directory and archive destination are required")
	}
	if options.Now == nil {
		options.Now = func() time.Time { return time.Now().UTC() }
	}
	exporter, err := openExporter(options)
	if err != nil {
		return ExportSummary{}, err
	}
	defer exporter.Close()
	return exporter.run(ctx)
}

// Close releases the destination write lock.
func (e *Exporter) Close() error {
	if e.lock == nil {
		return nil
	}
	err := e.lock.Close()
	e.lock = nil
	return err
}

func openExporter(options ExportOptions) (*Exporter, error) {
	reader, err := store.Inspect(options.SourceRoot)
	if err != nil {
		return nil, err
	}
	target := paths(options.Destination)
	if err := target.create(); err != nil {
		return nil, err
	}
	lock, err := lockFile(target.root)
	if err != nil {
		return nil, err
	}
	// The lock is released when the process exits or the run finishes; keeping
	// the handle on the exporter ties its lifetime to the export.
	e := &Exporter{
		options: options,
		now:     options.Now,
		source:  reader,
		target:  target,
		index:   Index{Version: FormatVersion, Completed: []uint64{}, Unrecordable: []Unrecordable{}},
		known:   map[uint64]struct{}{},
		skipped: map[uint64]struct{}{},
		reasons: map[string]int{},
		origins: map[string]struct{}{},
	}
	e.lock = lock
	if err := e.loadState(); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Exporter) loadState() error {
	metaPath := e.target.root + string(os.PathSeparator) + metaFile
	if err := readJSON(metaPath, &e.meta); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		e.meta = Meta{
			Version: FormatVersion, Source: e.options.SourceRoot,
			Journal:   observe.JournalPath(e.options.SourceRoot),
			CreatedAt: e.now(),
		}
	} else {
		if e.meta.Version != FormatVersion {
			return fmt.Errorf("unsupported archive format version %d", e.meta.Version)
		}
		if e.meta.Source != e.options.SourceRoot {
			return fmt.Errorf("archive was built from %q, refusing to append from %q", e.meta.Source, e.options.SourceRoot)
		}
	}
	indexPath := e.target.root + string(os.PathSeparator) + indexFile
	if err := readJSON(indexPath, &e.index); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if e.index.Version == 0 {
		e.index.Version = FormatVersion
	}
	for _, sequence := range e.index.Completed {
		e.known[sequence] = struct{}{}
	}
	for _, entry := range e.index.Unrecordable {
		e.skipped[entry.Sequence] = struct{}{}
		e.reasons[entry.Reason]++
	}
	return nil
}
