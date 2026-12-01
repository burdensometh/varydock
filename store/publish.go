package store

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"time"

	"varydock/policy"
	"varydock/variant"
)

type Change struct {
	Identity variant.Identity
	Header   http.Header
	Timing   policy.Timing
}

type Point string

const (
	BeforeObject   Point = "before-object"
	BeforeManifest Point = "before-manifest"
	AfterManifest  Point = "after-manifest"
)

type Operation struct {
	Point    Point    `json:"point"`
	Kind     string   `json:"kind"`
	Resource Resource `json:"resource"`
	Revision uint64   `json:"revision"`
}

type Hook func(context.Context, Operation) error

func (c *Cache) Publish(ctx context.Context, view View, change Change, body []byte) (Receipt, error) {
	if int64(len(body)) > c.maxObject || (c.resourceLimit > 0 && int64(len(body)) > c.resourceLimit) {
		return Receipt{}, ErrTooLarge
	}
	if err := view.Resource.Validate(); err != nil {
		return Receipt{}, err
	}
	key, id := view.Resource.Key(), change.Identity.Key
	ref := Object{SHA256: digest(body), Bytes: int64(len(body))}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lock == nil {
		return Receipt{}, ErrClosed
	}
	current := c.current[key]
	wasCorrupt := current != nil && current.corrupt != nil
	if wasCorrupt {
		// On-disk metadata failed verification and must not be built on.
		// A complete origin response replaces it wholesale; record the
		// replacement as a fresh revision-1 manifest.
		current = nil
		view = View{Resource: view.Resource}
	}
	if generation(current, id) != view.generation(id) ||
		(current != nil && len(current.data.Records) == 0 && current.data.Revision != view.revision()) {
		return c.conflict()
	}
	if current != nil && len(current.data.Records) > 0 &&
		!current.data.Records[0].Identity.SameNames(change.Identity.FieldNames()) {
		return Receipt{}, ErrModeChanged
	}
	revision, err := nextRevision(current)
	if err != nil {
		return Receipt{}, err
	}
	record := c.newRecord(change, ref, revision)
	if err := record.validate(); err != nil {
		return Receipt{}, err
	}
	if err := c.check(ctx, BeforeObject, "publish", view.Resource, revision); err != nil {
		return Receipt{}, err
	}
	created, err := c.ensureObject(ref, body)
	if err != nil {
		return Receipt{}, err
	}
	receipt, err := c.commit(ctx, current, view.Resource, revision, &record, "publish")
	if receipt.Revision == 0 && created {
		err = errors.Join(err, c.removeUnreferencedObject(ref))
	}
	if receipt.Revision != 0 && wasCorrupt {
		// The repair is published as v1; drop the untrusted segment
		// directory so a reopen cannot prefer the stale bad segments.
		err = errors.Join(err, c.layout.removeSegmented(key))
	}
	if receipt.Revision != 0 {
		c.stats.writes.Add(1)
	}
	return receipt, err
}

func (c *Cache) Refresh(ctx context.Context, view View, headers http.Header, timing policy.Timing) (Receipt, error) {
	if view.Record == nil {
		return Receipt{}, errors.New("metadata refresh requires a selection")
	}
	old := view.Record
	key := view.Resource.Key()

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lock == nil {
		return Receipt{}, ErrClosed
	}
	current := c.current[key]
	if current == nil || current.corrupt != nil {
		return Receipt{}, ErrConflict
	}
	if generation(current, old.Identity.Key) != old.Generation {
		return c.conflict()
	}
	persisted := current.data.Records[current.byKey[old.Identity.Key]]
	revision, err := nextRevision(current)
	if err != nil {
		return Receipt{}, err
	}
	r := c.newRecord(Change{Identity: persisted.Identity, Header: headers, Timing: timing}, persisted.Object, revision)
	receipt, err := c.commit(ctx, current, view.Resource, revision, &r, "refresh")
	if receipt.Revision != 0 {
		c.stats.metadataUpdates.Add(1)
	}
	return receipt, err
}

// Retire writes an empty manifest while preserving the revision counter.
func (c *Cache) Retire(ctx context.Context, view View) (Receipt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lock == nil {
		return Receipt{}, ErrClosed
	}
	current := c.current[view.Resource.Key()]
	if current == nil {
		return Receipt{}, nil
	}
	if current.corrupt != nil {
		return Receipt{}, *current.corrupt
	}
	if current.data.Revision != view.revision() {
		return c.conflict()
	}
	revision, err := nextRevision(current)
	if err != nil {
		return Receipt{}, err
	}
	receipt, err := c.commit(ctx, current, view.Resource, revision, nil, "retire")
	if receipt.Revision != 0 {
		c.stats.retirements.Add(1)
	}
	return receipt, err
}

// Remove invalidates a matching variant without touching the other choices
// stored under the same resource or removing an object that an old reader uses.
func (c *Cache) Remove(ctx context.Context, view View) (Receipt, error) {
	if view.Record == nil {
		return Receipt{}, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lock == nil {
		return Receipt{}, ErrClosed
	}
	current := c.current[view.Resource.Key()]
	if current == nil || current.corrupt != nil {
		return Receipt{}, ErrConflict
	}
	id := view.Record.Identity.Key
	if generation(current, id) != view.Record.Generation {
		return c.conflict()
	}
	revision, err := nextRevision(current)
	if err != nil {
		return Receipt{}, err
	}
	truncated := current.data
	truncated.Records = make([]Record, 0, len(current.data.Records)-1)
	for _, record := range current.data.Records {
		if record.Identity.Key != id {
			truncated.Records = append(truncated.Records, record)
		}
	}
	next := snapshotOf(truncated)
	next.segmented = current.segmented
	receipt, err := c.commit(ctx, next, view.Resource, revision, nil, "remove")
	if receipt.Revision != 0 {
		c.stats.retirements.Add(1)
	}
	return receipt, err
}

func (c *Cache) conflict() (Receipt, error) {
	c.stats.conflicts.Add(1)
	return Receipt{}, ErrConflict
}

func (c *Cache) newRecord(change Change, ref Object, revision uint64) Record {
	return Record{
		Identity: change.Identity.Clone(), Generation: revision, Object: ref,
		Header: change.Header.Clone(), Timing: change.Timing,
		Published: maxTime(c.now().UTC(), change.Timing.Received),
	}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (c *Cache) commit(ctx context.Context, current *snapshot, resource Resource, revision uint64, update *Record, kind string) (Receipt, error) {
	next := Manifest{Version: FormatVersion, Resource: resource, Revision: revision, Records: []Record{}}
	if current != nil && current.corrupt == nil {
		next.Records = slices.Clone(current.data.Records)
	}
	if kind == "retire" {
		// Retire keeps the revision counter but drops every record.
		next.Records = []Record{}
	} else if update != nil {
		if i := findRecord(next.Records, update.Identity.Key); i >= 0 {
			next.Records[i] = *update
		} else {
			next.Records = append(next.Records, *update)
		}
	}
	if update != nil {
		var err error
		next.Records, err = c.boundRecords(next.Records)
		if err != nil {
			return Receipt{}, err
		}
	}
	key := resource.Key()
	segmented := current != nil && current.segmented
	// An emptied resource (retire/remove of the last variant) cannot be
	// expressed as record-carrying segments. It returns to a single v1
	// file while keeping its revision counter; the old segments are
	// dropped atomically with that publication.
	useSegments := segmented && len(next.Records) > 0
	visible, err := c.writeState(key, next, useSegments, func() error {
		return c.check(ctx, BeforeManifest, kind, resource, revision)
	})
	if !visible {
		return Receipt{}, err
	}
	if segmented && !useSegments {
		_ = c.layout.removeSegmented(key)
	}
	snap := snapshotOf(next)
	snap.segmented = useSegments
	c.current[key] = snap
	receipt := Receipt{ResourceKey: key, Revision: revision, Durable: err == nil}
	if update != nil {
		record := update.clone()
		receipt.Record = &record
	}
	if err != nil {
		return receipt, fmt.Errorf("manifest is visible; sync failed: %w", err)
	}
	return receipt, c.checkAfter(ctx, kind, resource, revision)
}

// writeState persists a manifest in the requested format. Segmented writes
// publish the index atomically after every segment file is durable; v1
// writes keep the original single-file encoding.
func (c *Cache) writeState(key string, data Manifest, segmented bool, beforeRename func() error) (bool, error) {
	if segmented {
		visible, _, err := c.layout.writeSegmented(key, data, beforeRename)
		return visible, err
	}
	return c.layout.write(key, data, beforeRename)
}

// Migrate converts one v1 resource to independently verifiable segments.
// The conversion preserves every record field, variant key and body
// reference, and leaves the v1 manifest readable until the segment index is
// published. An interrupted conversion resumes on a later call or reopen.
func (c *Cache) Migrate(ctx context.Context, resource Resource) (Receipt, error) {
	if err := resource.Validate(); err != nil {
		return Receipt{}, err
	}
	key := resource.Key()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lock == nil {
		return Receipt{}, ErrClosed
	}
	if _, busy := c.migrating[key]; busy {
		return Receipt{}, errors.New("resource migration already in progress")
	}
	current := c.current[key]
	if current != nil && current.corrupt != nil {
		return Receipt{}, *current.corrupt
	}
	if current != nil && current.segmented {
		// A previous run already published the segments; only the stale
		// v1 copy may remain, which makes this a resumable no-op.
		if err := os.Remove(c.layout.statePath(key)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return Receipt{}, err
		}
		_ = syncDirectory(c.layout.manifests)
		return Receipt{ResourceKey: key, Revision: current.data.Revision, Durable: true}, nil
	}
	c.migrating[key] = struct{}{}
	defer delete(c.migrating, key)

	// Re-read the v1 manifest from disk so the conversion preserves its
	// exact records, fields, variant keys and body references.
	data, err := c.layout.read(key)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Receipt{}, nil
		}
		return Receipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	revision := data.Revision
	visible, _, err := c.layout.writeSegmented(key, data, func() error {
		return c.check(ctx, BeforeManifest, "migrate", resource, revision)
	})
	if err != nil || !visible {
		return Receipt{}, err
	}
	// The v1 copy is removed only after the segmented index is durable and
	// verified; readers therefore always see at least one complete format.
	if err := os.Remove(c.layout.statePath(key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return Receipt{ResourceKey: key, Revision: revision, Durable: false}, err
	}
	_ = syncDirectory(c.layout.manifests)
	snap := snapshotOf(data)
	snap.segmented = true
	c.current[key] = snap
	if err := c.checkAfter(ctx, "migrate", resource, revision); err != nil {
		return Receipt{ResourceKey: key, Revision: revision, Durable: true}, err
	}
	return Receipt{ResourceKey: key, Revision: revision, Durable: true}, nil
}

// MigrateAll converts every still-v1 resource and returns the resource keys
// that switched format in this call. A failing resource is reported and
// skipped, leaving the remaining resources migratable and readable.
func (c *Cache) MigrateAll(ctx context.Context) ([]Resource, []Corruption, error) {
	c.mu.Lock()
	keys := make([]string, 0, len(c.current))
	for key, snap := range c.current {
		if snap.corrupt == nil && !snap.segmented {
			keys = append(keys, key)
		}
	}
	c.mu.Unlock()

	migrated := make([]Resource, 0, len(keys))
	var problems []Corruption
	for _, key := range keys {
		c.mu.RLock()
		snap := c.current[key]
		c.mu.RUnlock()
		if snap == nil {
			continue
		}
		if _, err := c.Migrate(ctx, snap.data.Resource); err != nil {
			var bad Corruption
			if errors.As(err, &bad) {
				problems = append(problems, bad)
				continue
			}
			return migrated, problems, err
		}
		migrated = append(migrated, snap.data.Resource)
	}
	return migrated, problems, nil
}

func (c *Cache) check(ctx context.Context, point Point, kind string, resource Resource, revision uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.invoke(ctx, point, kind, resource, revision)
}

func (c *Cache) checkAfter(ctx context.Context, kind string, resource Resource, revision uint64) error {
	return c.invoke(ctx, AfterManifest, kind, resource, revision)
}

func (c *Cache) invoke(ctx context.Context, point Point, kind string, resource Resource, revision uint64) error {
	if c.hook == nil {
		return nil
	}
	return c.hook(ctx, Operation{Point: point, Kind: kind, Resource: resource, Revision: revision})
}

func findRecord(records []Record, key string) int {
	for i, record := range records {
		if record.Identity.Key == key {
			return i
		}
	}
	return -1
}

func compareGeneration(a, b Record) int {
	switch {
	case a.Generation < b.Generation:
		return -1
	case a.Generation > b.Generation:
		return 1
	default:
		return 0
	}
}
