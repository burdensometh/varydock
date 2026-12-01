package store

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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
	if staleRead(current, view, id, view.generation(id)) {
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
	if staleRead(current, view, old.Identity.Key, old.Generation) {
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

// Retire writes an empty v1 manifest while preserving the revision counter.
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
	if current.data.Revision != view.revision() {
		return c.conflict()
	}
	revision, err := nextRevision(current)
	if err != nil {
		return Receipt{}, err
	}
	receipt, err := c.commit(ctx, nil, view.Resource, revision, nil, "retire")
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
	receipt, err := c.commit(ctx, snapshotOf(truncated), view.Resource, revision, nil, "remove")
	if receipt.Revision != 0 {
		c.stats.retirements.Add(1)
	}
	return receipt, err
}

func (c *Cache) conflict() (Receipt, error) {
	c.stats.conflicts.Add(1)
	return Receipt{}, ErrConflict
}

// staleRead reports whether the resource moved past the generation the
// caller read for the variant: the persisted generation differs from the
// read one, or an emptied manifest — which no longer carries per-variant
// generations — changed revision since the view was taken. Variants the
// caller never read stay writable.
func staleRead(current *snapshot, view View, id string, read uint64) bool {
	if generation(current, id) != read {
		return true
	}
	return current != nil && len(current.data.Records) == 0 && current.data.Revision != view.revision()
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

// commit is the single persistence contract behind every write kind. The
// new manifest atomically replaces the old one (visible), the directory
// sync confirms durability, and the caller journals the request event that
// records the delivery only afterwards. A process exit before the
// replacement leaves no commit; an exit after it but before the journal
// write leaves a persisted commit that no request log marks as delivered,
// which a reopen audit reports as undelivered.
func (c *Cache) commit(ctx context.Context, current *snapshot, resource Resource, revision uint64, update *Record, kind string) (Receipt, error) {
	next := Manifest{Version: FormatVersion, Resource: resource, Revision: revision, Records: []Record{}}
	if current != nil {
		next.Records = slices.Clone(current.data.Records)
	}
	if update != nil {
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
	visible, err := c.layout.write(key, next, func() error {
		return c.check(ctx, BeforeManifest, kind, resource, revision)
	})
	if !visible {
		return Receipt{}, err
	}
	c.current[key] = snapshotOf(next)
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
