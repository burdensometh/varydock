package store

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"varydock/variant"
)

const (
	DefaultMaxVariants = 4096
	DefaultObjectLimit = 32 << 20
)

type Config struct {
	Root             string
	MaxVariants      int
	MaxObject        int64
	MaxResourceBytes int64
	Now              func() time.Time
	Hook             Hook
}

type Cache struct {
	mu            sync.RWMutex
	layout        layout
	lock          *os.File
	current       map[string]*snapshot
	maxVariants   int
	maxObject     int64
	resourceLimit int64
	now           func() time.Time
	hook          Hook
	migrating     map[string]struct{}
	stats         counters
}

type counters struct {
	selections      atomic.Uint64
	comparisons     atomic.Uint64
	bodyOpens       atomic.Uint64
	bodyBytes       atomic.Uint64
	readFailures    atomic.Uint64
	writes          atomic.Uint64
	metadataUpdates atomic.Uint64
	conflicts       atomic.Uint64
	retirements     atomic.Uint64
}

type Status struct {
	Format          int    `json:"format"`
	Resources       int    `json:"resources"`
	Segmented       int    `json:"segmented_resources"`
	Corrupt         int    `json:"corrupt_resources"`
	Variants        int    `json:"variants"`
	ActiveObjects   int    `json:"active_objects"`
	ActiveBytes     int64  `json:"active_bytes"`
	Selections      uint64 `json:"selections"`
	Comparisons     uint64 `json:"comparisons"`
	BodyOpens       uint64 `json:"body_opens"`
	BodyBytes       uint64 `json:"body_bytes"`
	ReadFailures    uint64 `json:"read_failures"`
	Writes          uint64 `json:"writes"`
	MetadataUpdates uint64 `json:"metadata_updates"`
	Conflicts       uint64 `json:"conflicts"`
	Retirements     uint64 `json:"retirements"`
}

func Open(config Config) (*Cache, error) {
	if config.Root == "" {
		return nil, errors.New("cache directory is required")
	}
	if config.MaxVariants < 0 || config.MaxVariants > 65536 ||
		config.MaxObject < 0 || config.MaxObject > MaxObjectBytes ||
		config.MaxResourceBytes < 0 || config.MaxResourceBytes > MaxResourceBytes {
		return nil, errors.New("invalid cache capacity")
	}
	if config.MaxVariants == 0 {
		config.MaxVariants = DefaultMaxVariants
	}
	if config.MaxObject == 0 {
		config.MaxObject = DefaultObjectLimit
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	p := paths(config.Root)
	if err := p.create(); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(p.root, ".writer.lock"), os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	cache := &Cache{
		layout: p, lock: lock, current: make(map[string]*snapshot),
		maxVariants: config.MaxVariants, maxObject: config.MaxObject, now: config.Now, hook: config.Hook,
		resourceLimit: config.MaxResourceBytes, migrating: make(map[string]struct{}),
	}
	if err := cache.load(); err != nil {
		cache.Close()
		return nil, err
	}
	return cache, nil
}

func (c *Cache) load() error {
	if err := c.layout.cleanPending(); err != nil {
		return err
	}
	keys, err := c.layout.keys()
	if err != nil {
		return err
	}
	segmented, err := c.layout.segmentKeys()
	if err != nil {
		return err
	}
	all := make(map[string]struct{}, len(keys)+len(segmented))
	for _, key := range keys {
		all[key] = struct{}{}
	}
	for _, key := range segmented {
		all[key] = struct{}{}
	}
	for key := range all {
		data, isSegmented, err := c.layout.loadState(key)
		if err != nil {
			var bad Corruption
			if errors.As(err, &bad) {
				// A bad segment isolates one resource: keep it marked
				// unavailable instead of failing the whole cache open.
				c.current[key] = corruptSnapshot(bad)
				c.stats.readFailures.Add(1)
				continue
			}
			return fmt.Errorf("open cache resource %s: %w", key, err)
		}
		snap := snapshotOf(data)
		snap.segmented = isSegmented
		c.current[key] = snap
	}
	return nil
}

func (c *Cache) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lock == nil {
		return nil
	}
	err := c.lock.Close()
	c.lock = nil
	return err
}

func (c *Cache) Select(resource Resource, headers http.Header) View {
	c.mu.RLock()
	s := c.current[resource.Key()]
	c.mu.RUnlock()

	view := View{Resource: resource, snapshot: s}
	c.stats.selections.Add(1)
	if s == nil || s.corrupt != nil {
		// An unknown resource is a plain miss; a corrupt resource is a
		// miss the caller may surface as an origin fallback. No record
		// assembled from a bad segment is ever exposed here.
		return view
	}
	match := variant.Select(s.candidates, headers)
	view.Compared = match.Compared
	view.Matches = match.Matches
	c.stats.comparisons.Add(uint64(match.Compared))
	if match.Index >= 0 {
		record := s.data.Records[match.Index].clone()
		view.Record = &record
	}
	return view
}

func (c *Cache) Status() Status {
	result := Status{Format: SegmentFormat}
	c.mu.RLock()
	for _, s := range c.current {
		if s.corrupt != nil {
			result.Corrupt++
			continue
		}
		result.Resources++
		if s.segmented {
			result.Segmented++
		}
		result.Variants += len(s.data.Records)
		seen := make(map[string]struct{})
		for _, r := range s.data.Records {
			if _, present := seen[r.Object.SHA256]; !present {
				seen[r.Object.SHA256] = struct{}{}
				result.ActiveObjects++
				result.ActiveBytes += r.Object.Bytes
			}
		}
	}
	c.mu.RUnlock()
	result.Selections = c.stats.selections.Load()
	result.Comparisons = c.stats.comparisons.Load()
	result.BodyOpens = c.stats.bodyOpens.Load()
	result.BodyBytes = c.stats.bodyBytes.Load()
	result.ReadFailures = c.stats.readFailures.Load()
	result.Writes = c.stats.writes.Load()
	result.MetadataUpdates = c.stats.metadataUpdates.Load()
	result.Conflicts = c.stats.conflicts.Load()
	result.Retirements = c.stats.retirements.Load()
	return result
}

// Corruptions reports every resource whose segmented metadata failed
// verification, located down to the bad segment.
func (c *Cache) Corruptions() []Corruption {
	c.mu.RLock()
	defer c.mu.RUnlock()
	result := make([]Corruption, 0)
	for key, s := range c.current {
		if s.corrupt != nil {
			issue := *s.corrupt
			if issue.ResourceKey == "" {
				issue.ResourceKey = key
			}
			result = append(result, issue)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].ResourceKey != result[j].ResourceKey {
			return result[i].ResourceKey < result[j].ResourceKey
		}
		return result[i].Segment < result[j].Segment
	})
	return result
}

func activeObjects(snapshots map[string]*snapshot) map[string]Object {
	active := make(map[string]Object)
	for _, s := range snapshots {
		if s.corrupt != nil {
			continue
		}
		for _, record := range s.data.Records {
			active[record.Object.SHA256] = record.Object
		}
	}
	return active
}
