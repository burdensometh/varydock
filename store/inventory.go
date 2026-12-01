package store

import (
	"fmt"
	"net/http"
	"sort"
	"time"

	"varydock/policy"
)

type InventoryFilter struct {
	Origin string
	Target string
}

func (f InventoryFilter) includes(resource Resource) bool {
	return (f.Origin == "" || f.Origin == resource.Origin) &&
		(f.Target == "" || f.Target == resource.Target)
}

type Inventory struct {
	Version       int                 `json:"version"`
	AsOf          time.Time           `json:"as_of"`
	Resources     []InventoryResource `json:"resources"`
	Variants      int                 `json:"variants"`
	UniqueObjects int                 `json:"unique_objects"`
	LogicalBytes  int64               `json:"logical_bytes"`
	UniqueBytes   int64               `json:"unique_bytes"`
}

type InventoryResource struct {
	Resource    Resource           `json:"resource"`
	ResourceKey string             `json:"resource_key"`
	Revision    uint64             `json:"revision"`
	Variants    []InventoryVariant `json:"variants"`
	AgeLimit    int64              `json:"largest_lifetime"`
	Bytes       int64              `json:"logical_bytes"`
}

type InventoryVariant struct {
	Key        string          `json:"key"`
	Generation uint64          `json:"generation"`
	Vary       []string        `json:"vary"`
	Status     int             `json:"status"`
	Published  time.Time       `json:"published"`
	Object     Object          `json:"object"`
	Fresh      bool            `json:"fresh"`
	Decision   policy.Decision `json:"decision"`
}

func (c *Cache) Inventory(filter InventoryFilter, now time.Time) (Inventory, error) {
	c.mu.RLock()
	if c.lock == nil {
		c.mu.RUnlock()
		return Inventory{}, ErrClosed
	}
	source := make([]Manifest, 0, len(c.current))
	for _, s := range c.current {
		if filter.includes(s.data.Resource) {
			source = append(source, s.data)
		}
	}
	c.mu.RUnlock()
	return inventoryAt(source, now), nil
}

func (r *Reader) Inventory(filter InventoryFilter, now time.Time) (Inventory, error) {
	manifests, err := r.Manifests()
	if err != nil {
		return Inventory{}, err
	}
	filtered := make([]Manifest, 0, len(manifests))
	for _, m := range manifests {
		if filter.includes(m.Resource) {
			filtered = append(filtered, m)
		}
	}
	return inventoryAt(filtered, now), nil
}

func inventoryAt(manifests []Manifest, now time.Time) Inventory {
	result := Inventory{Version: FormatVersion, AsOf: now.UTC(), Resources: []InventoryResource{}}
	unique := make(map[string]struct{})
	for _, m := range manifests {
		r := InventoryResource{Resource: m.Resource, ResourceKey: m.Resource.Key(),
			Revision: m.Revision, Variants: []InventoryVariant{}}
		for _, row := range m.Records {
			rep := policy.Representation{Header: row.Header, Timing: row.Timing, Status: row.StatusCode()}
			d := policy.Decide(http.MethodGet, policy.RequestRules{}, &rep, now)
			r.Variants = append(r.Variants, InventoryVariant{
				Key: row.Identity.Key, Generation: row.Generation, Vary: row.Identity.FieldNames(),
				Status: row.StatusCode(), Published: row.Published, Object: row.Object, Fresh: d.Mode == policy.ModeUse, Decision: d,
			})
			r.AgeLimit = max(r.AgeLimit, d.Limit)
			r.Bytes += row.Object.Bytes
			if _, found := unique[row.Object.SHA256]; !found {
				unique[row.Object.SHA256] = struct{}{}
				result.UniqueBytes += row.Object.Bytes
			}
		}
		sort.Slice(r.Variants, func(i, j int) bool { return r.Variants[i].Generation < r.Variants[j].Generation })
		result.Variants += len(r.Variants)
		result.LogicalBytes += r.Bytes
		result.Resources = append(result.Resources, r)
	}
	sort.Slice(result.Resources, func(i, j int) bool {
		a, b := result.Resources[i].Resource, result.Resources[j].Resource
		if a.Origin != b.Origin {
			return a.Origin < b.Origin
		}
		return a.Target < b.Target
	})
	result.UniqueObjects = len(unique)
	return result
}

type DiskEstimate struct {
	ActiveObjects   int      `json:"active_objects"`
	ActiveBytes     int64    `json:"active_bytes"`
	RetainedObjects int      `json:"retained_objects"`
	RetainedBytes   int64    `json:"retained_bytes"`
	MissingObjects  []Object `json:"missing_objects"`
}

func (r *Reader) Estimate() (DiskEstimate, error) {
	result := DiskEstimate{MissingObjects: []Object{}}
	manifests, err := r.Manifests()
	if err != nil {
		return result, err
	}
	active, err := collectReferences(manifests)
	if err != nil {
		return result, err
	}
	physical, err := r.Objects()
	if err != nil {
		return result, err
	}
	for _, ref := range physical {
		if expected, found := active[ref.SHA256]; found {
			if ref.Bytes != expected.Bytes {
				return result, fmt.Errorf("%w: unexpected size for %s", ErrCorrupt, ref.SHA256)
			}
			delete(active, ref.SHA256)
			result.ActiveObjects++
			result.ActiveBytes += ref.Bytes
		} else {
			result.RetainedObjects++
			result.RetainedBytes += ref.Bytes
		}
	}
	for _, ref := range active {
		result.MissingObjects = append(result.MissingObjects, ref)
	}
	sort.Slice(result.MissingObjects, func(i, j int) bool {
		return result.MissingObjects[i].SHA256 < result.MissingObjects[j].SHA256
	})
	return result, nil
}

func collectReferences(manifests []Manifest) (map[string]Object, error) {
	active := make(map[string]Object)
	for _, m := range manifests {
		for _, record := range m.Records {
			ref := record.Object
			if prior, present := active[ref.SHA256]; present && prior != ref {
				return nil, fmt.Errorf("%w: references disagree about object %s", ErrCorrupt, ref.SHA256)
			}
			active[ref.SHA256] = ref
		}
	}
	return active, nil
}
