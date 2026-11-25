package store

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"sort"
)

type Diff struct {
	Version            int              `json:"version"`
	Resources          []ResourceChange `json:"resources"`
	UnchangedResources int              `json:"unchanged_resources"`
	AddedVariants      int              `json:"added_variants"`
	RemovedVariants    int              `json:"removed_variants"`
	ChangedVariants    int              `json:"changed_variants"`
}

type ResourceChange struct {
	Resource       Resource        `json:"resource"`
	BeforeRevision uint64          `json:"before_revision"`
	AfterRevision  uint64          `json:"after_revision"`
	Variants       []VariantChange `json:"variants"`
}

type VariantChange struct {
	Key                string   `json:"key"`
	BeforeGeneration   uint64   `json:"before_generation"`
	AfterGeneration    uint64   `json:"after_generation"`
	BeforeObject       *Object  `json:"before_object,omitempty"`
	AfterObject        *Object  `json:"after_object,omitempty"`
	Headers            []string `json:"headers,omitempty"`
	TimingChanged      bool     `json:"timing_changed,omitempty"`
	PublicationChanged bool     `json:"publication_changed,omitempty"`
}

func Compare(before, after *Reader, filter InventoryFilter) (Diff, error) {
	if before == nil || after == nil {
		return Diff{}, errors.New("comparison requires two v1 cache readers")
	}
	left, err := before.Manifests()
	if err != nil {
		return Diff{}, err
	}
	right, err := after.Manifests()
	if err != nil {
		return Diff{}, err
	}
	return compareManifests(left, right, filter), nil
}

func compareManifests(left, right []Manifest, filter InventoryFilter) Diff {
	leftMap, rightMap := indexResources(left, filter), indexResources(right, filter)
	resources := make(map[Resource]struct{}, len(leftMap)+len(rightMap))
	for resource := range leftMap {
		resources[resource] = struct{}{}
	}
	for resource := range rightMap {
		resources[resource] = struct{}{}
	}
	result := Diff{Version: FormatVersion, Resources: []ResourceChange{}}
	for resource := range resources {
		a, b := leftMap[resource], rightMap[resource]
		changes := variantChanges(a.Records, b.Records)
		if a.Revision == b.Revision && len(changes) == 0 {
			result.UnchangedResources++
			continue
		}
		result.Resources = append(result.Resources, ResourceChange{
			Resource: resource, BeforeRevision: a.Revision, AfterRevision: b.Revision, Variants: changes,
		})
		for _, entry := range changes {
			switch {
			case entry.BeforeObject == nil:
				result.AddedVariants++
			case entry.AfterObject == nil:
				result.RemovedVariants++
			default:
				result.ChangedVariants++
			}
		}
	}
	sort.Slice(result.Resources, func(i, j int) bool {
		a, b := result.Resources[i].Resource, result.Resources[j].Resource
		if a.Origin != b.Origin {
			return a.Origin < b.Origin
		}
		return a.Target < b.Target
	})
	return result
}

func indexResources(manifests []Manifest, filter InventoryFilter) map[Resource]Manifest {
	out := make(map[Resource]Manifest)
	for _, m := range manifests {
		if filter.includes(m.Resource) {
			out[m.Resource] = m
		}
	}
	return out
}

func variantChanges(left, right []Record) []VariantChange {
	a, b := indexRecords(left), indexRecords(right)
	keys := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		keys[k] = struct{}{}
	}
	for k := range b {
		keys[k] = struct{}{}
	}
	result := []VariantChange{}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		old, existsBefore := a[key]
		next, existsAfter := b[key]
		entry := VariantChange{Key: key}
		if existsBefore {
			entry.BeforeGeneration = old.Generation
			entry.BeforeObject = &old.Object
		}
		if existsAfter {
			entry.AfterGeneration = next.Generation
			entry.AfterObject = &next.Object
		}
		if !existsBefore || !existsAfter {
			result = append(result, entry)
			continue
		}
		entry.Headers = headerDiff(old.Header, next.Header)
		entry.TimingChanged = !old.Timing.Sent.Equal(next.Timing.Sent) || !old.Timing.Received.Equal(next.Timing.Received)
		entry.PublicationChanged = !old.Published.Equal(next.Published)
		if old.Generation != next.Generation || old.Object != next.Object ||
			len(entry.Headers) > 0 || entry.TimingChanged || entry.PublicationChanged {
			result = append(result, entry)
		}
	}
	return result
}

func indexRecords(records []Record) map[string]Record {
	out := make(map[string]Record, len(records))
	for _, row := range records {
		out[row.Identity.Key] = row
	}
	return out
}

func headerDiff(left, right http.Header) []string {
	fields := make(map[string]struct{})
	for name := range left {
		fields[name] = struct{}{}
	}
	for name := range right {
		fields[name] = struct{}{}
	}
	var changes []string
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if !slices.Equal(left[name], right[name]) {
			changes = append(changes, name)
		}
	}
	return changes
}
