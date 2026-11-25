package store

import (
	"fmt"
	"slices"
)

const MaxResourceBytes = int64(1 << 44)

// boundRecords retains the newest entries. Shared content is charged once
// within a resource, since losing one variant does not remove the bytes while
// another variant in the same resource still references its object.
func (c *Cache) boundRecords(records []Record) ([]Record, error) {
	if c.resourceLimit == 0 && len(records) <= c.maxVariants {
		return records, nil
	}
	if len(records) == 0 {
		return records, nil
	}
	slices.SortFunc(records, compareGeneration)
	objects := make(map[string]struct{})
	var used int64
	first := len(records)
	for first > 0 && len(records)-first < c.maxVariants {
		record := records[first-1]
		ref := record.Object
		if _, exists := objects[ref.SHA256]; !exists {
			if c.resourceLimit > 0 && ref.Bytes > c.resourceLimit-used {
				break
			}
			objects[ref.SHA256] = struct{}{}
			used += ref.Bytes
		}
		first--
	}
	if first == len(records) {
		return nil, fmt.Errorf("%w: newest representation exceeds the resource limit", ErrTooLarge)
	}
	return slices.Clone(records[first:]), nil
}
