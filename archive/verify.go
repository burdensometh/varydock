package archive

import (
	"fmt"
	"os"
	"sort"

	"varydock/store"
)

// VerificationIssue describes one integrity problem found in an archive.
type VerificationIssue struct {
	Scope    string `json:"scope"`
	Sequence uint64 `json:"sequence,omitempty"`
	Object   string `json:"object,omitempty"`
	Detail   string `json:"detail"`
}

// Verification is the self-contained integrity report for an archive. It can be
// produced without the origin or the source cache.
type Verification struct {
	Version          int                 `json:"version"`
	Deliveries       int                 `json:"deliveries"`
	BodiedDeliveries int                 `json:"bodied_deliveries"`
	Bodyless         int                 `json:"bodyless_deliveries"`
	Objects          int                 `json:"objects"`
	ObjectBytes      int64               `json:"object_bytes"`
	VerifiedObjects  int                 `json:"verified_objects"`
	Issues           []VerificationIssue `json:"issues"`
}

// Verify checks the internal consistency of the archive: index versus delivery
// files, body references versus object files, and every object's SHA-256.
func (a *Archive) Verify() (Verification, error) {
	result := Verification{Version: FormatVersion, Issues: []VerificationIssue{}}
	seenObjects := map[string]store.Object{}

	entries, err := os.ReadDir(a.layout.objects)
	if err != nil {
		return result, err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "objects", Detail: "non-regular object entry: " + entry.Name()})
			continue
		}
		info, err := entry.Info()
		if err != nil {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "objects", Object: entry.Name(), Detail: err.Error()})
			continue
		}
		result.Objects++
		result.ObjectBytes += info.Size()
		seenObjects[entry.Name()] = store.Object{SHA256: entry.Name(), Bytes: info.Size()}
	}

	completed := a.index.Completed
	if !sort.SliceIsSorted(completed, func(i, j int) bool { return completed[i] < completed[j] }) {
		result.Issues = append(result.Issues, VerificationIssue{Scope: "index", Detail: "completed sequences are not ordered"})
	}
	if dup := duplicateSequence(completed); dup != 0 {
		result.Issues = append(result.Issues, VerificationIssue{Scope: "index", Sequence: dup, Detail: "completed sequence listed more than once"})
	}

	referenced := map[string]store.Object{}
	for _, sequence := range completed {
		delivery, err := a.Delivery(sequence)
		if err != nil {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "delivery", Sequence: sequence, Detail: err.Error()})
			continue
		}
		result.Deliveries++
		if delivery.Body == nil {
			result.Bodyless++
			continue
		}
		result.BodiedDeliveries++
		ref := store.Object{SHA256: delivery.Body.SHA256, Bytes: delivery.Body.Bytes}
		if prior, ok := referenced[ref.SHA256]; ok && prior != ref {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "delivery", Sequence: sequence, Object: ref.SHA256, Detail: "object references disagree"})
			continue
		}
		referenced[ref.SHA256] = ref
		physical, present := seenObjects[ref.SHA256]
		if !present {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "delivery", Sequence: sequence, Object: ref.SHA256, Detail: "referenced object is missing"})
			continue
		}
		if physical.Bytes != ref.Bytes {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "delivery", Sequence: sequence, Object: ref.SHA256, Detail: "object length disagrees with delivery"})
			continue
		}
		if err := verifyObject(a.layout.objectPath(ref.SHA256), ref); err != nil {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "object", Sequence: sequence, Object: ref.SHA256, Detail: err.Error()})
		} else {
			result.VerifiedObjects++
		}
	}

	// Every physical object must be referenced by at least one delivery.
	for sha := range seenObjects {
		if _, used := referenced[sha]; !used {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "objects", Object: sha, Detail: "object is not referenced by any delivery"})
		}
	}

	// Delivery files on disk must match the index exactly.
	diskDeliveries, err := os.ReadDir(a.layout.deliveries)
	if err != nil {
		return result, err
	}
	indexed := map[uint64]struct{}{}
	for _, sequence := range completed {
		indexed[sequence] = struct{}{}
	}
	onDisk := map[uint64]struct{}{}
	for _, entry := range diskDeliveries {
		var sequence uint64
		if _, err := fmt.Sscanf(entry.Name(), "%020d.json", &sequence); err != nil {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "deliveries", Detail: "unexpected delivery file name: " + entry.Name()})
			continue
		}
		onDisk[sequence] = struct{}{}
		if _, ok := indexed[sequence]; !ok {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "deliveries", Sequence: sequence, Detail: "delivery file is not listed in the index"})
		}
	}
	for sequence := range indexed {
		if _, ok := onDisk[sequence]; !ok {
			result.Issues = append(result.Issues, VerificationIssue{Scope: "index", Sequence: sequence, Detail: "indexed delivery file is missing"})
		}
	}

	sort.Slice(result.Issues, func(i, j int) bool {
		if result.Issues[i].Sequence != result.Issues[j].Sequence {
			return result.Issues[i].Sequence < result.Issues[j].Sequence
		}
		return result.Issues[i].Object < result.Issues[j].Object
	})
	return result, nil
}

func duplicateSequence(sequences []uint64) uint64 {
	seen := make(map[uint64]struct{}, len(sequences))
	for _, sequence := range sequences {
		if _, ok := seen[sequence]; ok {
			return sequence
		}
		seen[sequence] = struct{}{}
	}
	return 0
}
