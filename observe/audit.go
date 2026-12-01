package observe

import (
	"errors"
	"fmt"
	"os"
	"sort"

	"varydock/store"
	"varydock/variant"
)

type Issue struct {
	Scope      string `json:"scope"`
	Resource   string `json:"resource,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
	Sequence   uint64 `json:"sequence,omitempty"`
	Object     string `json:"object,omitempty"`
	Detail     string `json:"detail"`
}

type Audit struct {
	Format               int    `json:"format"`
	Manifests            int    `json:"manifests"`
	Active               int    `json:"active_representations"`
	Objects              int    `json:"object_files"`
	Checked              int    `json:"checked_objects"`
	Events               uint64 `json:"events"`
	RetainedGenerations  int    `json:"retained_generations"`
	CollectedGenerations int    `json:"collected_generations"`
	// IdentityV1References and IdentityV2References count journal subjects by
	// the encoding that produced their variant fingerprint. Events written
	// before the migration carry no version and are counted as v1.
	IdentityV1References uint64         `json:"identity_v1_references"`
	IdentityV2References uint64         `json:"identity_v2_references"`
	PendingFiles         []string       `json:"pending_files"`
	UnreferencedObjects  []store.Object `json:"unreferenced_objects"`
	Issues               []Issue        `json:"issues"`
}

type generationKey struct {
	resource   string
	generation uint64
}

func Reconcile(root string) (Audit, error) {
	result := Audit{Format: store.FormatVersion, Issues: []Issue{}, UnreferencedObjects: []store.Object{}}
	disk, err := store.Inspect(root)
	if err != nil {
		return result, err
	}
	diagnosis, err := disk.Diagnose()
	if err != nil {
		return result, err
	}
	for _, d := range diagnosis.Issues {
		result.Issues = append(result.Issues, Issue{Scope: d.Kind, Resource: d.Path, Detail: d.Detail})
	}
	result.PendingFiles = diagnosis.Pending
	manifests, objects := diagnosis.Manifests, diagnosis.Objects
	result.Manifests, result.Objects = len(manifests), len(objects)
	byHash := make(map[string]store.Object, len(objects))
	for _, ref := range objects {
		byHash[ref.SHA256] = ref
	}
	active := make(map[generationKey]subjectRef)
	activeHashes := make(map[string]struct{})
	checked := make(map[store.Object]error)
	verified := func(ref store.Object) error {
		if err, ok := checked[ref]; ok {
			return err
		}
		err := disk.Verify(ref)
		checked[ref] = err
		result.Checked++
		return err
	}
	for _, manifest := range manifests {
		key := manifest.Resource.Key()
		for _, record := range manifest.Records {
			result.Active++
			subject := SubjectOf(&record)
			active[generationKey{key, record.Generation}] = subject.ref()
			activeHashes[record.Object.SHA256] = struct{}{}
			if err := verified(record.Object); err != nil {
				result.Issues = append(result.Issues, Issue{
					Scope: "active", Resource: manifest.Resource.Target, Generation: record.Generation,
					Object: record.Object.SHA256, Detail: err.Error(),
				})
			}
		}
	}
	for _, object := range objects {
		if _, inUse := activeHashes[object.SHA256]; !inUse {
			result.UnreferencedObjects = append(result.UnreferencedObjects, object)
		}
	}
	history := make(map[generationKey]subjectRef)
	err = ReadEvents(JournalPath(root), func(e Event) error {
		result.Events++
		for _, subject := range []*Subject{e.Selected, e.Delivered} {
			if subject == nil {
				continue
			}
			// The encoding version labels the reference but does not change
			// the variant it names, so reconciliation ignores it on purpose.
			if subject.IdentityVersion == variant.VersionV2 {
				result.IdentityV2References++
			} else {
				result.IdentityV1References++
			}
			key := generationKey{e.Resource.Key(), subject.Generation}
			if expected, ok := active[key]; ok {
				if expected != subject.ref() {
					result.Issues = append(result.Issues, eventIssue(e, *subject, "active manifest and recorded subject disagree"))
				}
				continue
			}
			if expected, ok := history[key]; ok {
				if expected != subject.ref() {
					result.Issues = append(result.Issues, eventIssue(e, *subject, "journal subjects disagree"))
				}
				continue
			}
			history[key] = subject.ref()
			if _, present := byHash[subject.Object.SHA256]; present {
				result.RetainedGenerations++
				if err := verified(subject.Object); err != nil {
					result.Issues = append(result.Issues, eventIssue(e, *subject, err.Error()))
				}
			} else {
				result.CollectedGenerations++
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, fmt.Errorf("read journal: %w", err)
	}
	sort.SliceStable(result.Issues, func(i, j int) bool {
		a, b := result.Issues[i], result.Issues[j]
		if a.Resource != b.Resource {
			return a.Resource < b.Resource
		}
		if a.Generation != b.Generation {
			return a.Generation < b.Generation
		}
		return a.Sequence < b.Sequence
	})
	return result, nil
}

func eventIssue(e Event, subject Subject, detail string) Issue {
	return Issue{Scope: "event", Sequence: e.Sequence, Resource: e.Resource.Target,
		Generation: subject.Generation, Object: subject.Object.SHA256, Detail: detail}
}
