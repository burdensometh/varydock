package observe

import (
	"errors"
	"fmt"
	"os"
	"sort"

	"varydock/store"
)

type Issue struct {
	Scope      string `json:"scope"`
	Resource   string `json:"resource,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
	Sequence   uint64 `json:"sequence,omitempty"`
	Object     string `json:"object,omitempty"`
	Detail     string `json:"detail"`
}

// Commit is a persisted manifest revision. A commit counts as delivered
// once the request journal records its publication. A process that exits
// after persisting but before that journal write leaves the commit on disk
// with no delivery record; the audit reports it as undelivered rather than
// delivered, and never as corruption.
type Commit struct {
	Resource store.Resource `json:"resource"`
	Revision uint64         `json:"revision"`
}

type Audit struct {
	Format               int            `json:"format"`
	Manifests            int            `json:"manifests"`
	Active               int            `json:"active_representations"`
	Objects              int            `json:"object_files"`
	Checked              int            `json:"checked_objects"`
	Events               uint64         `json:"events"`
	DeliveredCommits     int            `json:"delivered_commits"`
	UndeliveredCommits   []Commit       `json:"undelivered_commits"`
	RetainedGenerations  int            `json:"retained_generations"`
	CollectedGenerations int            `json:"collected_generations"`
	PendingFiles         []string       `json:"pending_files"`
	UnreferencedObjects  []store.Object `json:"unreferenced_objects"`
	Issues               []Issue        `json:"issues"`
}

type generationKey struct {
	resource   string
	generation uint64
}

func Reconcile(root string) (Audit, error) {
	result := Audit{Format: store.FormatVersion, Issues: []Issue{},
		UndeliveredCommits: []Commit{}, UnreferencedObjects: []store.Object{}}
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
	active := make(map[generationKey]Subject)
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
			active[generationKey{key, record.Generation}] = *SubjectOf(&record)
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
	history := make(map[generationKey]Subject)
	publications := make(map[generationKey]struct{})
	err = ReadEvents(JournalPath(root), func(e Event) error {
		result.Events++
		if e.Publication != nil {
			publications[generationKey{e.Resource.Key(), e.Publication.Revision}] = struct{}{}
		}
		for _, subject := range []*Subject{e.Selected, e.Delivered} {
			if subject == nil {
				continue
			}
			key := generationKey{e.Resource.Key(), subject.Generation}
			if expected, ok := active[key]; ok {
				if expected != *subject {
					result.Issues = append(result.Issues, eventIssue(e, *subject, "active manifest and recorded subject disagree"))
				}
				continue
			}
			if expected, ok := history[key]; ok {
				if expected != *subject {
					result.Issues = append(result.Issues, eventIssue(e, *subject, "journal subjects disagree"))
				}
				continue
			}
			history[key] = *subject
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
	// Classify each manifest's current revision against the journal's
	// delivery records. A persisted commit whose publication never reached
	// the request log — the process exited in between — is reported as
	// undelivered, not as delivered and not as corruption.
	for _, manifest := range manifests {
		key := generationKey{manifest.Resource.Key(), manifest.Revision}
		if _, ok := publications[key]; ok {
			result.DeliveredCommits++
			continue
		}
		result.UndeliveredCommits = append(result.UndeliveredCommits,
			Commit{Resource: manifest.Resource, Revision: manifest.Revision})
	}
	sort.Slice(result.UndeliveredCommits, func(i, j int) bool {
		a, b := result.UndeliveredCommits[i], result.UndeliveredCommits[j]
		if a.Resource.Origin != b.Resource.Origin {
			return a.Resource.Origin < b.Resource.Origin
		}
		if a.Resource.Target != b.Resource.Target {
			return a.Resource.Target < b.Resource.Target
		}
		return a.Revision < b.Revision
	})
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
