package observe

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const journalFile = "events.v1.jsonl"
const maxEventSize = 256 << 10
const maxRecent = 512

type Journal struct {
	mu          sync.Mutex
	file        *os.File
	path        string
	next        uint64
	recent      []Event
	start       int
	problem     error
	pageProblem error
	paged       *PagedStore
	counts      Counter
}

func JournalPath(root string) string {
	return filepath.Join(root, journalFile)
}

func Open(root string) (*Journal, error) {
	path := JournalPath(root)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	j := &Journal{file: f, path: path, next: 1, counts: NewCounter()}
	offset, err := scan(f, func(event Event) error {
		j.record(event)
		return nil
	})
	if errors.Is(err, errPartial) {
		if err = f.Truncate(offset); err == nil {
			err = f.Sync()
		}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	// The paged store is a derived view of the legacy journal: backfill any
	// history missing after a crash, then receive live events via dual write.
	// It is never allowed to take the authoritative legacy journal offline:
	// corruption here degrades pagination while reports keep working, and the
	// next successful Open rebuilds the view from the journal.
	paged, pagedErr := OpenPaged(root)
	if pagedErr == nil {
		if _, pagedErr = paged.BackfillLegacy(path); pagedErr != nil {
			_ = paged.Close()
			paged = nil
		}
	}
	j.paged = paged
	j.pageProblem = pagedErr
	return j, nil
}

func (j *Journal) Append(event Event) (Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.file == nil {
		return Event{}, errors.New("event journal is closed")
	}
	if j.problem != nil {
		return Event{}, j.problem
	}
	if j.next == 0 {
		return Event{}, errors.New("event sequence exhausted")
	}
	event.Version, event.Sequence = EventVersion, j.next
	if err := event.validate(); err != nil {
		return Event{}, err
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return Event{}, err
	}
	if len(raw)+1 > maxEventSize {
		return Event{}, errors.New("event exceeds journal line size")
	}
	if _, err := j.file.Write(append(raw, '\n')); err != nil {
		j.problem = err
		return Event{}, err
	}
	if err := j.file.Sync(); err != nil {
		j.problem = err
		return Event{}, err
	}
	j.record(event)
	// A paged-store failure never loses the event: it remains in the legacy
	// journal and is re-copied on the next Open.
	if j.paged != nil {
		if err := j.paged.Append(cloneEvent(event)); err != nil {
			j.pageProblem = err
		}
	} else if j.pageProblem == nil {
		j.pageProblem = errors.New("paged event store is unavailable")
	}
	return cloneEvent(event), nil
}

func (j *Journal) record(event Event) {
	j.next = event.Sequence + 1
	j.counts.Add(event)
	if len(j.recent) < maxRecent {
		j.recent = append(j.recent, cloneEvent(event))
		return
	}
	j.recent[j.start] = cloneEvent(event)
	j.start = (j.start + 1) % maxRecent
}

func (j *Journal) Recent(limit int) []Event {
	j.mu.Lock()
	defer j.mu.Unlock()
	limit = min(len(j.recent), max(0, limit))
	result := make([]Event, 0, limit)
	for i := len(j.recent) - limit; i < len(j.recent); i++ {
		result = append(result, cloneEvent(j.recent[(j.start+i)%len(j.recent)]))
	}
	return result
}

func (j *Journal) Status() Counter {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.counts.Clone()
}

func (j *Journal) Report(filter Filter) (Report, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return ReadReport(j.path, filter)
}

// Page reads one stable, sequence-ordered slice of the full event history.
// Cursors remain valid across segment rotation, migration and process
// restarts; events appended after a traversal began are left for the next one.
func (j *Journal) Page(cursor *string, limit int) (Page, error) {
	j.mu.Lock()
	paged := j.paged
	problem := j.pageProblem
	j.mu.Unlock()
	if paged == nil {
		return Page{}, fmt.Errorf("paged event store unavailable: %w", problem)
	}
	return paged.ReadPage(cursor, limit)
}

func (j *Journal) PageProblem() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.pageProblem
}

func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	var err error
	if j.file != nil {
		err = j.file.Close()
		j.file = nil
	}
	if j.paged != nil {
		err = errors.Join(err, j.paged.Close())
	}
	return err
}

type Filter struct {
	Origin string
	Target string
}

func (f Filter) includes(e Event) bool {
	return (f.Origin == "" || e.Resource.Origin == f.Origin) &&
		(f.Target == "" || e.Resource.Target == f.Target)
}

func ReadEvents(path string, include func(Event) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = scan(f, include)
	return err
}

var errPartial = errors.New("incomplete final event line")

func scan(r io.Reader, consume func(Event) error) (int64, error) {
	reader := bufio.NewReaderSize(r, maxEventSize)
	sequence := uint64(1)
	var offset int64
	for {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, io.EOF) {
			if len(line) != 0 {
				return offset, errPartial
			}
			return offset, nil
		}
		if err != nil {
			return offset, fmt.Errorf("read event %d: %w", sequence, err)
		}
		event, err := decode(line, sequence)
		if err != nil {
			return offset, err
		}
		if err := consume(event); err != nil {
			return offset, err
		}
		sequence++
		offset += int64(len(line))
	}
}

func decode(line []byte, sequence uint64) (Event, error) {
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	var e Event
	if err := decoder.Decode(&e); err != nil {
		return e, fmt.Errorf("decode event %d: %w", sequence, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return e, fmt.Errorf("event %d has trailing data", sequence)
	}
	if e.Sequence != sequence {
		return e, fmt.Errorf("event sequence %d: got %d", sequence, e.Sequence)
	}
	if err := e.validate(); err != nil {
		return e, fmt.Errorf("validate event %d: %w", sequence, err)
	}
	return e, nil
}
