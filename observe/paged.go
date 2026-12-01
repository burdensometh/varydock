package observe

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// The paged event store keeps request events in size-bounded JSONL segments
// with a byte/sequence index. It is rebuilt from the legacy v1 journal and
// then receives every appended event, so a cursor stays resolvable across
// segment rotation and process restarts.
const (
	eventsDirName   = "events"
	segmentsDirName = "segments"
	indexFileName   = "index.json"
	legacyStateName = "legacy.json"

	segmentPrefix = "seg-"
	segmentSuffix = ".jsonl"
	segmentDigits = 6
)

// Mutable in tests to force rotation with small fixtures.
var (
	segmentTargetSize = int64(4 << 20)
	segmentMaxEvents  = 4096
)

const (
	maxPageLimit     = 512
	defaultPageLimit = 50
)

// SegmentEntry records where one immutable segment begins and how far it
// currently reaches. Closed segments never change again; the final segment
// may grow and its entry is refreshed whenever the index is persisted.
type SegmentEntry struct {
	ID         int    `json:"id"`
	File       string `json:"file"`
	Start      uint64 `json:"start_sequence"`
	End        uint64 `json:"end_sequence"`
	Bytes      int64  `json:"bytes"`
	EventCount int    `json:"event_count"`
}

// SegmentIndex is the persisted map of the segments directory.
type SegmentIndex struct {
	Version int            `json:"version"`
	Entries []SegmentEntry `json:"entries"`
}

// LegacyState marks how far the one-way migration from the legacy v1 journal
// has progressed. It is advisory only: recovery always compares the actual
// sequences present in the paged store, so an interrupted or missing state
// file cannot duplicate or skip events.
type LegacyState struct {
	Version      int    `json:"version"`
	Watermark    uint64 `json:"watermark"`
	LegacyPath   string `json:"legacy_path"`
	LegacyEvents uint64 `json:"legacy_events"`
}

type PagedStore struct {
	mu       sync.Mutex
	dir      string
	segDir   string
	entries  []SegmentEntry
	open     *os.File
	openID   int
	openSize int64
	openN    int
	lastSeq  uint64
	problem  error
}

func pagedDir(root string) string {
	return filepath.Join(root, eventsDirName)
}

func PagedPath(root string) string {
	return pagedDir(root)
}

func segmentName(id int) string {
	return segmentPrefix + fmt.Sprintf("%0*d", segmentDigits, id) + segmentSuffix
}

func parseSegmentName(name string) (int, bool) {
	body, ok := strings.CutPrefix(name, segmentPrefix)
	if !ok {
		return 0, false
	}
	body, ok = strings.CutSuffix(body, segmentSuffix)
	if !ok || len(body) != segmentDigits {
		return 0, false
	}
	id, err := strconv.Atoi(body)
	if err != nil || id < 0 {
		return 0, false
	}
	return id, true
}

// OpenPaged opens (or creates and repairs) the paged event store under root.
func OpenPaged(root string) (*PagedStore, error) {
	dir := pagedDir(root)
	segDir := filepath.Join(dir, segmentsDirName)
	if err := os.MkdirAll(segDir, 0o750); err != nil {
		return nil, err
	}
	store := &PagedStore{dir: dir, segDir: segDir, openID: -1}
	if err := store.repair(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *PagedStore) indexPath() string  { return filepath.Join(s.dir, indexFileName) }
func (s *PagedStore) legacyPath() string { return filepath.Join(s.dir, legacyStateName) }

// repair reconciles the persisted index with the segments on disk, truncating
// any partially written final line. It must run before the store accepts
// writes and is the only place segments are modified outside Append.
func (s *PagedStore) repair() error {
	entries, err := s.loadIndex()
	if err != nil {
		return err
	}
	names, err := listSegmentFiles(s.segDir)
	if err != nil {
		return err
	}
	byID := make(map[int]SegmentEntry, len(entries))
	for _, entry := range entries {
		if _, dup := byID[entry.ID]; dup {
			return fmt.Errorf("paged index lists segment %d twice", entry.ID)
		}
		byID[entry.ID] = entry
	}

	var repaired []SegmentEntry
	for _, id := range names {
		path := filepath.Join(s.segDir, segmentName(id))
		entry, known := byID[id]
		if !known {
			entry = SegmentEntry{ID: id, File: segmentName(id)}
		} else if entry.File != segmentName(id) || entry.Bytes < 0 {
			return fmt.Errorf("paged index entry for segment %d is malformed", id)
		}
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("segment %s is not a regular file", entry.File)
		}
		size, start, end, count, err := scanSegment(path, entry.Start)
		if err != nil {
			return err
		}
		if count == 0 {
			// A rotation can leave an empty trailing segment if the process
			// died before its first event was synced. Drop it; the next
			// rotation reuses the ID because it is absent from the index.
			// An empty segment anywhere else means data went missing.
			if id != names[len(names)-1] {
				return fmt.Errorf("segment %s is empty but is not the final segment", segmentName(id))
			}
			if err := os.Remove(path); err != nil {
				return err
			}
			if err := syncDir(s.segDir); err != nil {
				return err
			}
			continue
		}
		if size != info.Size() {
			// scanSegment truncated a partial trailing line; persist the fix.
			info, err = os.Stat(path)
			if err != nil {
				return err
			}
		}
		entry.Start, entry.End, entry.Bytes, entry.EventCount = start, end, info.Size(), count
		repaired = append(repaired, entry)
	}
	sort.Slice(repaired, func(i, j int) bool { return repaired[i].ID < repaired[j].ID })
	for i, entry := range repaired {
		if i > 0 {
			prev := repaired[i-1]
			if entry.ID != prev.ID+1 || entry.Start != prev.End+1 {
				return fmt.Errorf("paged segments are not contiguous at segment %d", entry.ID)
			}
		}
		if entry.Start == 0 || entry.End < entry.Start || entry.EventCount <= 0 {
			return fmt.Errorf("paged segment %d has invalid sequence bounds", entry.ID)
		}
	}
	if err := s.persistIndex(repaired); err != nil {
		return err
	}
	s.entries = repaired
	if len(repaired) > 0 {
		last := repaired[len(repaired)-1]
		f, err := os.OpenFile(filepath.Join(s.segDir, last.File), os.O_RDWR|os.O_APPEND, 0o640)
		if err != nil {
			return err
		}
		s.open, s.openID, s.openSize, s.openN = f, last.ID, last.Bytes, last.EventCount
		s.lastSeq = last.End
	}
	return nil
}

func (s *PagedStore) loadIndex() ([]SegmentEntry, error) {
	raw, err := os.ReadFile(s.indexPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var index SegmentIndex
	if err := json.Unmarshal(raw, &index); err != nil {
		return nil, fmt.Errorf("decode paged index: %w", err)
	}
	if index.Version != EventVersion {
		return nil, fmt.Errorf("paged index version %d is not supported", index.Version)
	}
	return index.Entries, nil
}

func listSegmentFiles(dir string) ([]int, error) {
	listed, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []int
	for _, entry := range listed {
		id, ok := parseSegmentName(entry.Name())
		if !ok {
			continue
		}
		if !entry.Type().IsRegular() {
			return nil, fmt.Errorf("segment %s is not a regular file", entry.Name())
		}
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids, nil
}

// scanSegment validates every line, truncates an incomplete trailing line and
// reports the durable byte size and sequence span. start is the sequence the
// first complete line must carry; zero means it has not been indexed yet.
func scanSegment(path string, start uint64) (size int64, first, last uint64, count int, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o640)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, maxEventSize)
	var offset int64
	for {
		line, readErr := reader.ReadSlice('\n')
		if errors.Is(readErr, io.EOF) {
			if len(line) != 0 {
				if truncErr := f.Truncate(offset); truncErr != nil {
					return 0, 0, 0, 0, truncErr
				}
				if syncErr := f.Sync(); syncErr != nil {
					return 0, 0, 0, 0, syncErr
				}
			}
			return offset, first, last, count, nil
		}
		if readErr != nil {
			return 0, 0, 0, 0, fmt.Errorf("read segment %s: %w", filepath.Base(path), readErr)
		}
		var event Event
		if start != 0 {
			expected := start + uint64(count)
			event, err = decode(line, expected)
		} else {
			// A segment never indexed before: derive its order from the lines
			// themselves and check continuity explicitly below.
			event, err = decodeBare(line)
		}
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("segment %s: %w", filepath.Base(path), err)
		}
		if count == 0 {
			first = event.Sequence
		} else if event.Sequence != last+1 {
			return 0, 0, 0, 0, fmt.Errorf("segment %s is not sequence ordered", filepath.Base(path))
		}
		last = event.Sequence
		count++
		offset += int64(len(line))
	}
}

func decodeBare(line []byte) (Event, error) {
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	var e Event
	if err := decoder.Decode(&e); err != nil {
		return e, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return e, errors.New("event has trailing data")
	}
	if e.Sequence == 0 {
		return e, errors.New("event without sequence")
	}
	if err := e.validate(); err != nil {
		return e, err
	}
	return e, nil
}

// readSegment walks one segment using its indexed starting sequence, so a
// segment that does not begin at sequence 1 still validates correctly.
func readSegment(path string, start uint64, consume func(Event) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, maxEventSize)
	var last uint64
	for {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, io.EOF) {
			if len(line) != 0 {
				return errors.New("paged segment ends with a partial line")
			}
			return nil
		}
		if err != nil {
			return err
		}
		expected := start
		if last != 0 {
			expected = last + 1
		}
		event, err := decode(line, expected)
		if err != nil {
			return err
		}
		if last != 0 && event.Sequence != last+1 {
			return fmt.Errorf("segment %s is not sequence ordered", filepath.Base(path))
		}
		last = event.Sequence
		if err := consume(event); err != nil {
			return err
		}
	}
}

func (s *PagedStore) persistIndex(entries []SegmentEntry) error {
	index := SegmentIndex{Version: EventVersion, Entries: entries}
	raw, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(s.indexPath(), append(raw, '\n'))
}

func writeAtomic(path string, raw []byte) error {
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	if _, err := file.Write(raw); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// LastSequence reports the highest durable sequence, or zero when empty.
func (s *PagedStore) LastSequence() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSeq
}

// Append writes one event. The sequence must extend the store by exactly one;
// recovery is responsible for feeding events in order.
func (s *PagedStore) Append(event Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.problem != nil {
		return s.problem
	}
	expected := s.lastSeq + 1
	if event.Sequence != expected {
		return fmt.Errorf("paged store expected sequence %d, got %d", expected, event.Sequence)
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if len(raw)+1 > maxEventSize {
		return errors.New("event exceeds paged segment line size")
	}
	line := append(raw, '\n')

	if s.open == nil || s.openN >= segmentMaxEvents || s.openSize >= segmentTargetSize {
		if err := s.rotateLocked(); err != nil {
			s.problem = err
			return err
		}
	}
	if _, err := s.open.Write(line); err != nil {
		s.problem = err
		return err
	}
	if err := s.open.Sync(); err != nil {
		s.problem = err
		return err
	}
	s.openSize += int64(len(line))
	s.openN++
	s.lastSeq = event.Sequence
	s.entries[len(s.entries)-1].End = event.Sequence
	s.entries[len(s.entries)-1].Bytes = s.openSize
	s.entries[len(s.entries)-1].EventCount = s.openN
	return nil
}

func (s *PagedStore) rotateLocked() error {
	if s.open != nil {
		if err := s.open.Close(); err != nil {
			return err
		}
		// The segment is now immutable; persist its final index entry.
		if err := s.persistIndex(s.entries); err != nil {
			return err
		}
		s.open = nil
	}
	id := 0
	if len(s.entries) > 0 {
		id = s.entries[len(s.entries)-1].ID + 1
	}
	path := filepath.Join(s.segDir, segmentName(id))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	entry := SegmentEntry{ID: id, File: segmentName(id), Start: s.lastSeq + 1}
	s.entries = append(s.entries, entry)
	s.open, s.openID, s.openSize, s.openN = f, id, 0, 0
	return syncDir(s.segDir)
}

// Close flushes the current index and releases the open segment.
func (s *PagedStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if s.open != nil {
		err = errors.Join(err, s.open.Close())
		s.open = nil
	}
	err = errors.Join(err, s.persistIndex(s.entries))
	return err
}

// Cursor is the opaque page position. End pins the snapshot the cursor walks:
// events appended after the first query never enter this traversal.
type Cursor struct {
	Version int    `json:"v"`
	After   uint64 `json:"after"`
	End     uint64 `json:"end"`
}

func encodeCursor(c Cursor) string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeCursor(token string) (Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return Cursor{}, errors.New("cursor is not valid base64")
	}
	var c Cursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return Cursor{}, errors.New("cursor payload is invalid")
	}
	if c.Version != EventVersion || c.End == 0 || c.After > c.End {
		return Cursor{}, errors.New("cursor is unsupported or expired")
	}
	return c, nil
}

// Page is one stable slice of the event history.
type Page struct {
	Events    []Event `json:"events"`
	Next      string  `json:"next_cursor,omitempty"`
	Limit     int     `json:"limit"`
	First     uint64  `json:"first_sequence,omitempty"`
	Last      uint64  `json:"last_sequence,omitempty"`
	Visible   uint64  `json:"visible_through"`
	Remaining int     `json:"remaining"`
}

// ReadPage returns up to limit events strictly after the cursor, ordered by
// sequence. A nil cursor starts a fresh traversal pinned to the current end.
func (s *PagedStore) ReadPage(token *string, limit int) (Page, error) {
	if limit < 1 || limit > maxPageLimit {
		return Page{}, fmt.Errorf("limit must be between 1 and %d", maxPageLimit)
	}
	s.mu.Lock()
	currentEnd := s.lastSeq
	entries := append([]SegmentEntry(nil), s.entries...)
	s.mu.Unlock()

	cursor := Cursor{Version: EventVersion}
	if token != nil && *token != "" {
		decoded, err := decodeCursor(*token)
		if err != nil {
			return Page{}, err
		}
		cursor = decoded
	} else {
		cursor.End = currentEnd
	}

	result := Page{Events: []Event{}, Limit: limit, Visible: cursor.End}
	if cursor.End == 0 || cursor.After >= cursor.End {
		return result, nil
	}

	events := make([]Event, 0, limit)
	for _, entry := range entries {
		if entry.End <= cursor.After || entry.Start > cursor.End {
			continue
		}
		path := filepath.Join(s.segDir, entry.File)
		err := readSegment(path, entry.Start, func(e Event) error {
			if e.Sequence <= cursor.After || e.Sequence > cursor.End {
				return nil
			}
			if len(events) < limit {
				events = append(events, e)
			}
			return nil
		})
		if err != nil {
			return Page{}, fmt.Errorf("read paged segment %s: %w", entry.File, err)
		}
		if len(events) == limit {
			break
		}
	}
	sort.Slice(events, func(i, j int) bool { return events[i].Sequence < events[j].Sequence })
	result.Events = events
	if len(events) > 0 {
		result.First, result.Last = events[0].Sequence, events[len(events)-1].Sequence
	}
	cursor.After = result.Last
	if cursor.After < cursor.End {
		result.Next = encodeCursor(cursor)
	}
	result.Remaining = int(cursor.End - cursor.After)
	return result, nil
}

// BackfillLegacy copies every legacy journal event missing from the paged
// store, in sequence order, and refreshes the migration state file. Repeated
// runs are idempotent and safe after a crash at any point.
func (s *PagedStore) BackfillLegacy(legacyPath string) (LegacyState, error) {
	state := LegacyState{Version: EventVersion, LegacyPath: legacyPath}
	if raw, err := os.ReadFile(s.legacyPath()); err == nil {
		if err := json.Unmarshal(raw, &state); err != nil {
			return state, fmt.Errorf("decode legacy migration state: %w", err)
		}
		if state.Version != EventVersion {
			return state, fmt.Errorf("legacy migration state version %d is not supported", state.Version)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return state, err
	}

	var legacyTotal uint64
	err := ReadEvents(legacyPath, func(e Event) error {
		legacyTotal = e.Sequence
		if e.Sequence <= s.LastSequence() {
			return nil
		}
		if err := s.Append(e); err != nil {
			return err
		}
		state.Watermark = e.Sequence
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return state, err
	}
	state.LegacyEvents = legacyTotal
	if legacyTotal > state.Watermark {
		state.Watermark = legacyTotal
	}
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return state, err
	}
	if err := writeAtomic(s.legacyPath(), append(raw, '\n')); err != nil {
		return state, err
	}
	return state, nil
}
