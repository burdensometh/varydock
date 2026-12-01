package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"varydock/variant"
)

// SegmentFormat is the on-disk format version for segmented manifests.
const SegmentFormat = 2

// RecordsPerSegment bounds how many representations one independently
// verifiable segment may carry.
const RecordsPerSegment = 64

const maxSegmentBytes = maxManifestBytes
const maxIndexBytes = maxManifestBytes

// ErrCorruptSegment marks a resource whose segmented manifest cannot be
// reassembled because one of its segments failed independent verification.
// The failing resource and segment are recorded in Corruption.
var ErrCorruptSegment = errors.New("segmented manifest verification failed")

// SegmentRef is the resource-level index entry for one segment file.
type SegmentRef struct {
	Segment int      `json:"segment"`
	Count   int      `json:"count"`
	SHA256  string   `json:"sha256"`
	Keys    []string `json:"keys"`
}

// SegmentIndex is the version 2 resource manifest. It holds no record
// bodies: every representation lives in a separately verifiable segment.
type SegmentIndex struct {
	Version  int          `json:"version"`
	Resource Resource     `json:"resource"`
	Revision uint64       `json:"revision"`
	Segments []SegmentRef `json:"segments"`
}

// Segment is the envelope of one independently verifiable metadata segment.
// Its sha256 field authenticates the canonical payload (segment number and
// records) and therefore is never itself part of the hashed bytes.
type Segment struct {
	Segment int      `json:"segment"`
	Records []Record `json:"records"`
	SHA256  string   `json:"sha256"`
}

// segmentBody is the canonical, hash-only projection of a segment. It is
// also the exact byte layout written inside the envelope file.
type segmentBody struct {
	Segment int      `json:"segment"`
	Records []Record `json:"records"`
}

// Corruption locates a bad segmented manifest down to the resource and the
// offending segment.
type Corruption struct {
	ResourceKey string `json:"resource_key"`
	Target      string `json:"target"`
	Segment     int    `json:"segment"`
	Path        string `json:"path"`
	Detail      string `json:"detail"`
}

func (c Corruption) Error() string {
	return fmt.Sprintf("%v: resource %s segment %d (%s): %s",
		ErrCorruptSegment, c.ResourceKey, c.Segment, c.Path, c.Detail)
}

// Err returns the sentinel error this corruption is classified as.
func (c Corruption) Err() error {
	return ErrCorruptSegment
}

// segmentPayload is the canonical byte sequence whose digest is stored in
// the segment envelope and the index.
func segmentPayload(segment int, records []Record) ([]byte, error) {
	raw, err := json.MarshalIndent(segmentBody{Segment: segment, Records: records}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// segmentFile is the full on-disk envelope: canonical payload fields first,
// then the authenticating digest.
func segmentFile(segment int, records []Record, sum string) ([]byte, error) {
	raw, err := json.MarshalIndent(Segment{Segment: segment, Records: records, SHA256: sum}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

func hashHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (p layout) segmentDir(key string) string {
	return filepath.Join(p.segments, key)
}

func (p layout) indexPath(key string) string {
	return filepath.Join(p.segmentDir(key), "index.json")
}

func (p layout) segmentPath(key string, segment int) string {
	return filepath.Join(p.segmentDir(key), fmt.Sprintf("%d.json", segment))
}

// segmentKeys lists resources that have a segmented (v2) manifest.
func (p layout) segmentKeys() ([]string, error) {
	entries, err := os.ReadDir(p.segments)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	result := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || !isHash(entry.Name()) {
			continue
		}
		result = append(result, entry.Name())
	}
	return result, nil
}

func decodeFile(path string, limit int, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > int64(limit) {
		return fmt.Errorf("invalid file size")
	}
	decoder := json.NewDecoder(io.LimitReader(file, int64(limit)+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("trailing data")
	}
	return nil
}

// readSegment opens and independently verifies one segment file. The
// returned records are only trusted when the error is nil.
func (p layout) readSegment(key string, ref SegmentRef) (Segment, error) {
	path := p.segmentPath(key, ref.Segment)
	var seg Segment
	if err := decodeFile(path, maxSegmentBytes, &seg); err != nil {
		return seg, err
	}
	if seg.Segment != ref.Segment {
		return seg, fmt.Errorf("segment number %d does not match index slot %d", seg.Segment, ref.Segment)
	}
	if len(seg.Records) != ref.Count {
		return seg, fmt.Errorf("segment %d holds %d records, index expects %d", ref.Segment, len(seg.Records), ref.Count)
	}
	payload, err := segmentPayload(seg.Segment, seg.Records)
	if err != nil {
		return seg, err
	}
	digest := hashHex(payload)
	if seg.SHA256 != digest {
		return seg, fmt.Errorf("segment %d payload digest mismatch", ref.Segment)
	}
	if ref.SHA256 != "" && ref.SHA256 != digest {
		return seg, fmt.Errorf("segment %d digest disagrees with index", ref.Segment)
	}
	if !isHash(seg.SHA256) {
		return seg, fmt.Errorf("segment %d has an invalid digest", ref.Segment)
	}
	for _, record := range seg.Records {
		if err := record.validate(); err != nil {
			return seg, fmt.Errorf("segment %d record: %w", ref.Segment, err)
		}
	}
	return seg, nil
}

func (idx SegmentIndex) validate(key string) error {
	if idx.Version != SegmentFormat {
		return fmt.Errorf("unsupported segmented format version %d", idx.Version)
	}
	if err := idx.Resource.Validate(); err != nil {
		return err
	}
	if idx.Resource.Key() != key || idx.Revision == 0 {
		return fmt.Errorf("%w: segment index key or revision mismatch", ErrCorrupt)
	}
	if len(idx.Segments) == 0 {
		return fmt.Errorf("%w: segment index lists no segments", ErrCorrupt)
	}
	for i, ref := range idx.Segments {
		if ref.Segment != i || ref.Count <= 0 || len(ref.Keys) != ref.Count || !isHash(ref.SHA256) {
			return fmt.Errorf("%w: invalid segment index entry %d", ErrCorrupt, i)
		}
	}
	return nil
}

// readSegmented loads and cross-checks a complete segmented manifest. On
// failure the error wraps the resource and segment that failed, and no
// partially assembled records are returned.
func (p layout) readSegmented(key string) (Manifest, []SegmentRef, error) {
	var idx SegmentIndex
	if err := decodeFile(p.indexPath(key), maxIndexBytes, &idx); err != nil {
		return Manifest{}, nil, Corruption{
			ResourceKey: key, Segment: -1, Path: p.indexPath(key), Detail: err.Error(),
		}
	}
	if err := idx.validate(key); err != nil {
		var c Corruption
		if errors.As(err, &c) {
			return Manifest{}, nil, err
		}
		return Manifest{}, nil, Corruption{
			ResourceKey: key, Segment: -1, Path: p.indexPath(key), Detail: err.Error(),
		}
	}
	manifest := Manifest{Version: FormatVersion, Resource: idx.Resource, Revision: idx.Revision, Records: []Record{}}
	seenKeys := make(map[string]struct{})
	seenGenerations := make(map[uint64]struct{})
	for _, ref := range idx.Segments {
		seg, err := p.readSegment(key, ref)
		if err != nil {
			return Manifest{}, idx.Segments, Corruption{
				ResourceKey: key, Target: idx.Resource.Target, Segment: ref.Segment,
				Path: p.segmentPath(key, ref.Segment), Detail: err.Error(),
			}
		}
		for i, record := range seg.Records {
			if record.Identity.Key != ref.Keys[i] {
				return Manifest{}, idx.Segments, Corruption{
					ResourceKey: key, Target: idx.Resource.Target, Segment: ref.Segment,
					Path: p.segmentPath(key, ref.Segment), Detail: "segment record key disagrees with index",
				}
			}
			if _, duplicate := seenKeys[record.Identity.Key]; duplicate {
				return Manifest{}, idx.Segments, Corruption{
					ResourceKey: key, Target: idx.Resource.Target, Segment: ref.Segment,
					Path: p.segmentPath(key, ref.Segment), Detail: "duplicate variant key across segments",
				}
			}
			if _, duplicate := seenGenerations[record.Generation]; duplicate || record.Generation > idx.Revision {
				return Manifest{}, idx.Segments, Corruption{
					ResourceKey: key, Target: idx.Resource.Target, Segment: ref.Segment,
					Path: p.segmentPath(key, ref.Segment), Detail: "invalid generation order across segments",
				}
			}
			seenKeys[record.Identity.Key] = struct{}{}
			seenGenerations[record.Generation] = struct{}{}
			manifest.Records = append(manifest.Records, record)
		}
	}
	if len(manifest.Records) > 0 {
		names, err := variant.Names(manifest.Records[0].Header)
		if err != nil {
			return Manifest{}, idx.Segments, Corruption{
				ResourceKey: key, Target: idx.Resource.Target, Segment: -1,
				Path: p.indexPath(key), Detail: err.Error(),
			}
		}
		if !manifest.Records[0].Identity.SameNames(names) {
			return Manifest{}, idx.Segments, Corruption{
				ResourceKey: key, Target: idx.Resource.Target, Segment: -1,
				Path: p.indexPath(key), Detail: "header and variant fields disagree",
			}
		}
	}
	return manifest, idx.Segments, nil
}

// writeSegmented persists a manifest as independently verifiable segments
// and atomically publishes the index. Existing verified segments are reused
// so an interrupted conversion resumes without rewriting the whole resource.
func (p layout) writeSegmented(key string, data Manifest, beforeRename func() error) (bool, []SegmentRef, error) {
	if err := data.validate(key); err != nil {
		return false, nil, err
	}
	if len(data.Records) == 0 {
		return false, nil, fmt.Errorf("%w: segmented manifest requires at least one record", ErrCorrupt)
	}
	if err := os.MkdirAll(p.segmentDir(key), 0o750); err != nil {
		return false, nil, err
	}
	refs := make([]SegmentRef, 0, (len(data.Records)+RecordsPerSegment-1)/RecordsPerSegment)
	for start := 0; start < len(data.Records); start += RecordsPerSegment {
		end := min(start+RecordsPerSegment, len(data.Records))
		records := data.Records[start:end]
		segment := len(refs)
		payload, err := segmentPayload(segment, records)
		if err != nil {
			return false, nil, err
		}
		if len(payload) > maxSegmentBytes {
			return false, nil, errors.New("segment exceeds file size limit")
		}
		sum := hashHex(payload)
		ref := SegmentRef{Segment: segment, Count: len(records), SHA256: sum, Keys: make([]string, len(records))}
		for i, record := range records {
			ref.Keys[i] = record.Identity.Key
		}
		// Reuse an already verified segment when its bytes are unchanged.
		if existing, err := p.readSegment(key, ref); err == nil && segmentsEqual(existing.Records, records) {
			refs = append(refs, ref)
			continue
		}
		envelope, err := segmentFile(segment, records, sum)
		if err != nil {
			return false, nil, err
		}
		visible, err := replace(p.segmentPath(key, segment), envelope, nil)
		if err != nil || !visible {
			return false, nil, err
		}
		refs = append(refs, ref)
	}
	index := SegmentIndex{Version: SegmentFormat, Resource: data.Resource, Revision: data.Revision, Segments: refs}
	raw, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return false, nil, err
	}
	if len(raw)+1 > maxIndexBytes {
		return false, nil, errors.New("segment index exceeds file size limit")
	}
	visible, err := replace(p.indexPath(key), append(raw, '\n'), beforeRename)
	if err != nil || !visible {
		return visible, refs, err
	}
	p.pruneStaleSegments(key, refs)
	return true, refs, nil
}

// pruneStaleSegments removes numbered segment files that the published
// index no longer references. Failures are best-effort: the index is the
// authority, and collection never treats segment files as bodies.
func (p layout) pruneStaleSegments(key string, refs []SegmentRef) {
	live := make(map[int]struct{}, len(refs))
	for _, ref := range refs {
		live[ref.Segment] = struct{}{}
	}
	entries, err := os.ReadDir(p.segmentDir(key))
	if err != nil {
		return
	}
	for _, entry := range entries {
		var segment int
		if _, err := fmt.Sscanf(entry.Name(), "%d.json", &segment); err != nil {
			continue
		}
		if _, keep := live[segment]; keep {
			continue
		}
		_ = os.Remove(filepath.Join(p.segmentDir(key), entry.Name()))
	}
	_ = syncDirectory(p.segmentDir(key))
}

func segmentsEqual(a, b []Record) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !recordsEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

func recordsEqual(a, b Record) bool {
	if a.Generation != b.Generation || a.Object != b.Object || a.Identity.Key != b.Identity.Key ||
		!a.Timing.Sent.Equal(b.Timing.Sent) || !a.Timing.Received.Equal(b.Timing.Received) ||
		!a.Published.Equal(b.Published) {
		return false
	}
	if len(a.Identity.Fields) != len(b.Identity.Fields) || len(a.Header) != len(b.Header) {
		return false
	}
	for i := range a.Identity.Fields {
		if a.Identity.Fields[i].Name != b.Identity.Fields[i].Name ||
			!equalStrings(a.Identity.Fields[i].Values, b.Identity.Fields[i].Values) {
			return false
		}
	}
	for name := range a.Header {
		if !equalStrings(a.Header[name], b.Header[name]) {
			return false
		}
	}
	return true
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// removeSegmented deletes every file of a segmented resource.
func (p layout) removeSegmented(key string) error {
	if err := os.RemoveAll(p.segmentDir(key)); err != nil {
		return err
	}
	return syncDirectory(p.segments)
}
