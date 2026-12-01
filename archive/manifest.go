package archive

import (
	"errors"
	"fmt"
	"net/http"
	"sort"

	"varydock/observe"
	"varydock/store"
)

// generationKey identifies one representation revision across all resources.
type generationKey struct {
	resourceKey string
	generation  uint64
}

// manifestIndex holds every representation record currently reachable in a
// source cache. A generation that was superseded or retired before the export
// simply has no entry; the caller records the sequence as unrecordable.
type manifestIndex struct {
	records map[generationKey]store.Record
}

func buildManifestIndex(reader *store.Reader) (*manifestIndex, error) {
	manifests, err := reader.Manifests()
	if err != nil {
		return nil, err
	}
	index := &manifestIndex{records: make(map[generationKey]store.Record)}
	for _, manifest := range manifests {
		key := manifest.Resource.Key()
		for _, record := range manifest.Records {
			index.records[generationKey{resourceKey: key, generation: record.Generation}] = record
		}
	}
	return index, nil
}

func (m *manifestIndex) lookup(resource store.Resource, subject *observe.Subject) (store.Record, bool) {
	if subject == nil {
		return store.Record{}, false
	}
	record, ok := m.records[generationKey{resourceKey: resource.Key(), generation: subject.Generation}]
	return record, ok
}

// orderedFields serializes stored end-to-end headers while preserving the
// field order of the canonical map and the order of repeated values.
func orderedFields(header http.Header) DeliveryHeader {
	names := make([]string, 0, len(header))
	for name := range header {
		names = append(names, name)
	}
	sort.Strings(names)
	fields := make([]HeaderField, 0)
	for _, name := range names {
		for _, value := range header.Values(name) {
			fields = append(fields, HeaderField{Name: name, Value: value})
		}
	}
	return DeliveryHeader{Fields: fields}
}

func (h DeliveryHeader) httpHeader() http.Header {
	out := make(http.Header, len(h.Fields))
	for _, field := range h.Fields {
		out.Add(field.Name, field.Value)
	}
	return out
}

var errNoSubject = errors.New("event has no delivered representation")

// reconstructDelivery builds the immutable delivery for one completed event.
// It returns ReasonSuperseded when the exact generation the proxy delivered is
// no longer present in the source cache.
func reconstructDelivery(event observe.Event, index *manifestIndex) (Delivery, string, error) {
	record, ok := index.lookup(event.Resource, event.Delivered)
	if !ok {
		return Delivery{}, ReasonSuperseded, fmt.Errorf("generation %d is not retained for %s",
			eventSubjectGeneration(event), event.Resource.Target)
	}
	delivery := Delivery{
		Version:    FormatVersion,
		Sequence:   event.Sequence,
		At:         event.At,
		Resource:   event.Resource,
		Method:     event.Method,
		Status:     event.Status,
		Outcome:    event.Outcome,
		Header:     orderedFields(record.Header),
		Generation: record.Generation,
		Variant:    record.Identity.Key,
	}
	if hasBody(event.Method, event.Status) {
		delivery.Body = &BodyReference{SHA256: record.Object.SHA256, Bytes: record.Object.Bytes}
	}
	return delivery, "", nil
}

func eventSubjectGeneration(event observe.Event) uint64 {
	if event.Delivered != nil {
		return event.Delivered.Generation
	}
	return 0
}

// hasBody mirrors the proxy write path: HEAD requests and 204/304 responses
// never carry a body, regardless of the stored object.
func hasBody(method string, status int) bool {
	if method == http.MethodHead || status == http.StatusNotModified || status == http.StatusNoContent {
		return false
	}
	return true
}
