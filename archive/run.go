package archive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"

	"varydock/observe"
	"varydock/store"
)

func (e *Exporter) run(ctx context.Context) (ExportSummary, error) {
	resumed := len(e.known) > 0 || len(e.skipped) > 0
	if err := e.reconcileObjects(); err != nil {
		return ExportSummary{}, err
	}
	index, err := buildManifestIndex(e.source)
	if err != nil {
		return ExportSummary{}, err
	}

	summary := ExportSummary{
		Version: FormatVersion, Destination: e.options.Destination,
		Reasons: map[string]int{}, Resumed: resumed,
	}
	filter := observe.Filter{Origin: e.options.Origin, Target: e.options.Target}
	journalPath := observe.JournalPath(e.options.SourceRoot)

	// The journal is append-only and every synced line is immutable. Scanning
	// from the start on every run is cheap relative to copying bodies and makes
	// resume independent of byte-offset bookkeeping: every sequence is either
	// already present in the index or handled exactly once here.
	err = observe.ReadEvents(journalPath, func(event observe.Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		summary.EventsScanned++
		e.index.LastScannedSequence = event.Sequence
		e.origins[event.Resource.Origin] = struct{}{}
		if !filter.Includes(event) {
			return nil
		}
		if _, done := e.known[event.Sequence]; done {
			return nil
		}
		if _, done := e.skipped[event.Sequence]; done {
			return nil
		}
		return e.handle(event, index, &summary)
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return summary, err
	}

	if err := e.writeAttempts(ctx); err != nil {
		return summary, err
	}
	if err := e.commit(); err != nil {
		return summary, err
	}
	summary.Completed = len(e.index.Completed)
	summary.Unrecordable = len(e.index.Unrecordable)
	summary.ObjectBytes = e.index.ObjectBytes
	summary.Reasons = e.reasons
	return summary, nil
}

func (e *Exporter) handle(event observe.Event, index *manifestIndex, summary *ExportSummary) error {
	reason, detail := classifyUnrecordable(event)
	if reason != "" {
		e.rememberUnrecordable(event, reason, detail)
		return nil
	}

	delivery, missingReason, err := reconstructDelivery(event, index)
	if err != nil {
		// The exact generation the client received is gone from the source. The
		// request still completed on the wire, but its archived representation
		// cannot be reconstructed, so it must not become a delivery.
		e.rememberUnrecordable(event, missingReason, err.Error())
		return nil
	}

	if delivery.Body != nil {
		ref := store.Object{SHA256: delivery.Body.SHA256, Bytes: delivery.Body.Bytes}
		created, err := copyObject(e.options.SourceRoot, e.target, ref)
		if err != nil {
			return fmt.Errorf("sequence %d object: %w", event.Sequence, err)
		}
		if created {
			summary.NewObjects++
			e.index.Objects++
			e.index.ObjectBytes += delivery.Body.Bytes
		}
	}

	if err := writeJSONAtomic(e.target.deliveryPath(event.Sequence), delivery); err != nil {
		return fmt.Errorf("sequence %d delivery: %w", event.Sequence, err)
	}
	e.known[event.Sequence] = struct{}{}
	e.index.Completed = append(e.index.Completed, event.Sequence)
	summary.NewDeliveries++
	return nil
}

// classifyUnrecordable returns a reason for every sequence that is not a
// completed delivery available to the shared store. An empty reason means the
// event is a candidate delivery.
func classifyUnrecordable(event observe.Event) (reason, detail string) {
	if event.Outcome == observe.Canceled {
		return ReasonCanceled, event.Failure
	}
	switch event.Outcome {
	case observe.Failure, observe.Unavailable:
		return ReasonUncompleted, event.Failure
	case observe.Bypass:
		// Bypassed responses are never written to the shared store, so there is
		// no end-to-end representation or body to archive. Their upstream
		// attempts remain visible in the journal and in the attempts extract.
		return ReasonBypass, event.Failure
	}
	if event.Status == 0 {
		return ReasonUncompleted, event.Failure
	}
	if event.Delivered == nil {
		// A terminal response that was delivered but never persisted (for
		// example a non-storable 200) has no on-disk representation.
		return ReasonBypass, event.Failure
	}
	return "", ""
}

func (e *Exporter) rememberUnrecordable(event observe.Event, reason, detail string) {
	entry := Unrecordable{
		Sequence: event.Sequence, At: event.At, Resource: event.Resource, Method: event.Method,
		Outcome: event.Outcome, Status: event.Status, Reason: reason, Detail: detail,
	}
	e.skipped[event.Sequence] = struct{}{}
	e.index.Unrecordable = append(e.index.Unrecordable, entry)
	e.reasons[reason]++
}

// resolveOrigin records the origin the archived traffic actually used. An
// explicit -origin filter wins; otherwise a single observed origin is recorded
// and multiple origins leave the field for the operator rather than guessing.
func (e *Exporter) resolveOrigin() string {
	if e.options.Origin != "" {
		return e.options.Origin
	}
	if len(e.origins) == 1 {
		for origin := range e.origins {
			return origin
		}
	}
	return ""
}

// reconcileObjects validates every object already advertised by the index and
// every delivery file. Corrupt or missing pieces drop their sequences from the
// completed set so the journal scan rebuilds them during this run, which makes
// a previously interrupted or tampered export converge back to a clean archive.
func (e *Exporter) reconcileObjects() error {
	badObjects := map[string]struct{}{}
	entries, err := os.ReadDir(e.target.objects)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		ref := store.Object{SHA256: entry.Name(), Bytes: info.Size()}
		if err := ref.Validate(); err != nil || verifyObject(e.target.objectPath(entry.Name()), ref) != nil {
			badObjects[entry.Name()] = struct{}{}
			if err := os.Remove(e.target.objectPath(entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}

	keep := e.index.Completed[:0]
	for _, sequence := range e.index.Completed {
		rebuild := false
		path := e.target.deliveryPath(sequence)
		var delivery Delivery
		if err := readJSON(path, &delivery); err != nil {
			rebuild = true
		} else if delivery.Body != nil {
			if _, bad := badObjects[delivery.Body.SHA256]; bad {
				rebuild = true
			} else if _, missing := os.Stat(e.target.objectPath(delivery.Body.SHA256)); missing != nil {
				rebuild = true
			}
		}
		if rebuild {
			delete(e.known, sequence)
			os.Remove(path)
			continue
		}
		keep = append(keep, sequence)
	}
	e.index.Completed = keep
	return syncDirectory(e.target.objects)
}

func (e *Exporter) commit() error {
	sort.Slice(e.index.Completed, func(i, j int) bool { return e.index.Completed[i] < e.index.Completed[j] })
	sort.Slice(e.index.Unrecordable, func(i, j int) bool {
		return e.index.Unrecordable[i].Sequence < e.index.Unrecordable[j].Sequence
	})
	if len(e.index.Completed) > 0 {
		e.index.LastSequence = e.index.Completed[len(e.index.Completed)-1]
	}
	e.index.Deliveries = len(e.index.Completed)

	e.meta.UpdatedAt = e.now()
	if e.meta.Origin == "" {
		e.meta.Origin = e.resolveOrigin()
	}
	if err := writeJSONAtomic(e.target.root+string(os.PathSeparator)+metaFile, e.meta); err != nil {
		return err
	}
	// The index is the last writer: its atomic replacement marks a consistent
	// checkpoint. A crash before this leaves delivery/object files in place but
	// unadvertised, so the next run simply rewrites them.
	return writeJSONAtomic(e.target.root+string(os.PathSeparator)+indexFile, e.index)
}
