package observe

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// appendN writes events 1..n through the legacy Journal so that both the v1
// JSONL journal and the paged store are exercised.
func appendN(t *testing.T, j *Journal, n int) {
	t.Helper()
	for seq := 1; seq <= n; seq++ {
		outcome := Hit
		if seq%3 == 0 {
			outcome = Failure
		}
		event := validEvent(uint64(seq), testClock.Add(time.Duration(seq)*time.Second), outcome, "/page")
		if _, err := j.Append(event); err != nil {
			t.Fatalf("append %d: %v", seq, err)
		}
	}
}

func pageAll(t *testing.T, j *Journal, limit int) []Event {
	t.Helper()
	var collected []Event
	var cursor *string
	for {
		page, err := j.Page(cursor, limit)
		if err != nil {
			t.Fatalf("page: %v", err)
		}
		collected = append(collected, page.Events...)
		if page.Next == "" {
			return collected
		}
		cursor = &page.Next
	}
}

func TestPagedStoreOrdersBySequenceAcrossSegmentsAndRestarts(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	const total = 25
	appendN(t, j, total)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: cursors and ordering must survive a full process restart.
	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	got := pageAll(t, j, 7)
	if len(got) != total {
		t.Fatalf("paged through %d events, want %d", len(got), total)
	}
	for i, e := range got {
		if e.Sequence != uint64(i+1) {
			t.Fatalf("position %d has sequence %d", i, e.Sequence)
		}
	}
}

func TestSameSecondFailureAndHitEachAppearOnce(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	same := testClock.Add(42 * time.Second)
	first := validEvent(1, same, Failure, "/race")
	second := validEvent(2, same, Hit, "/race")
	if _, err := j.Append(first); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(second); err != nil {
		t.Fatal(err)
	}

	got := pageAll(t, j, 1)
	if len(got) != 2 {
		t.Fatalf("expected both same-second events, got %d", len(got))
	}
	if got[0].Outcome != Failure || got[1].Outcome != Hit {
		t.Fatalf("same-second events lost their order or identity: %s then %s", got[0].Outcome, got[1].Outcome)
	}
	if got[0].At != got[1].At {
		t.Fatal("test setup no longer shares one timestamp")
	}
}

func TestCursorPinsSnapshotNewEventsWaitForNextTraversal(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	appendN(t, j, 4)

	first, err := j.Page(nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Events) != 2 || first.Last != 2 || first.Next == "" {
		t.Fatalf("unexpected first page: %+v", first)
	}
	if first.Visible != 4 {
		t.Fatalf("snapshot should pin to sequence 4, got %d", first.Visible)
	}

	// Events arriving after the traversal started must not enter its pages.
	for seq := 5; seq <= 6; seq++ {
		outcome := Hit
		if seq%3 == 0 {
			outcome = Failure
		}
		if _, err := j.Append(validEvent(uint64(seq), testClock.Add(time.Duration(seq)*time.Second), outcome, "/page")); err != nil {
			t.Fatal(err)
		}
	}
	second, err := j.Page(&first.Next, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Events) != 2 || second.First != 3 || second.Last != 4 {
		t.Fatalf("old cursor moved beyond its snapshot: %+v", second)
	}
	if second.Next != "" {
		t.Fatalf("traversal should end at the pinned snapshot, got cursor %q", second.Next)
	}

	// A fresh traversal sees everything visible at its own start.
	fresh, err := j.Page(nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(fresh.Events) != 6 || fresh.Visible != 6 {
		t.Fatalf("new traversal must see the full history: %+v", fresh)
	}
}

func TestCursorNeverMovesBackwards(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	appendN(t, j, 10)

	page, err := j.Page(nil, 4)
	if err != nil {
		t.Fatal(err)
	}
	want := []uint64{1, 2, 3, 4}
	if !equalSeq(sequences(page.Events), want) {
		t.Fatalf("first page = %v, want %v", sequences(page.Events), want)
	}
	// The following page can never expose a sequence at or before the cursor.
	next, err := j.Page(&page.Next, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range next.Events {
		if e.Sequence <= 4 {
			t.Fatalf("cursor regressed to sequence %d", e.Sequence)
		}
	}
	if !equalSeq(sequences(next.Events), []uint64{5, 6, 7, 8}) {
		t.Fatalf("second page = %v", sequences(next.Events))
	}

	// Re-issuing an already consumed cursor returns the same page again:
	// positions never jump or move backwards.
	replay, err := j.Page(&page.Next, 4)
	if err != nil {
		t.Fatal(err)
	}
	if !equalSeq(sequences(replay.Events), sequences(next.Events)) {
		t.Fatalf("replayed cursor drifted: %v vs %v", sequences(replay.Events), sequences(next.Events))
	}
}

func TestInvalidCursorRejected(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	bad := "not-a-cursor"
	if _, err := j.Page(&bad, 10); err == nil {
		t.Fatal("expected malformed cursor to be rejected")
	}
	if _, err := j.Page(nil, 0); err == nil {
		t.Fatal("expected limit below 1 to be rejected")
	}
	if _, err := j.Page(nil, maxPageLimit+1); err == nil {
		t.Fatal("expected oversized limit to be rejected")
	}
}

func TestRebuildsIndexFromSegmentsOnReopen(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, j, 9)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(filepath.Join(pagedDir(root), indexFileName)); err != nil {
		t.Fatal(err)
	}
	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got := pageAll(t, j, 3)
	if len(got) != 9 || !equalSeq(sequences(got), []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}) {
		t.Fatalf("index rebuild lost events: %v", sequences(got))
	}
}

func TestTruncatesPartialTrailingSegmentLine(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, j, 3)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	entries, err := listSegmentFiles(filepath.Join(pagedDir(root), segmentsDirName))
	if err != nil {
		t.Fatal(err)
	}
	seg := filepath.Join(pagedDir(root), segmentsDirName, segmentName(entries[len(entries)-1]))
	f, err := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("{\"version\":1,\"incomplete\":"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got := pageAll(t, j, 2)
	if len(got) != 3 {
		t.Fatalf("partial line repair kept %d complete events, want 3", len(got))
	}
	// Appending continues exactly where the repaired segment ended.
	if _, err := j.Append(validEvent(4, testClock.Add(4*time.Second), Hit, "/page")); err != nil {
		t.Fatal(err)
	}
	got = pageAll(t, j, 2)
	if len(got) != 4 || got[3].Sequence != 4 {
		t.Fatalf("append after repair failed: %v", sequences(got))
	}
}

func TestMigrationBackfillsLegacyJournalAndPreservesSequences(t *testing.T) {
	root := t.TempDir()
	// Seed a legacy journal directly, as a pre-migration installation would
	// have on disk, without an events/ directory.
	legacy := JournalPath(root)
	f, err := os.OpenFile(legacy, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	for seq := 1; seq <= 6; seq++ {
		raw, err := json.Marshal(validEvent(uint64(seq), testClock.Add(time.Duration(seq)*time.Second), Hit, "/old"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(append(raw, '\n')); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	got := pageAll(t, j, 4)
	if len(got) != 6 || !equalSeq(sequences(got), []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("migration did not preserve original sequence order: %v", sequences(got))
	}

	// The next live event continues the sequence without colliding.
	if _, err := j.Append(validEvent(7, testClock.Add(7*time.Second), Failure, "/old")); err != nil {
		t.Fatal(err)
	}
	got = pageAll(t, j, 4)
	if len(got) != 7 || got[6].Sequence != 7 {
		t.Fatalf("post-migration append misplaced: %v", sequences(got))
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening is idempotent: no duplicate copies of the migrated events.
	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got = pageAll(t, j, 5)
	if len(got) != 7 {
		t.Fatalf("repeated migration duplicated events: got %d", len(got))
	}
	if j.Status().LastSequence != 7 {
		t.Fatalf("journal next sequence watermark wrong: %d", j.Status().LastSequence)
	}
}

func TestInterruptedMigrationResumesWithoutRegression(t *testing.T) {
	root := t.TempDir()
	legacy := JournalPath(root)
	f, err := os.OpenFile(legacy, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	for seq := 1; seq <= 8; seq++ {
		raw, _ := json.Marshal(validEvent(uint64(seq), testClock.Add(time.Duration(seq)*time.Second), Hit, "/mid"))
		if _, err := f.Write(append(raw, '\n')); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// First migration stops halfway: simulate by backfilling only part of the
	// legacy journal into a paged store.
	store, err := OpenPaged(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := ReadEvents(legacy, func(e Event) error {
		if e.Sequence <= 5 {
			return store.Append(e)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// A client already holding a position at sequence 3 must not see it again.
	early := encodeCursor(Cursor{Version: EventVersion, After: 3, End: 5})

	j, err := Open(root) // resumes the migration
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got := pageAll(t, j, 3)
	if len(got) != 8 || !equalSeq(sequences(got), []uint64{1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Fatalf("resumed migration produced %v", sequences(got))
	}
	page, err := j.Page(&early, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range page.Events {
		if e.Sequence <= 3 {
			t.Fatalf("saved pagination position regressed: saw %d again", e.Sequence)
		}
	}
}

func TestLegacyReportStaysReadableDuringAndAfterMigration(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, j, 5)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Wipe the derived paged store but keep the legacy journal: the original
	// report must still be generated from the native v1 file.
	if err := os.RemoveAll(pagedDir(root)); err != nil {
		t.Fatal(err)
	}
	report, err := ReadReport(JournalPath(root), Filter{})
	if err != nil {
		t.Fatalf("legacy report unreadable: %v", err)
	}
	if report.Counters.Events != 5 || report.Version != EventVersion {
		t.Fatalf("unexpected report counters: %+v", report.Counters)
	}
	if total := report.Counters.ByOutcome[Hit] + report.Counters.ByOutcome[Failure]; total != 5 {
		t.Fatalf("report outcomes lost: %+v", report.Counters.ByOutcome)
	}

	// And reopening migrates again transparently.
	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if len(pageAll(t, j, 2)) != 5 {
		t.Fatal("re-migration after store loss did not recover the history")
	}
	report2, err := j.Report(Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if report2.Counters.Events != 5 {
		t.Fatalf("journal report changed after migration: %+v", report2.Counters)
	}
}

func TestPagedStoreFailureDoesNotBlockLegacyAppend(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Inject a deterministic paged-store failure: the legacy JSONL journal is
	// the source of truth and must still accept and durably sync the event.
	j.mu.Lock()
	j.paged.problem = errors.New("simulated paged store failure")
	j.mu.Unlock()

	event := validEvent(1, testClock, Hit, "/x")
	if _, err := j.Append(event); err != nil {
		t.Fatalf("legacy append must survive paged store failure: %v", err)
	}
	if j.PageProblem() == nil {
		t.Fatal("expected the paged store problem to be recorded")
	}

	// The event survived in the legacy journal; a fresh store rebuilds from it.
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got := pageAll(t, reopened, 10)
	if len(got) != 1 || got[0].Sequence != 1 {
		t.Fatalf("event written during paged outage was not recovered: %v", sequences(got))
	}
}

func TestEventPageHTTPHandler(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	appendN(t, j, 6)

	admin := Admin{Journal: j}
	// Handler validation requires cache and clock; exercise the handler method
	// on a minimal mux instead of the full admin surface.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/events/page", admin.eventPage)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/events/page?limit=2", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var first Page
	if err := json.NewDecoder(rec.Body).Decode(&first); err != nil {
		t.Fatal(err)
	}
	if len(first.Events) != 2 || first.First != 1 || first.Last != 2 || first.Next == "" || first.Remaining != 4 {
		t.Fatalf("unexpected first HTTP page: %+v", first)
	}

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/events/page?limit=2&cursor="+first.Next, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("second page status = %d", rec.Code)
	}
	var second Page
	if err := json.NewDecoder(rec.Body).Decode(&second); err != nil {
		t.Fatal(err)
	}
	if !equalSeq(sequences(second.Events), []uint64{3, 4}) || second.Visible != 6 {
		t.Fatalf("unexpected second HTTP page: %+v", second)
	}

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/events/page?limit=9999", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad limit status = %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/events/page?cursor=not-a-cursor", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d, want 400", rec.Code)
	}
}

func TestSnapshotCursorIgnoresConcurrentAppends(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	appendN(t, j, 3)

	page, err := j.Page(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for seq := 4; seq <= 5; seq++ { // sequences 4 and 5 arrive mid-traversal
		if _, err := j.Append(validEvent(uint64(seq), testClock.Add(time.Duration(seq)*time.Second), Hit, "/page")); err != nil {
			t.Fatal(err)
		}
	}

	var seen []uint64
	cursor := page.Next
	for cursor != "" {
		next, err := j.Page(&cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range next.Events {
			seen = append(seen, e.Sequence)
		}
		cursor = next.Next
	}
	want := []uint64{2, 3}
	if !equalSeq(seen, want) {
		t.Fatalf("snapshot traversal saw %v, want %v", seen, want)
	}
}

func TestLegacyJournalBytesAreNeverModifiedByMigration(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, j, 4)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(JournalPath(root))
	if err != nil {
		t.Fatal(err)
	}
	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(validEvent(5, testClock.Add(5*time.Second), Hit, "/page")); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(JournalPath(root))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(after), string(before)) {
		t.Fatal("migration or reopen rewrote existing legacy journal bytes")
	}
}

func TestSegmentRotationKeepsPaginationStable(t *testing.T) {
	oldEvents := segmentMaxEvents
	segmentMaxEvents = 3
	t.Cleanup(func() { segmentMaxEvents = oldEvents })

	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	const total = 25
	appendN(t, j, total)

	listed, err := listSegmentFiles(filepath.Join(pagedDir(root), segmentsDirName))
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 9 { // 25 events, 3 per segment -> 9 segments
		t.Fatalf("expected nine rotated segments, got %d", len(listed))
	}
	got := pageAll(t, j, 2) // page size deliberately differs from segment size
	if len(got) != total || !equalSeq(sequences(got), seqRange(1, total)) {
		t.Fatalf("cross-segment pagination broken: %v", sequences(got))
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen rotates no further but must resolve the same cursor positions.
	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	listed, _ = listSegmentFiles(filepath.Join(pagedDir(root), segmentsDirName))
	got = pageAll(t, j, 5)
	if len(got) != total || !equalSeq(sequences(got), seqRange(1, total)) {
		t.Fatalf("post-restart cross-segment pagination broken: %v", sequences(got))
	}
}

func TestRecoversEmptyTrailingSegmentAfterRotationCrash(t *testing.T) {
	oldEvents := segmentMaxEvents
	segmentMaxEvents = 2
	t.Cleanup(func() { segmentMaxEvents = oldEvents })

	root := t.TempDir()
	store, err := OpenPaged(root)
	if err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 4; seq++ {
		if err := store.Append(validEvent(seq, testClock.Add(time.Duration(seq)*time.Second), Hit, "/x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after rotation created a fresh empty segment but before
	// any event landed in it.
	empty := filepath.Join(store.segDir, segmentName(2))
	f, err := os.OpenFile(empty, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenPaged(root)
	if err != nil {
		t.Fatalf("reopen with empty trailing segment: %v", err)
	}
	defer reopened.Close()
	if reopened.LastSequence() != 4 {
		t.Fatalf("recovered last sequence = %d, want 4", reopened.LastSequence())
	}
	if listed, _ := listSegmentFiles(reopened.segDir); len(listed) != 2 {
		t.Fatalf("empty trailing segment was not reclaimed: %v", listed)
	}
	// Appending continues with the reclaimed segment ID.
	if err := reopened.Append(validEvent(5, testClock.Add(5*time.Second), Hit, "/x")); err != nil {
		t.Fatal(err)
	}
	if reopened.openID != 2 {
		t.Fatalf("expected reuse of segment id 2, got %d", reopened.openID)
	}
}

func TestRepairTrustsDiskWhenIndexIsStale(t *testing.T) {
	root := t.TempDir()
	store, err := OpenPaged(root)
	if err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 3; seq++ {
		if err := store.Append(validEvent(seq, testClock.Add(time.Duration(seq)*time.Second), Hit, "/x")); err != nil {
			t.Fatal(err)
		}
	}
	// Roll the persisted index back to an empty state while the segment on
	// disk still carries all three events.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	stale := SegmentIndex{Version: EventVersion, Entries: []SegmentEntry{}}
	raw, _ := json.Marshal(stale)
	if err := writeAtomic(store.indexPath(), append(raw, '\n')); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenPaged(root)
	if err != nil {
		t.Fatalf("reopen with stale index: %v", err)
	}
	defer reopened.Close()
	if reopened.LastSequence() != 3 {
		t.Fatalf("disk-truth recovery lost events: last=%d", reopened.LastSequence())
	}
	page, err := reopened.ReadPage(nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !equalSeq(sequences(page.Events), []uint64{1, 2, 3}) {
		t.Fatalf("rebuilt index produced %v", sequences(page.Events))
	}
}

func TestCorruptPagedStoreDegradesWithoutLosingLegacyJournal(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, j, 4)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt the derived store with a non-contiguous segment; the native v1
	// journal on disk stays intact.
	store, err := OpenPaged(root)
	if err != nil {
		t.Fatal(err)
	}
	rogue := filepath.Join(store.segDir, segmentName(99))
	f, err := os.OpenFile(rogue, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(validEvent(42, testClock, Hit, "/rogue"))
	if _, err := f.Write(append(raw, '\n')); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen must still succeed: legacy journal, report and replay are usable.
	j, err = Open(root)
	if err != nil {
		t.Fatalf("corrupt paged store took the journal offline: %v", err)
	}
	defer j.Close()
	if j.PageProblem() == nil {
		t.Fatal("expected degraded paged store to be surfaced")
	}
	if _, err := j.Page(nil, 10); err == nil {
		t.Fatal("pagination must report its unavailability instead of panicking")
	}
	report, err := j.Report(Filter{})
	if err != nil || report.Counters.Events != 4 {
		t.Fatalf("legacy report must stay available: %v %+v", err, report.Counters)
	}
	if _, err := j.Append(validEvent(5, testClock.Add(5*time.Second), Hit, "/page")); err != nil {
		t.Fatalf("legacy append during degraded mode failed: %v", err)
	}
	if j.Health().Ready != true {
		t.Fatal("proxy readiness must follow the legacy journal, not the paged view")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Once the rogue segment is removed, the next open rebuilds the view and
	// recovers every event including the one appended while degraded.
	if err := os.Remove(rogue); err != nil {
		t.Fatal(err)
	}
	j, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.PageProblem() != nil {
		t.Fatalf("paged store did not recover: %v", j.PageProblem())
	}
	got := pageAll(t, j, 3)
	if len(got) != 5 || got[4].Sequence != 5 {
		t.Fatalf("events from the degraded window were not recovered: %v", sequences(got))
	}
}

func TestEmptyStorePagination(t *testing.T) {
	root := t.TempDir()
	j, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	page, err := j.Page(nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 0 || page.Next != "" || page.Visible != 0 {
		t.Fatalf("empty store page should be terminal: %+v", page)
	}
}

func seqRange(first, last int) []uint64 {
	out := make([]uint64, 0, last-first+1)
	for i := first; i <= last; i++ {
		out = append(out, uint64(i))
	}
	return out
}

func sequences(events []Event) []uint64 {
	out := make([]uint64, len(events))
	for i, e := range events {
		out[i] = e.Sequence
	}
	return out
}

func equalSeq(a, b []uint64) bool {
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
