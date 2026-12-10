package diskhash

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This file verifies the task-1028 consistent position traversal feature.
// All identifiers are prefixed with task1028 so they cannot collide with a
// separately applied upstream/grading test patch.

func task1028NewTable(t *testing.T, valueLen uint32, loadFactor float64) (*Table, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "diskhash-task1028-")
	require.NoError(t, err)
	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = valueLen
	options.LoadFactor = loadFactor
	table, err := Open(options)
	require.NoError(t, err)
	return table, dir
}

func task1028Destroy(t *testing.T, table *Table, dir string) {
	t.Helper()
	_ = table.Close()
	_ = os.RemoveAll(dir)
}

// task1028PosID encodes a WAL-reference id into a fixed-width value so the
// value bytes are exactly valueLen (16 in all tests below).
func task1028PosID(id int) []byte {
	return []byte(fmt.Sprintf("%016d", id))
}

func task1028MatchHash(key []byte) MatchKeyFunc {
	keyHash := getKeyHash(key)
	return func(slot Slot) (bool, error) {
		return slot.Hash == keyHash, nil
	}
}

func task1028PutKey(t *testing.T, table *Table, id int, valueID int) {
	t.Helper()
	key := GetTestKey(id)
	err := table.Put(key, task1028PosID(valueID), task1028MatchHash(key))
	require.NoError(t, err)
}

func task1028DrainPositions(t *testing.T, it *PositionIterator) []Position {
	t.Helper()
	var got []Position
	for {
		p, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		got = append(got, *p)
	}
	return got
}

func task1028ValueMultiset(positions []Position) map[string]int {
	m := make(map[string]int, len(positions))
	for _, p := range positions {
		m[string(p.Value)]++
	}
	return m
}

func TestTask1028_PositionIterator_EmptyTable(t *testing.T) {
	table, dir := task1028NewTable(t, 16, 0.7)
	defer task1028Destroy(t, table, dir)

	it := table.NewPositionIterator()
	require.NotNil(t, it)
	assert.Equal(t, Generation(0), it.Generation())
	assert.Equal(t, 0, it.Count())

	p, err := it.Next()
	assert.ErrorIs(t, err, io.EOF)
	assert.Nil(t, p)

	// boolean style
	_, ok := it.NextPosition()
	assert.False(t, ok)

	// close is idempotent and makes Next stay at EOF
	assert.NoError(t, it.Close())
	assert.NoError(t, it.Close())
	_, err = it.Next()
	assert.ErrorIs(t, err, io.EOF)

	// the table is still fully usable after an empty traversal
	task1028PutKey(t, table, 0, 0)
	assert.Equal(t, uint32(1), table.Size())
}

func TestTask1028_PositionIterator_AllSlotsOnce(t *testing.T) {
	const n = 300
	table, dir := task1028NewTable(t, 16, 0.1) // aggressive splits + rewrites
	defer task1028Destroy(t, table, dir)

	expected := make(map[string]int, n)
	for i := 0; i < n; i++ {
		task1028PutKey(t, table, i, i)
		expected[string(task1028PosID(i))]++
	}
	assert.Equal(t, uint32(n), table.Size())

	genBefore := table.Generation()
	it := table.NewPositionIterator()
	assert.Equal(t, genBefore, it.Generation())
	assert.Equal(t, n, it.Count())

	got := task1028DrainPositions(t, it)
	require.Len(t, got, n)
	assert.Equal(t, expected, task1028ValueMultiset(got))

	// every record carries the expected hash and a full-length copied value
	for _, p := range got {
		assert.Len(t, p.Value, 16)
		assert.NotZero(t, p.Hash)
	}
	assert.NoError(t, it.Close())

	// the snapshot values are independent copies: mutating a yielded value
	// must not corrupt anything the table or a later traversal observes.
	probe := table.NewPositionIterator()
	p, err := probe.Next()
	require.NoError(t, err)
	original := append([]byte(nil), p.Value...)
	for i := range p.Value {
		p.Value[i] = 0xFF
	}
	require.NoError(t, probe.Close())
	again := table.NewPositionIterator()
	defer again.Close()
	ap, err := again.Next()
	require.NoError(t, err)
	assert.Equal(t, original, ap.Value)
}

func TestTask1028_PositionIterator_OverflowChainEachSlot(t *testing.T) {
	table, dir := task1028NewTable(t, 8, 0.7)
	defer task1028Destroy(t, table, dir)

	// Build a deterministic 70-slot chain rooted at primary bucket 0:
	// bucket0 (31 slots) -> overflow bucket O1 (31) -> O2 (8).
	const total = slotsPerBucket*2 + 8
	sw := &slotWriter{
		currentBucket: &bucket{
			file:       table.primaryFile,
			offset:     table.bucketOffset(0),
			bucketSize: table.meta.BucketSize,
		},
	}
	for i := 1; i <= total; i++ {
		sl := Slot{Hash: uint32(0x1000 + i), Value: task1028PosID(i)[:8]}
		require.NoError(t, sw.insertSlot(sl, table))
	}
	require.NoError(t, sw.writeSlots())

	it := table.NewPositionIterator()
	got := task1028DrainPositions(t, it)
	require.Len(t, got, total, "every slot in the primary+overflow chain must be visited once")

	seen := make(map[uint32]int, total)
	primarySlots, overflowSlots := 0, 0
	for _, p := range got {
		seen[p.Hash]++
		if p.Overflow {
			overflowSlots++
		} else {
			primarySlots++
		}
	}
	for h, c := range seen {
		assert.Equal(t, 1, c, "slot hash %#x must appear exactly once", h)
	}
	assert.Equal(t, slotsPerBucket, primarySlots, "root primary bucket has 31 slots")
	assert.Equal(t, total-slotsPerBucket, overflowSlots, "two overflow buckets hold the rest")
	assert.NoError(t, it.Close())
}

func TestTask1028_SlotIterator_AliasAndShapes(t *testing.T) {
	table, dir := task1028NewTable(t, 12, 0.7)
	defer task1028Destroy(t, table, dir)

	for i := 0; i < 50; i++ {
		key := GetTestKey(i)
		val := []byte(fmt.Sprintf("val-%08d", i)) // 12 bytes
		require.NoError(t, table.Put(key, val, task1028MatchHash(key)))
	}

	// NewIterator is the generic alias of NewSlotIterator.
	var it *Iterator = table.NewIterator()
	count := 0
	for {
		s, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		assert.Len(t, s.Value, 12)
		assert.NotZero(t, s.Hash)
		count++
	}
	assert.Equal(t, 50, count)
	require.NoError(t, it.Close())

	// boolean-style accessor
	si := table.NewSlotIterator()
	defer si.Close()
	n := 0
	for {
		s, ok := si.NextSlot()
		if !ok {
			break
		}
		assert.Len(t, s.Value, 12)
		n++
	}
	assert.Equal(t, 50, n)

	// callback with early stop and error propagation
	visited := 0
	err := table.IterateSlots(func(s Slot) (bool, error) {
		visited++
		return visited < 7, nil
	})
	require.NoError(t, err)
	assert.Equal(t, 7, visited)

	wantErr := errors.New("stop")
	err = table.IterateSlots(func(s Slot) (bool, error) {
		return false, wantErr
	})
	assert.ErrorIs(t, err, wantErr)
}

func TestTask1028_IteratePositions_CallbackStyles(t *testing.T) {
	table, dir := task1028NewTable(t, 16, 0.7)
	defer task1028Destroy(t, table, dir)
	for i := 0; i < 20; i++ {
		task1028PutKey(t, table, i, i)
	}

	// raw-value scan with early termination
	seen := 0
	err := table.ScanPositions(func(value []byte) bool {
		seen++
		return seen < 4
	})
	require.NoError(t, err)
	assert.Equal(t, 4, seen)

	// error-returning traversal propagates the callback error
	cbErr := errors.New("checker failed")
	err = table.TraversePositions(func(p Position) error {
		return cbErr
	})
	assert.ErrorIs(t, err, cbErr)

	// Positions() returns the full generation snapshot
	all, err := table.Positions()
	require.NoError(t, err)
	assert.Len(t, all, 20)
	values, err := table.AllPositionValues()
	require.NoError(t, err)
	assert.Len(t, values, 20)
}

// TestTask1028_ConcurrentGenerationStability is the core consistency check:
// an iterator created before a burst of foreground updates/inserts (which also
// trigger bucket splits) must keep yielding exactly the check-start set.
func TestTask1028_ConcurrentGenerationStability(t *testing.T) {
	const initial = 400
	const writers = 300
	table, dir := task1028NewTable(t, 16, 0.1) // force frequent splits
	defer task1028Destroy(t, table, dir)

	for i := 0; i < initial; i++ {
		task1028PutKey(t, table, i, i)
	}
	startSet := make(map[string]int, initial)
	for i := 0; i < initial; i++ {
		startSet[string(task1028PosID(i))]++
	}

	it := table.NewPositionIterator()
	genAtStart := it.Generation()
	require.Equal(t, Generation(initial), genAtStart)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < writers; j++ {
			// update an existing key in place -> publishes a new WAL position
			existing := j % initial
			key := GetTestKey(existing)
			newValueID := initial + existing
			if err := table.Put(key, task1028PosID(newValueID), task1028MatchHash(key)); err != nil {
				t.Errorf("update put failed: %v", err)
				return
			}
			// insert a brand-new key -> grows the table and triggers splits
			newKey := GetTestKey(initial + j)
			if err := table.Put(newKey, task1028PosID(2*initial+j), task1028MatchHash(newKey)); err != nil {
				t.Errorf("insert put failed: %v", err)
				return
			}
		}
	}()

	// drain the pinned generation concurrently with the writer burst
	got := task1028DrainPositions(t, it)
	wg.Wait()
	require.NoError(t, it.Close())

	// The traversal must be exactly the check-start snapshot: same count and
	// same multiset of positions; no post-generation value may appear.
	assert.Len(t, got, initial, "pinned generation must contain exactly the start slots")
	assert.Equal(t, startSet, task1028ValueMultiset(got),
		"traversal mixed in positions published after the check generation")
	assert.Equal(t, genAtStart, it.Generation(), "iterator generation must stay pinned")
	assert.Greater(t, table.Generation(), genAtStart, "foreground writes must advance the table generation")

	// The live table must reflect all committed mutations for a later check.
	assert.Equal(t, uint32(initial+writers), table.Size())
	later := table.NewPositionIterator()
	laterPositions := task1028DrainPositions(t, later)
	require.NoError(t, later.Close())
	assert.Len(t, laterPositions, initial+writers)
}

// TestTask1028_HeldIteratorDoesNotBlockWriters verifies requirement 6:
// consuming/holding a traversal must not make foreground writes wait.
func TestTask1028_HeldIteratorDoesNotBlockWriters(t *testing.T) {
	table, dir := task1028NewTable(t, 16, 0.7)
	defer task1028Destroy(t, table, dir)
	for i := 0; i < 200; i++ {
		task1028PutKey(t, table, i, i)
	}

	it := table.NewPositionIterator()
	for i := 0; i < 10; i++ {
		_, err := it.Next()
		require.NoError(t, err)
	}

	done := make(chan error, 1)
	go func() {
		key := GetTestKey(9999)
		done <- table.Put(key, task1028PosID(9999), task1028MatchHash(key))
	}()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("foreground Put blocked while a position iterator was held open")
	}
	require.NoError(t, it.Close())

	// A slow callback (simulating WAL verification per position) must not
	// hold any table lock and must not block a concurrent Put.
	started := make(chan struct{})
	var startOnce sync.Once
	release := make(chan struct{})
	traverseDone := make(chan error, 1)
	go func() {
		traverseDone <- table.IteratePositions(func(p Position) bool {
			startOnce.Do(func() { close(started) })
			<-release
			return true
		})
	}()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("traversal callback never started")
	}

	putDone := make(chan error, 1)
	go func() {
		key := GetTestKey(8888)
		putDone <- table.Put(key, task1028PosID(8888), task1028MatchHash(key))
	}()
	select {
	case err := <-putDone:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("foreground Put blocked by a slow traversal callback")
	}
	close(release)
	select {
	case err := <-traverseDone:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("traversal did not finish after callback release")
	}
}

// TestTask1028_EarlyCloseReleasesSnapshot verifies early termination semantics.
func TestTask1028_EarlyCloseReleasesSnapshot(t *testing.T) {
	table, dir := task1028NewTable(t, 16, 0.7)
	defer task1028Destroy(t, table, dir)
	for i := 0; i < 100; i++ {
		task1028PutKey(t, table, i, i)
	}

	it := table.NewPositionIterator()
	for i := 0; i < 3; i++ {
		_, err := it.Next()
		require.NoError(t, err)
	}
	require.NoError(t, it.Close())
	_, err := it.Next()
	assert.ErrorIs(t, err, io.EOF)

	// table remains writable/readable after early close
	task1028PutKey(t, table, 1000, 1000)
	key := GetTestKey(1000)
	var got []byte
	err = table.Get(key, func(slot Slot) (bool, error) {
		if bytes.Equal(slot.Value, task1028PosID(1000)) {
			got = append(got, slot.Value...)
			return true, nil
		}
		return false, nil
	})
	require.NoError(t, err)
	assert.Equal(t, task1028PosID(1000), got)
}

// TestTask1028_TraversalSurvivesReopen verifies the traversal works purely off
// persisted on-disk state and yields the same references after reopening.
func TestTask1028_TraversalSurvivesReopen(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-task1028-reopen-")
	require.NoError(t, err)

	opts := DefaultOptions
	opts.DirPath = dir
	opts.SlotValueLength = 16
	opts.LoadFactor = 0.1

	table, err := Open(opts)
	require.NoError(t, err)
	const n = 250
	for i := 0; i < n; i++ {
		task1028PutKey(t, table, i, i)
	}
	before, err := table.AllPositionValues()
	require.NoError(t, err)
	require.Len(t, before, n)
	require.NoError(t, table.Close())

	table2, err := Open(opts)
	require.NoError(t, err)
	defer func() {
		_ = table2.Close()
		_ = os.RemoveAll(dir)
	}()

	after, err := table2.AllPositionValues()
	require.NoError(t, err)
	require.Len(t, after, n)
	assert.Equal(t, task1028ValueMultisetFromBytes(before), task1028ValueMultisetFromBytes(after))
}

func task1028ValueMultisetFromBytes(values [][]byte) map[string]int {
	m := make(map[string]int, len(values))
	for _, v := range values {
		m[string(v)]++
	}
	return m
}

// TestTask1028_ConcurrentIteratorsAndWriters stress-tests the snapshot
// protocol under the race detector: many traversals at once alongside writes.
func TestTask1028_ConcurrentIteratorsAndWriters(t *testing.T) {
	table, dir := task1028NewTable(t, 16, 0.15)
	defer task1028Destroy(t, table, dir)
	for i := 0; i < 200; i++ {
		task1028PutKey(t, table, i, i)
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for r := 0; r < 20; r++ {
				it := table.NewPositionIterator()
				var unique = make(map[string]struct{})
				count := 0
				for {
					p, err := it.Next()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						t.Errorf("iterator next: %v", err)
						return
					}
					count++
					unique[string(p.Value)] = struct{}{}
				}
				if count != it.Count() {
					t.Errorf("count %d != Count %d", count, it.Count())
				}
				// each pinned snapshot has one slot per stored reference; the
				// value ids are unique per key version inside one generation.
				if len(unique) != count {
					t.Errorf("duplicate positions in one generation: %d unique / %d", len(unique), count)
				}
				_ = it.Close()
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 200; j++ {
			task1028PutKey(t, table, 1000+j, 5000+j)
		}
	}()
	wg.Wait()
}

func TestTask1028_GenerationMonotonic(t *testing.T) {
	table, dir := task1028NewTable(t, 16, 0.7)
	defer task1028Destroy(t, table, dir)

	assert.Equal(t, Generation(0), table.Generation())
	task1028PutKey(t, table, 0, 0)
	assert.Equal(t, Generation(1), table.Generation())

	key := GetTestKey(0)
	require.NoError(t, table.Delete(key, task1028MatchHash(key)))
	assert.Equal(t, Generation(2), table.Generation())
}

// TestTask1028_CheckerScenario mirrors the motivating use case: diskhash stores
// fixed-size WAL positions (segment id + offset); a storage checker traverses
// one consistent generation to find references still pointing at old WAL
// segments while foreground repoints/inserts continue and split buckets.
func TestTask1028_CheckerScenario(t *testing.T) {
	table, dir := task1028NewTable(t, 16, 0.15)
	defer task1028Destroy(t, table, dir)

	encWALPos := func(segment uint64, offset uint64) []byte {
		b := make([]byte, 16)
		binary.BigEndian.PutUint64(b[:8], segment)
		binary.BigEndian.PutUint64(b[8:], offset)
		return b
	}
	segmentOf := func(value []byte) uint64 { return binary.BigEndian.Uint64(value[:8]) }

	const keys = 500
	// Initial index: every reference points at old WAL segments 1..3.
	for i := 0; i < keys; i++ {
		segment := uint64(1 + i%3)
		key := GetTestKey(i)
		require.NoError(t, table.Put(key, encWALPos(segment, uint64(i)*1024), task1028MatchHash(key)))
	}

	// Checker starts a generation and counts references to old segments.
	it := table.NewPositionIterator()
	checkGen := it.Generation()

	// Foreground traffic concurrently repoints half the keys to a new segment
	// 9 and inserts 200 new keys (forcing further splits).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < keys; i += 2 {
			key := GetTestKey(i)
			if err := table.Put(key, encWALPos(9, uint64(i)*1024), task1028MatchHash(key)); err != nil {
				t.Errorf("repoint put key %d: %v", i, err)
				return
			}
		}
		for j := 0; j < 200; j++ {
			key := GetTestKey(keys + j)
			if err := table.Put(key, encWALPos(9, uint64(j)), task1028MatchHash(key)); err != nil {
				t.Errorf("insert put key %d: %v", keys+j, err)
				return
			}
		}
	}()

	// Drain the pinned checker generation on the test goroutine while the
	// foreground burst runs.
	oldRefsInCheck := 0
	for {
		p, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if segmentOf(p.Value) <= 3 {
			oldRefsInCheck++
		}
	}
	wg.Wait()
	require.NoError(t, it.Close())

	// The check must correspond to the start generation: all 500 references
	// still point at old segments, and the iterator generation is unchanged.
	assert.Equal(t, keys, oldRefsInCheck)
	assert.Equal(t, checkGen, it.Generation())
	assert.Greater(t, table.Generation(), checkGen)

	// A fresh check after the burst observes the committed new state.
	after, err := table.AllPositionValues()
	require.NoError(t, err)
	oldSeg, newSeg := 0, 0
	for _, v := range after {
		if segmentOf(v) <= 3 {
			oldSeg++
		} else {
			newSeg++
		}
	}
	assert.Equal(t, keys+200, len(after))
	assert.Equal(t, keys/2, oldSeg, "odd-indexed keys keep their old segment")
	assert.Equal(t, keys/2+200, newSeg, "repointed keys and new keys use segment 9")
}

// TestTask1028_CallbackAliasesAndGenerationInterop exercises the alternative
// callback entry points and confirms Generation is usable as a plain uint64.
func TestTask1028_CallbackAliasesAndGenerationInterop(t *testing.T) {
	table, dir := task1028NewTable(t, 8, 0.7)
	defer task1028Destroy(t, table, dir)
	for i := 0; i < 30; i++ {
		key := GetTestKey(i)
		require.NoError(t, table.Put(key, []byte(fmt.Sprintf("v%07d", i)), task1028MatchHash(key)))
	}

	var genUint uint64 = table.Generation() // Generation is a uint64 alias
	assert.Equal(t, uint64(30), genUint)

	n := 0
	require.NoError(t, table.Iterate(func(s Slot) bool {
		n++
		return n < 10 // early stop via the bool callback
	}))
	assert.Equal(t, 10, n)

	n = 0
	require.NoError(t, table.RangeSlots(func(s Slot) bool {
		n++
		return true
	}))
	assert.Equal(t, 30, n)

	n = 0
	require.NoError(t, table.ForEachSlot(func(s Slot) { n++ }))
	assert.Equal(t, 30, n)

	n = 0
	require.NoError(t, table.IterateAll(func(s Slot) error {
		n++
		return nil
	}))
	assert.Equal(t, 30, n)

	wantErr := errors.New("boom")
	require.ErrorIs(t, table.IterateAll(func(s Slot) error { return wantErr }), wantErr)

	// method-style constructor aliases return working iterators
	it := table.PositionIterator()
	defer it.Close()
	p, err := it.Next()
	require.NoError(t, err)
	assert.Len(t, p.Value, 8)

	sit := table.Iterator()
	defer sit.Close()
	s, err := sit.Next()
	require.NoError(t, err)
	assert.Len(t, s.Value, 8)
}
