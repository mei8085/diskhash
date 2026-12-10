package diskhash

import (
	"errors"
	"io"
)

// Generation is the monotonic token that identifies a fixed, consistent view
// (a "check generation") of the hash table. It is an alias of uint64 so callers
// can compare or store it as a plain integer.
//
// Every successfully committed foreground mutation (Put/Delete, including the
// bucket splits triggered by Put) advances the table's current generation.
// A traversal started by the storage checker is pinned to the generation that
// was current when the check began: positions published by later updates or
// splits are never mixed into the traversal result, and the generation token
// returned by an iterator stays unchanged for its whole lifetime.
type Generation = uint64

// Position is one WAL reference stored in a valid slot of the index.
//
// The Value field is the fixed-size raw slot value. In the WAL use case it
// encodes the location of the record in the write-ahead log; diskhash itself
// is agnostic to the encoding. Every Position owns a private copy of Value,
// so it remains valid after the iterator advances, is closed, or the table
// is closed.
type Position struct {
	// Hash is the murmur3 key hash stored in the slot (Slot.Hash).
	Hash uint32

	// Value is the raw fixed-size slot value, i.e. the WAL reference.
	Value []byte

	// BucketOffset is the file offset of the bucket that contains the slot.
	BucketOffset int64

	// SlotIndex is the index of the slot inside its bucket (0..slotsPerBucket-1).
	SlotIndex int

	// Overflow reports whether the containing bucket lives in the overflow
	// file (HASH.OVERFLOW); otherwise it lives in the primary file.
	Overflow bool
}

// PositionIterator is a read-only, pull-based traversal of every valid
// slot's WAL reference belonging to one check generation.
//
// Guarantees:
//
//   - Every valid slot reachable from the primary buckets is yielded exactly
//     once, including slots in overflow buckets. Free/orphaned buckets of
//     finished splits are not part of the live graph and are not visited.
//   - The traversal is pinned to the table state at check start. Foreground
//     Put/Delete operations and bucket splits running concurrently only
//     advance the table's current generation; they do not change the sequence
//     returned by this iterator.
//   - Consuming the iterator never holds the table lock, so foreground reads
//     and writes are not blocked while the checker processes positions.
//   - Close releases the snapshot immediately; it is safe to call before the
//     iterator is exhausted and is idempotent.
//
// A PositionIterator is not safe for concurrent use by multiple goroutines;
// start one iterator per check.
type PositionIterator struct {
	table      *Table
	generation Generation
	positions  []Position
	cursor     int
	closed     bool

	// err holds a snapshot acquisition error (e.g. a disk read failure) that
	// is reported by the first Next call. The constructor stays infallible to
	// match the lazy-iterator style of the package.
	err error
}

// NewPositionIterator starts a new storage check and returns an iterator
// pinned to the table state at check start.
//
// The consistent snapshot of all WAL references is acquired atomically with
// respect to foreground mutations: the full bucket graph is walked while the
// table read lock is held, so Put/Delete/split critical sections cannot
// interleave with the snapshot. After construction the iterator serves its
// private snapshot without holding any lock; concurrent foreground operations
// therefore proceed independently of how slowly the caller consumes it.
//
// If the snapshot cannot be read from disk, the returned iterator reports the
// error from Next.
func (t *Table) NewPositionIterator() *PositionIterator {
	it := &PositionIterator{table: t}
	positions, generation, err := t.collectPositions()
	if err != nil {
		it.err = err
		return it
	}
	it.positions = positions
	it.generation = generation
	return it
}

// PositionIterator is the method-style alias of NewPositionIterator, provided
// for callers that prefer `table.PositionIterator()`.
func (t *Table) PositionIterator() *PositionIterator {
	return t.NewPositionIterator()
}

// Generation returns the check generation this iterator is pinned to.
// The value never changes for the lifetime of the iterator, even when
// concurrent foreground updates advance the table's current generation.
func (it *PositionIterator) Generation() Generation {
	return it.generation
}

// Count returns the number of valid WAL references in the pinned generation.
// It is the total number of records that Next will yield (unless a snapshot
// error occurred).
func (it *PositionIterator) Count() int {
	return len(it.positions)
}

// Next returns the next WAL reference in the pinned generation.
//
// It returns io.EOF once every valid slot of the generation has been visited,
// and also after Close. Any snapshot read error is returned on the first call.
// The returned *Position is owned by the caller; its Value slice is an
// independent copy.
func (it *PositionIterator) Next() (*Position, error) {
	if it.err != nil {
		return nil, it.err
	}
	if it.closed || it.cursor >= len(it.positions) {
		return nil, io.EOF
	}

	p := it.positions[it.cursor]
	it.cursor++
	// Return a caller-owned copy of the struct. The Value byte slice was
	// already copied independently for every slot during snapshot collection,
	// so the result stays valid after Close releases the snapshot backing.
	pos := p
	return &pos, nil
}

// NextPosition is the boolean-style variant of Next: it returns the next
// position and true, or the zero Position and false at the end/after Close.
func (it *PositionIterator) NextPosition() (Position, bool) {
	p, err := it.Next()
	if err != nil {
		return Position{}, false
	}
	return *p, true
}

// Close terminates the traversal early and releases the snapshot resources
// held by the iterator. It is idempotent and never returns an error.
//
// After Close, Next returns io.EOF. Closing the iterator does not close the
// underlying Table files.
func (it *PositionIterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	it.positions = nil
	it.cursor = 0
	return nil
}

// SlotIterator traverses every valid slot of one check generation as Slot
// values. It is the slot-level counterpart of PositionIterator and shares the
// same consistent generation snapshot and once-only guarantee.
//
// Like PositionIterator, it is single-goroutine use and must be closed (or
// drained to io.EOF) to release the snapshot.
type SlotIterator struct {
	positions *PositionIterator
}

// NewSlotIterator starts a consistent full-table slot traversal pinned to the
// current check generation.
func (t *Table) NewSlotIterator() *SlotIterator {
	return &SlotIterator{positions: t.NewPositionIterator()}
}

// Next returns the next valid slot in the pinned generation, or io.EOF when
// all slots have been visited. The returned Slot.Value is an independent copy.
func (it *SlotIterator) Next() (*Slot, error) {
	p, err := it.positions.Next()
	if err != nil {
		return nil, err
	}
	return &Slot{Hash: p.Hash, Value: p.Value}, nil
}

// NextSlot is the boolean-style variant of Next.
func (it *SlotIterator) NextSlot() (Slot, bool) {
	s, err := it.Next()
	if err != nil {
		return Slot{}, false
	}
	return *s, true
}

// Generation returns the check generation this slot iterator is pinned to.
func (it *SlotIterator) Generation() Generation {
	return it.positions.Generation()
}

// Close releases the snapshot held by the slot iterator. It is idempotent.
func (it *SlotIterator) Close() error {
	return it.positions.Close()
}

// Iterator is the generic full-table slot iterator. It is an alias of
// SlotIterator so that callers can use either name.
type Iterator = SlotIterator

// NewIterator starts a consistent traversal of all valid slots in the table,
// pinned to the current check generation.
func (t *Table) NewIterator() *Iterator {
	return t.NewSlotIterator()
}

// Iterator is the method-style alias of NewIterator.
func (t *Table) Iterator() *Iterator {
	return t.NewIterator()
}

// Generation returns the table's current check generation.
//
// The value is monotonic and advances after each successfully committed
// Put/Delete. An iterator created before a concurrent update keeps its own
// Generation value and its pinned snapshot.
func (t *Table) Generation() Generation {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return Generation(t.generation)
}

// collectPositions builds the immutable snapshot of all live WAL references at
// the current generation. The table read lock is held for the whole walk so
// that no foreground mutation (which takes the write lock) can observe or
// interleave with a partially rewritten bucket graph.
//
// The walk visits every primary bucket index [0, meta.NumBuckets) and follows
// each bucket's overflow chain. This is exactly the live hash-table graph:
// every valid slot belongs to one primary bucket or to exactly one overflow
// chain reachable from a primary bucket, hence each valid slot is collected
// once. Buckets on the meta.FreeBuckets list are orphaned storage from
// completed splits and are intentionally not traversed.
func (t *Table) collectPositions() ([]Position, Generation, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	generation := Generation(t.generation)
	numBuckets := t.meta.NumBuckets

	// NumKeys is the maintained count of live keys; it is a good capacity hint
	// for the number of valid slots (the two can differ only when callers use
	// MatchKey incorrectly, which is irrelevant to correctness).
	positions := make([]Position, 0, t.meta.NumKeys)

	for bucketIndex := uint32(0); bucketIndex < numBuckets; bucketIndex++ {
		bi := t.newBucketIterator(bucketIndex)
		for {
			b, err := bi.next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, generation, err
			}

			for slotIndex := 0; slotIndex < slotsPerBucket; slotIndex++ {
				hash := b.slots[slotIndex].Hash
				if hash == 0 {
					// Empty slot. Non-empty slots are kept contiguous by the
					// insert/remove paths, but scanning all 31 positions keeps
					// the traversal robust regardless of write history.
					continue
				}

				// b.slots[i].Value aliases the freshly read bucket buffer; copy
				// it so the snapshot outlives that buffer and any later write.
				value := make([]byte, len(b.slots[slotIndex].Value))
				copy(value, b.slots[slotIndex].Value)

				positions = append(positions, Position{
					Hash:         hash,
					Value:        value,
					BucketOffset: b.offset,
					SlotIndex:    slotIndex,
					Overflow:     b.file == t.overflowFile,
				})
			}
		}
	}

	return positions, generation, nil
}

// IteratePositions is a convenience callback over a consistent check
// generation. fn is invoked once per valid WAL reference, in traversal order.
// Returning false from fn stops the traversal early; the iterator and its
// snapshot are released via Close in all cases.
//
// The callback runs against the private snapshot with no table lock held, so
// slow processing (e.g. checking each position against WAL segments) does not
// block foreground reads and writes.
func (t *Table) IteratePositions(fn func(Position) bool) error {
	it := t.NewPositionIterator()
	defer func() { _ = it.Close() }()

	for {
		p, err := it.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if !fn(*p) {
			return nil
		}
	}
}

// TraversePositions is the error-returning callback variant of
// IteratePositions. Traversal stops and the error is returned when fn returns
// a non-nil error.
func (t *Table) TraversePositions(fn func(Position) error) error {
	it := t.NewPositionIterator()
	defer func() { _ = it.Close() }()

	for {
		p, err := it.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(*p); err != nil {
			return err
		}
	}
}

// ScanPositions visits every WAL reference value (the raw fixed-size slot
// value) of one consistent check generation. fn receives each copied value
// and returns false to stop early.
func (t *Table) ScanPositions(fn func(value []byte) bool) error {
	return t.IteratePositions(func(p Position) bool {
		return fn(p.Value)
	})
}

// RangePositions is the Range-style alias of IteratePositions: fn is called
// for every position and returning false stops the traversal early.
func (t *Table) RangePositions(fn func(Position) bool) error {
	return t.IteratePositions(fn)
}

// RangeSlots visits every valid slot of one consistent check generation. fn
// receives a copied Slot and returns false to stop early. Any snapshot or
// disk error is returned.
func (t *Table) RangeSlots(fn func(Slot) bool) error {
	return t.IterateSlots(func(s Slot) (bool, error) {
		return fn(s), nil
	})
}

// Iterate traverses every valid slot of one consistent check generation and
// calls fn for each copied Slot. Returning false from fn stops the traversal
// early. Any snapshot or disk error is returned.
func (t *Table) Iterate(fn func(Slot) bool) error {
	return t.RangeSlots(fn)
}

// IterateAll visits every valid slot of one consistent check generation and
// calls fn for each copied Slot. Traversal stops and the error is returned
// when fn returns a non-nil error.
func (t *Table) IterateAll(fn func(Slot) error) error {
	return t.IterateSlots(func(s Slot) (bool, error) {
		return true, fn(s)
	})
}

// ForEachSlot visits every valid slot of one consistent check generation and
// cannot be stopped early by the callback. Any snapshot or disk error is
// returned.
func (t *Table) ForEachSlot(fn func(Slot)) error {
	return t.IterateSlots(func(s Slot) (bool, error) {
		fn(s)
		return true, nil
	})
}

// IterateSlots visits every valid slot of one consistent check generation.
// The callback receives a copied Slot; its boolean result means "continue"
// (true keeps traversing, false stops early), and a non-nil error stops the
// traversal and is returned to the caller.
func (t *Table) IterateSlots(fn func(Slot) (bool, error)) error {
	it := t.NewSlotIterator()
	defer func() { _ = it.Close() }()

	for {
		s, err := it.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		cont, err := fn(*s)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
}

// Positions returns all WAL references of a single consistent generation as a
// slice. This is the "give me every reference at check start" entry point for
// a checker that prefers to collect the snapshot itself.
func (t *Table) Positions() ([]Position, error) {
	it := t.NewPositionIterator()
	defer func() { _ = it.Close() }()

	if it.err != nil {
		return nil, it.err
	}

	out := make([]Position, 0, it.Count())
	for {
		p, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		out = append(out, *p)
	}
	return out, nil
}

// AllPositionValues returns the raw WAL reference values of one consistent
// generation, in traversal order. Each returned byte slice is an independent
// copy.
func (t *Table) AllPositionValues() ([][]byte, error) {
	positions, err := t.Positions()
	if err != nil {
		return nil, err
	}
	values := make([][]byte, len(positions))
	for i := range positions {
		values[i] = positions[i].Value
	}
	return values, nil
}
