package diskhash

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/rosedblabs/diskhash/fs"
)

// ErrCorruptedChain is returned when a bucket chain references a bucket that
// is missing, truncated, unreadable, or links back into a cycle.
var ErrCorruptedChain = errors.New("diskhash: corrupted bucket chain")

// bucket is the basic unit of a file in diskhash.
// each file contains 31 slots at most.
type bucket struct {
	slots      [slotsPerBucket]Slot // 31 slots now
	offset     int64                // the offset of the bucket in the file
	nextOffset int64                // the offset of the next overflow bucket
	file       fs.File              // the file that contains the bucket
	bucketSize uint32
}

// bucketIterator is used to iterate all buckets in hash table.
type bucketIterator struct {
	currentFile  fs.File
	overflowFile fs.File
	offset       int64

	slotValueLen uint32
	bucketSize   uint32

	// visited tracks overflow-file offsets already walked, so a corrupted
	// nextOffset that forms a cycle can never make the walk loop forever.
	// Primary and overflow offsets live in different files, so only
	// overflow offsets are tracked here.
	visited map[int64]struct{}
}

// Slot is the basic unit of a bucket.
// each slot contains a key hash and a value.
type Slot struct {
	Hash  uint32 // the hash of the key
	Value []byte // raw value
}

type slotWriter struct {
	currentBucket    *bucket
	currentSlotIndex int
	prevBuckets      []*bucket
	overwrite        bool
}

func (t *Table) bucketOffset(bucketIndex uint32) int64 {
	return int64((bucketIndex + 1) * t.meta.BucketSize)
}

func (t *Table) newBucketIterator(startBucket uint32) *bucketIterator {
	return &bucketIterator{
		currentFile:  t.primaryFile,
		overflowFile: t.overflowFile,
		offset:       t.bucketOffset(startBucket),
		slotValueLen: t.options.SlotValueLength,
		bucketSize:   t.meta.BucketSize,
		visited:      make(map[int64]struct{}),
	}
}

func (bi *bucketIterator) next() (*bucket, error) {
	// we skip the first bucket size in both primary and overflow file,
	// so the bucket offset will never be 0.
	if bi.offset == 0 {
		return nil, io.EOF
	}

	// The first read is the primary bucket; every later read follows an
	// overflow link in the overflow file. Guard overflow chains against
	// cycles caused by corruption.
	if bi.currentFile == bi.overflowFile {
		if _, ok := bi.visited[bi.offset]; ok {
			return nil, fmt.Errorf("%w: cycle at overflow offset %d", ErrCorruptedChain, bi.offset)
		}
		bi.visited[bi.offset] = struct{}{}
	}

	// read the bucket and get all slots in it
	bucket, err := bi.readBucket()
	if err != nil {
		return nil, err
	}

	// move to next overflow bucket
	bi.offset = bucket.nextOffset
	bi.currentFile = bi.overflowFile
	return bucket, nil
}

// readBucket reads a bucket from the current file.
func (bi *bucketIterator) readBucket() (*bucket, error) {
	return readBucketAt(bi.currentFile, bi.offset, bi.bucketSize, bi.slotValueLen)
}

// readBucketAt reads one full bucket at offset from f and parses its slots.
// A short or failed read means the linked bucket is missing or truncated and
// is reported as ErrCorruptedChain rather than being mistaken for a clean
// end of chain.
func readBucketAt(f0 fs.File, offset int64, bucketSize, slotValueLen uint32) (*bucket, error) {
	size := int(bucketSize)
	bucketBuf := make([]byte, size)
	n, err := f0.ReadAt(bucketBuf, offset)
	if err != nil {
		return nil, fmt.Errorf("%w: read bucket at offset %d: %v", ErrCorruptedChain, offset, err)
	}
	if n != size {
		return nil, fmt.Errorf("%w: short read at offset %d: got %d bytes, want %d",
			ErrCorruptedChain, offset, n, size)
	}
	return parseBucket(bucketBuf, f0, offset, bucketSize, slotValueLen), nil
}

// parseBucket parses the fixed-size slot layout and the trailing next-offset.
func parseBucket(bucketBuf []byte, f0 fs.File, offset int64, bucketSize, slotValueLen uint32) *bucket {
	b := &bucket{file: f0, offset: offset, bucketSize: bucketSize}
	stride := hashLen + int(slotValueLen)

	// parse and get slots in the bucket
	for i := 0; i < slotsPerBucket; i++ {
		base := i * stride
		b.slots[i].Hash = binary.LittleEndian.Uint32(bucketBuf[base : base+hashLen])
		if b.slots[i].Hash != 0 {
			b.slots[i].Value = bucketBuf[base+hashLen : base+stride]
		}
	}

	// the last 8 bytes is the offset of next overflow bucket
	nextBase := slotsPerBucket * stride
	b.nextOffset = int64(binary.LittleEndian.Uint64(bucketBuf[nextBase : nextBase+nextOffLen]))

	return b
}

func (sw *slotWriter) insertSlot(sl Slot, t *Table) error {
	// if we exceed the slotsPerBucket, we need to create a new overflow bucket
	// and link it to the current bucket
	if sw.currentSlotIndex == slotsPerBucket {
		nextBucket, err := t.createOverflowBucket()
		if err != nil {
			return err
		}
		sw.currentBucket.nextOffset = nextBucket.offset
		sw.prevBuckets = append(sw.prevBuckets, sw.currentBucket)
		sw.currentBucket = nextBucket
		sw.currentSlotIndex = 0
	}

	sw.currentBucket.slots[sw.currentSlotIndex] = sl
	sw.currentSlotIndex++
	return nil
}

func (sw *slotWriter) writeSlots() error {
	for i := len(sw.prevBuckets) - 1; i >= 0; i-- {
		if err := sw.prevBuckets[i].write(); err != nil {
			return err
		}
	}
	return sw.currentBucket.write()
}

// write all slots in the bucket to the file.
func (b *bucket) write() error {
	buf := make([]byte, b.bucketSize)
	// Every slot occupies the same fixed stride (hash + fixed-size value).
	slotSize := int(b.bucketSize-nextOffLen) / slotsPerBucket
	// write all slots to the buffer at their canonical positions
	for i := 0; i < slotsPerBucket; i++ {
		slot := b.slots[i]
		base := i * slotSize

		binary.LittleEndian.PutUint32(buf[base:base+hashLen], slot.Hash)
		copy(buf[base+hashLen:base+slotSize], slot.Value)
	}

	// write the offset of next overflow bucket
	binary.LittleEndian.PutUint64(buf[len(buf)-nextOffLen:], uint64(b.nextOffset))

	_, err := b.file.WriteAt(buf, b.offset)
	return err
}

// remove a slot from the bucket, and move all slots after it forward
// to fill the empty slot.
func (b *bucket) removeSlot(slotIndex int) {
	i := slotIndex
	for ; i < slotsPerBucket-1; i++ {
		b.slots[i] = b.slots[i+1]
	}
	b.slots[i] = Slot{}
}
