package diskhash

import (
	"fmt"
	"log"
)

// RecoveryInfo describes corruption detected while opening a table and the
// recovery actions taken. A zero value means the on-disk structures were
// consistent.
type RecoveryInfo struct {
	// CorruptionDetected is true if any damaged chain, invalid free-bucket
	// entry or key-count mismatch was found.
	CorruptionDetected bool

	// RepairedLinks is the number of chain links that pointed at a missing,
	// truncated or cyclic bucket and were terminated at the last readable
	// bucket (the repair is persisted to disk).
	RepairedLinks int

	// DroppedFreeBuckets is the number of metadata free-list entries that
	// pointed outside the readable overflow file and were discarded.
	DroppedFreeBuckets int

	// KeysBefore is the NumKeys value stored in the metadata before recovery.
	KeysBefore uint32

	// KeysAfter is the number of non-empty slots actually reachable through
	// the repaired chains; it becomes Table.Size().
	KeysAfter uint32

	// Details contains a human-readable description of every repair.
	Details []string
}

// recoverOnOpen validates and repairs the bucket chains immediately after the
// files are opened.
//
// The corruption scenario it handles is a truncated/corrupt tail of the
// overflow file: a chain's nextOffset may then point at a bucket that is
// missing or only partially present. The old code mistook the resulting
// ReadAt EOF for a clean end of chain, so reads silently lost the keys stored
// in the cut-away tail while every write routed to such a chain failed
// permanently.
//
// Recovery walks every primary bucket and its overflow chain using strict
// full-bucket reads. At the first broken link it persists a chain termination
// on the last readable bucket, counts exactly the slots that remain readable,
// rewrites NumKeys to that count and removes free-list entries that reference
// absent buckets. Damage to the primary file or metadata is unrecoverable and
// is returned as an error so Open reports it explicitly.
func (t *Table) recoverOnOpen() error {
	info := RecoveryInfo{KeysBefore: t.meta.NumKeys}
	bs := int64(t.meta.BucketSize)

	expectedBucketSize := slotsPerBucket*(hashLen+int(t.meta.SlotValueLength)) + nextOffLen
	if int(t.meta.BucketSize) != expectedBucketSize {
		return fmt.Errorf("invalid metadata: BucketSize=%d but SlotValueLength=%d implies %d",
			t.meta.BucketSize, t.meta.SlotValueLength, expectedBucketSize)
	}

	// A tail truncation can leave the overflow file at a length that is not
	// a multiple of the bucket size, with a partially cut bucket at the end.
	// Align the file down to the bucket grid and keep the dummy header region
	// (the first BucketSize is unused). The discarded partial tail belongs to
	// a chain that the scan below terminates at its last readable bucket, so
	// no readable data is lost. This also guarantees that buckets allocated
	// while continuing writes land on canonical aligned offsets instead of
	// arbitrary truncation lengths (which would be rejected on the next open).
	rawOvSize := t.overflowFile.Size()
	ovSize := (rawOvSize / bs) * bs
	if ovSize < bs {
		ovSize = bs
	}
	if ovSize != rawOvSize {
		if err := t.overflowFile.Truncate(ovSize); err != nil {
			return fmt.Errorf("normalize overflow file size from %d to %d: %w", rawOvSize, ovSize, err)
		}
		info.CorruptionDetected = true
		info.Details = append(info.Details, fmt.Sprintf(
			"normalize overflow file size from %d to aligned bucket boundary %d", rawOvSize, ovSize))
	}

	// The free-bucket list stores overflow-file offsets. Entries past the
	// (possibly truncated) end of the file must not be reused: writing a
	// bucket at such an offset and then growing the file from the cached end
	// could shrink away the reused bucket.
	var validFreeBuckets []int64
	for _, off := range t.meta.FreeBuckets {
		if off >= bs && off%bs == 0 && off+bs <= ovSize {
			validFreeBuckets = append(validFreeBuckets, off)
			continue
		}
		info.CorruptionDetected = true
		info.DroppedFreeBuckets++
		info.Details = append(info.Details, fmt.Sprintf(
			"discard free overflow bucket offset %d outside overflow file (size %d)", off, ovSize))
	}
	t.meta.FreeBuckets = validFreeBuckets

	var recoveredKeys uint32

	countSlots := func(b *bucket) uint32 {
		var n uint32
		for i := 0; i < slotsPerBucket; i++ {
			if b.slots[i].Hash != 0 {
				n++
			}
		}
		return n
	}

	// Walk every primary bucket in the current linear-hashing address space.
	for bucketIndex := uint32(0); bucketIndex < t.meta.NumBuckets; bucketIndex++ {
		primaryOffset := t.bucketOffset(bucketIndex)
		primary, err := readBucketAt(t.primaryFile, primaryOffset, t.meta.BucketSize, t.meta.SlotValueLength)
		if err != nil {
			// The primary file is not part of the overflow-tail damage
			// scenario; failing loudly is safer than silently rebuilding a
			// partial index.
			return fmt.Errorf("primary bucket %d at offset %d unreadable: %w",
				bucketIndex, primaryOffset, err)
		}
		recoveredKeys += countSlots(primary)

		// Walk the overflow chain linked from this primary bucket.
		curOffset := primary.nextOffset
		prev := primary
		seenOverflow := make(map[int64]struct{})

		for curOffset != 0 {
			if _, cyclic := seenOverflow[curOffset]; cyclic {
				if err := t.terminateChainLink(prev, &info, fmt.Sprintf(
					"cycle detected at overflow offset %d (primary bucket %d)", curOffset, bucketIndex)); err != nil {
					return err
				}
				break
			}
			seenOverflow[curOffset] = struct{}{}

			if curOffset < bs || curOffset+bs > ovSize {
				if err := t.terminateChainLink(prev, &info, fmt.Sprintf(
					"dangling overflow link at offset %d from bucket offset %d (primary bucket %d, overflow size %d)",
					curOffset, prev.offset, bucketIndex, ovSize)); err != nil {
					return err
				}
				break
			}

			overflowBucket, err := readBucketAt(t.overflowFile, curOffset,
				t.meta.BucketSize, t.meta.SlotValueLength)
			if err != nil {
				if err := t.terminateChainLink(prev, &info, fmt.Sprintf(
					"unreadable overflow bucket at offset %d from bucket offset %d (primary bucket %d): %v",
					curOffset, prev.offset, bucketIndex, err)); err != nil {
					return err
				}
				break
			}

			recoveredKeys += countSlots(overflowBucket)
			prev = overflowBucket
			curOffset = overflowBucket.nextOffset
		}
	}

	info.KeysAfter = recoveredKeys
	if recoveredKeys != t.meta.NumKeys {
		info.CorruptionDetected = true
	}
	t.meta.NumKeys = recoveredKeys
	t.recovery = info

	if info.CorruptionDetected {
		// Persist the reconciled statistics and free list. The chain
		// termination writes themselves were already flushed via WriteAt.
		if err := t.writeMeta(); err != nil {
			return fmt.Errorf("persist recovered metadata: %w", err)
		}
		log.Printf("diskhash: recovered corrupted overflow chain in %s: repaired %d link(s), "+
			"dropped %d invalid free bucket(s), key count reconciled %d -> %d (%d detail(s))",
			t.options.DirPath, info.RepairedLinks, info.DroppedFreeBuckets,
			info.KeysBefore, info.KeysAfter, len(info.Details))
	}

	return nil
}

// terminateChainLink persists nextOffset=0 on the last readable bucket so the
// repaired chain ends cleanly and all subsequent walks and writes use the
// recovered topology.
func (t *Table) terminateChainLink(prev *bucket, info *RecoveryInfo, reason string) error {
	if prev.nextOffset != 0 {
		prev.nextOffset = 0
		if err := prev.write(); err != nil {
			return fmt.Errorf("persist repaired chain end at offset %d: %w", prev.offset, err)
		}
	}
	info.CorruptionDetected = true
	info.RepairedLinks++
	info.Details = append(info.Details, reason)
	return nil
}
