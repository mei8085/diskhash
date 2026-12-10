# diskhash
on-disk hash table index(mainly for WAL).

## When will you need it?
If you are using [WAL](https://github.com/rosedblabs/wal) to store your data,

> wal: https://github.com/rosedblabs/wal

you will get the positions to get the data from WAL, the common way to store the positions is to use an in-memory index(like rosedb).

But if you have a large amount of data, and it will take a lot of time to load the index into memory when you restart the system.

So, you can use diskhash to store the index on disk.

## Can be used as a general hash table index(without wal)?

yes, you can use it as an on-disk hash table index, but the restriction is that the value must be fixed size.
you can set the value size when you create the index, and once you set the value size, you can't change it.

But don't set the value size too large(1KB), the disk size maybe increase dramatically because of the write amplification.
**it is suitable for storing some metadata of your system.**

## Design Overview
The diskhash consists of two disk files: main and overflow.
The file format is as follows:
```
File Format:
+---------------+---------------+---------------+---------------+-----+----------------+
|    (unused)   |    bucket0    |    bucket1    |    bucket2    | ... |     bucketN    |
+---------------+---------------+---------------+---------------+-----+----------------+
```

A file is divided into multiple buckets, if the table reaches the load factor, a new bucket will be appended to the end of the file.
A bucket contains 31 slots, and an overflow offset which points to the overflow file buckets.
```
Bucket Format:
+-------------+-------------+-------------+-------------+-----+--------------+-----------------+
|   slot0     |   slot1     |   slot2     |   slot3     | ... |    slotN     | overflow_offset |
+-------------+-------------+-------------+-------------+-----+--------------+-----------------+
```

A slot contains a key hash value, and user-defined value.
```
Slot Format:
+-----------------------+--------------------------------+
|      key_hash(4B)     |          value(N Bytes)        |
+-----------------------+--------------------------------+
```

## Getting Started
```go
package main

import (
	"fmt"
	"github.com/rosedblabs/diskhash"
	"strings"
)

func main() {
	// open the table, specify the slot value length,
	// remember that you can't change it once you set it, and all values must be the same length.
	options := diskhash.DefaultOptions
	options.DirPath = "/tmp/diskhash-test"
	options.SlotValueLength = 10
	table, err := diskhash.Open(options)
	if err != nil {
		panic(err)
	}

	// don't forget to close the table!!!
	// some meta info will be saved when you close the table.
	defer func() {
		_ = table.Close()
	}()

	// put a key-value pair into the table.
	// the MatchKey function will be called when the key is matched.
	// When we store the data in the hash table, we only store the hash value of the key, and the raw value.
	// So when we get the data from hash table, even if the hash value of the key matches, that doesn't mean
	// the key matches because of hash collision.
	// So we need to provide a function to determine whether the key of the slot matches the stored key.
	err = table.Put([]byte("key1"), []byte(strings.Repeat("v", 10)), func(slot diskhash.Slot) (bool, error) {
		return true, nil
	})
	if err != nil {
		panic(err)
	}

	err = table.Get([]byte("key1"), func(slot diskhash.Slot) (bool, error) {
		fmt.Println("val =", string(slot.Value))
		return true, nil
	})
	if err != nil {
		panic(err)
	}

	err = table.Delete([]byte("key1"), func(slot diskhash.Slot) (bool, error) {
		return true, nil
	})
	if err != nil {
		panic(err)
	}
}
```

## Traversing all WAL references (storage checker)

`Put/Get/Delete` only address a slot by a known key. A storage checker that
needs *all* WAL positions referenced by the index — for example to find
entries still pointing at old log segments — can use the read-only consistent
traversal instead of supplying a key list:

```go
// Start a check. The iterator is pinned to the table generation at this
// moment: every valid slot is visited exactly once, including slots in
// overflow buckets.
it := table.NewPositionIterator()
defer it.Close() // release the snapshot early if the check is abandoned

for {
	pos, err := it.Next()
	if err == io.EOF {
		break
	}
	if err != nil {
		panic(err)
	}
	// pos.Value is the fixed-size WAL reference (an independent copy);
	// pos.Hash is the key hash; pos.BucketOffset/pos.SlotIndex locate the
	// slot on disk and pos.Overflow says which file holds its bucket.
	checkWALPosition(pos.Value)
}
```

Consistency and concurrency guarantees:

- The snapshot of the whole bucket graph is acquired atomically at check start
  under the table's read lock, so foreground `Put`/`Delete` and bucket
  splits cannot interleave with the snapshot.
- The iterator is pinned to one **check generation**. Updates and splits that
  happen while the checker is running advance the table's current generation
  (see `table.Generation()` and `it.Generation()`) but never change the
  positions this iterator yields — positions published after the check start
  are not mixed in.
- Consuming the iterator (and user callbacks such as per-position WAL checks)
  runs against the private snapshot without holding the table lock, so other
  reads and writes are not blocked for the duration of the check.
- `Close` (or draining to `io.EOF`) releases the snapshot; early termination
  frees resources immediately.

Convenience forms are also available:

```go
// callback style, early stop by returning false
_ = table.IteratePositions(func(p diskhash.Position) bool {
	return checkWALPosition(p.Value) // return false to stop
})

// raw values only
_ = table.ScanPositions(func(value []byte) bool { return true })

// slot-level traversal (diskhash.Slot)
_ = table.IterateSlots(func(s diskhash.Slot) (bool, error) {
	return true, nil // true = continue
})

// collect the whole generation as a slice
positions, err := table.Positions()
```

