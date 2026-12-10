package diskhash

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func destroyTable(t *Table) {
	_ = t.Close()
	_ = os.RemoveAll(t.options.DirPath)
}

func GetTestKey(i int) []byte {
	return []byte(fmt.Sprintf("diskhash-test-key-%09d", i))
}

func TestOpen(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-test-open")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 10
	table, err := Open(options)
	assert.Nil(t, err)
	defer destroyTable(table)

	err = table.Close()
	assert.Nil(t, err)
}

func TestTable_Put(t *testing.T) {
	t.Run("16B-1000000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, false, false, false)
	})
	t.Run("20B-100000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, false, false, false)
	})
	t.Run("1K-50000", func(t *testing.T) {
		testTableBaisc(t, 1024, 50000, false, false, false)
	})
	t.Run("4K-50000", func(t *testing.T) {
		testTableBaisc(t, 4*1024, 50000, false, false, false)
	})
}

func TestTable_Get(t *testing.T) {
	t.Run("16B-1000000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, true, false, false)
	})
	t.Run("20B-1000000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, true, false, false)
	})
	t.Run("1K-50000", func(t *testing.T) {
		testTableBaisc(t, 1024, 50000, true, false, false)
	})
	t.Run("4K-50000", func(t *testing.T) {
		testTableBaisc(t, 4*1024, 50000, true, false, false)
	})
}

func TestTable_Delete(t *testing.T) {
	t.Run("16B-1000000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, false, true, false)
	})
	t.Run("20B-1000000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, false, true, false)
	})
	t.Run("1K-50000", func(t *testing.T) {
		testTableBaisc(t, 1024, 50000, false, true, false)
	})
	t.Run("4K-50000", func(t *testing.T) {
		testTableBaisc(t, 4*1024, 50000, false, true, false)
	})
}

func TestTable_Update(t *testing.T) {
	t.Run("16B-1000000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, false, false, true)
	})
	t.Run("20B-1000000", func(t *testing.T) {
		testTableBaisc(t, 16, 1000000, false, false, true)
	})
	t.Run("1K-50000", func(t *testing.T) {
		testTableBaisc(t, 1024, 50000, false, false, true)
	})
	t.Run("4K-50000", func(t *testing.T) {
		testTableBaisc(t, 4*1024, 50000, false, false, true)
	})
}

func testTableBaisc(t *testing.T, valueLen uint32, count int, needGet, needDelete, needUpdate bool) {
	dir, err := os.MkdirTemp("", "diskhash-test")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = valueLen
	table, err := Open(options)
	assert.Nil(t, err)
	defer destroyTable(table)

	value := []byte(strings.Repeat("D", int(valueLen)))
	for i := 0; i < count; i++ {
		key := GetTestKey(i)
		err = table.Put(key, value, func(slot Slot) (bool, error) {
			return false, nil
		})
		assert.Nil(t, err)
	}

	getValue := func(target []byte) {
		for i := 0; i < count; i++ {
			key := GetTestKey(i)
			var res []byte
			matchKey := func(slot Slot) (bool, error) {
				if getKeyHash(key) == slot.Hash {
					res = make([]byte, len(slot.Value))
					copy(res, slot.Value)
					return true, nil
				}
				return false, nil
			}
			err := table.Get(key, matchKey)
			assert.Equal(t, target, res)
			assert.Nil(t, err)
		}
	}

	if needGet {
		getValue(value)
	}

	if needDelete {
		assert.Equal(t, uint32(count), table.Size())
		for i := 0; i < count; i++ {
			key := GetTestKey(i)
			matchKey := func(slot Slot) (bool, error) {
				if getKeyHash(key) == slot.Hash {
					return true, nil
				}
				return false, nil
			}
			err := table.Delete(key, matchKey)
			assert.Nil(t, err)
		}
		assert.Equal(t, uint32(0), table.Size())
		getValue(nil)
	}

	if needUpdate {
		assert.Equal(t, uint32(count), table.Size())
		newValue := []byte(strings.Repeat("H", int(valueLen)))
		for i := 0; i < count; i++ {
			key := GetTestKey(i)
			matchKey := func(slot Slot) (bool, error) {
				if getKeyHash(key) == slot.Hash {
					return true, nil
				}
				return false, nil
			}
			err := table.Put(key, newValue, matchKey)
			assert.Nil(t, err)
		}
		getValue(newValue)
		assert.Equal(t, uint32(count), table.Size())
	}
}

func TestTableCRUD(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-test-crud")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 32
	table, err := Open(options)
	assert.Nil(t, err)
	defer destroyTable(table)

	for i := 0; i < 100; i++ {
		var cur []byte

		getFunc := func(slot Slot) (bool, error) {
			cur = slot.Value
			return false, nil
		}
		updateFunc := func(slot Slot) (bool, error) {
			return false, nil
		}

		key := GetTestKey(i)
		value := []byte(strings.Repeat("D", 32))

		// put
		err = table.Put(key, value, updateFunc)
		assert.Nil(t, err)

		// get
		err = table.Get(key, getFunc)
		assert.Nil(t, err)
		assert.Equal(t, value, cur)

		// put different value
		value = []byte(strings.Repeat("A", 32))
		err = table.Put(key, value, updateFunc)
		assert.Nil(t, err)

		// get after put different value
		err = table.Get(key, getFunc)
		assert.Nil(t, err)
		assert.Equal(t, value, cur)

		// delete
		err = table.Delete(key, updateFunc)
		assert.Nil(t, err)
	}
}

// walPos is the fixed-size value used in the Update tests: it models a WAL
// position (segment id + offset) stored in a hash index slot.
type walPos struct {
	segment uint64
	offset  uint64
}

func encodePos(p walPos) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf[:8], p.segment)
	binary.BigEndian.PutUint64(buf[8:], p.offset)
	return buf
}

func decodePos(b []byte) walPos {
	return walPos{
		segment: binary.BigEndian.Uint64(b[:8]),
		offset:  binary.BigEndian.Uint64(b[8:]),
	}
}

// posMatch builds a MatchKeyFunc for a migration: it accepts a slot only when
// the slot still holds the source (old) WAL position. This makes the callback
// reject any slot the foreground has already published a newer position for.
func posMatch(key []byte, source walPos) MatchKeyFunc {
	return func(slot Slot) (bool, error) {
		if slot.Hash != getKeyHash(key) {
			return false, nil
		}
		return decodePos(slot.Value) == source, nil
	}
}

func openUpdateTable(t *testing.T) (*Table, string) {
	dir, err := os.MkdirTemp("", "diskhash-test-update")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 16
	table, err := Open(options)
	assert.Nil(t, err)
	return table, dir
}

func getPos(t *testing.T, table *Table, key []byte) (walPos, bool) {
	var got walPos
	found := false
	err := table.Get(key, func(slot Slot) (bool, error) {
		got = decodePos(slot.Value)
		found = true
		return true, nil
	})
	assert.Nil(t, err)
	return got, found
}

// countReachableSlots walks every primary bucket and its reachable overflow
// chain and counts the non-empty slots. It must always equal Size(): an
// accepted Update must not add a slot, and a rejected Update must not either.
func countReachableSlots(t *Table) int {
	total := 0
	for i := uint32(0); i < t.meta.NumBuckets; i++ {
		bi := t.newBucketIterator(i)
		for {
			b, err := bi.next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return -1
			}
			for _, slot := range b.slots {
				if slot.Hash == 0 {
					break
				}
				total++
			}
		}
	}
	return total
}

// TestTable_Update_AcceptWhenStillAtSource: a migration whose source position is
// still the current one is accepted, in place, with no key-count change and no
// extra slot.
func TestTable_Update_AcceptWhenStillAtSource(t *testing.T) {
	table, _ := openUpdateTable(t)
	defer destroyTable(table)

	key := GetTestKey(1)
	oldPos := walPos{segment: 3, offset: 100}
	newPos := walPos{segment: 7, offset: 200}

	assert.Nil(t, table.Put(key, encodePos(oldPos), func(Slot) (bool, error) {
		return false, nil
	}))
	sizeBefore := table.Size()

	err := table.Update(key, encodePos(newPos), posMatch(key, oldPos))
	assert.Nil(t, err)
	assert.Equal(t, sizeBefore, table.Size())
	assert.Equal(t, int(sizeBefore), countReachableSlots(table))

	got, found := getPos(t, table, key)
	assert.True(t, found)
	assert.Equal(t, newPos, got)
}

// TestTable_Update_RejectStaleMigration: after the foreground has published a
// newer position, a background migration that still references the original
// source must be rejected. The foreground position survives, no slot is added
// and the key count is unchanged.
func TestTable_Update_RejectStaleMigration(t *testing.T) {
	table, _ := openUpdateTable(t)
	defer destroyTable(table)

	key := GetTestKey(2)
	oldPos := walPos{segment: 1, offset: 10}
	foregroundPos := walPos{segment: 2, offset: 99}
	staleNewPos := walPos{segment: 5, offset: 55}

	assert.Nil(t, table.Put(key, encodePos(oldPos), func(Slot) (bool, error) {
		return false, nil
	}))
	// foreground rewrite publishes a newer WAL position.
	assert.Nil(t, table.Put(key, encodePos(foregroundPos), posMatch(key, oldPos)))
	sizeBefore := table.Size()

	// stale background migration: its source no longer matches the live slot.
	err := table.Update(key, encodePos(staleNewPos), posMatch(key, oldPos))
	assert.ErrorIs(t, err, ErrNoMatch)
	assert.Equal(t, sizeBefore, table.Size())
	assert.Equal(t, int(sizeBefore), countReachableSlots(table))

	got, found := getPos(t, table, key)
	assert.True(t, found)
	assert.Equal(t, foregroundPos, got)
}

// TestTable_Update_KeyMissing: updating a key that was never inserted (and one
// that was deleted) does nothing and reports ErrNoMatch.
func TestTable_Update_KeyMissing(t *testing.T) {
	table, _ := openUpdateTable(t)
	defer destroyTable(table)

	key := GetTestKey(3)
	err := table.Update(key, encodePos(walPos{segment: 1}), posMatch(key, walPos{}))
	assert.ErrorIs(t, err, ErrNoMatch)
	assert.Equal(t, uint32(0), table.Size())
	assert.Equal(t, 0, countReachableSlots(table))

	// insert then delete, then attempt a migration against the old position.
	oldPos := walPos{segment: 4, offset: 8}
	assert.Nil(t, table.Put(key, encodePos(oldPos), func(Slot) (bool, error) {
		return false, nil
	}))
	assert.Nil(t, table.Delete(key, posMatch(key, oldPos)))
	err = table.Update(key, encodePos(walPos{segment: 9}), posMatch(key, oldPos))
	assert.ErrorIs(t, err, ErrNoMatch)
	assert.Equal(t, uint32(0), table.Size())
	assert.Equal(t, 0, countReachableSlots(table))
}

// TestTable_Update_HashCollision: two distinct keys sharing the same 32-bit
// hash are stored in the same bucket chain. Each must be updated
// independently, and a migration for one key must never touch the other.
func TestTable_Update_HashCollision(t *testing.T) {
	table, _ := openUpdateTable(t)
	defer destroyTable(table)

	// find two different keys with the same murmur3 hash.
	var keyA, keyB []byte
	seen := make(map[uint32][]byte)
	for i := 0; ; i++ {
		k := GetTestKey(i)
		h := getKeyHash(k)
		if other, ok := seen[h]; ok {
			keyA, keyB = other, k
			break
		}
		seen[h] = k
	}
	assert.NotNil(t, keyA)
	assert.Equal(t, getKeyHash(keyA), getKeyHash(keyB))

	posA := walPos{segment: 1, offset: 100}
	posB := walPos{segment: 2, offset: 200}
	assert.Nil(t, table.Put(keyA, encodePos(posA), func(Slot) (bool, error) {
		return false, nil
	}))
	assert.Nil(t, table.Put(keyB, encodePos(posB), func(Slot) (bool, error) {
		return false, nil
	}))
	assert.Equal(t, uint32(2), table.Size())
	assert.Equal(t, 2, countReachableSlots(table))

	// migrate only key A; key B's slot must be skipped because, even though the
	// hashes are equal, its value is not key A's source position. The stored WAL
	// position is what identifies the key once the 32-bit hashes collide.
	newPosA := walPos{segment: 10, offset: 10}
	assert.Nil(t, table.Update(keyA, encodePos(newPosA), posMatch(keyA, posA)))

	// position-based lookups: a slot is only "the key" if it holds its position.
	posOf := func(key []byte, pos walPos) (walPos, bool) {
		var got walPos
		found := false
		err := table.Get(key, func(slot Slot) (bool, error) {
			if decodePos(slot.Value) != pos {
				return false, nil // same hash, different colliding key: keep scanning
			}
			got = decodePos(slot.Value)
			found = true
			return true, nil
		})
		assert.Nil(t, err)
		return got, found
	}

	gotA, foundA := posOf(keyA, newPosA)
	gotB, foundB := posOf(keyB, posB)
	assert.True(t, foundA)
	assert.True(t, foundB)
	assert.Equal(t, newPosA, gotA)
	assert.Equal(t, posB, gotB)
	assert.Equal(t, uint32(2), table.Size())
	assert.Equal(t, 2, countReachableSlots(table))

	// a stale migration for key B must now be rejected while A stays intact.
	err := table.Update(keyB, encodePos(walPos{segment: 99}), posMatch(keyB, walPos{segment: 2, offset: 999}))
	assert.ErrorIs(t, err, ErrNoMatch)
	gotB2, _ := posOf(keyB, posB)
	assert.Equal(t, posB, gotB2)
	gotA2, _ := posOf(keyA, newPosA)
	assert.Equal(t, newPosA, gotA2)

	// a callback that resolves collisions by key identity (as a real engine
	// would: read the record at the slot's WAL position and compare its key),
	// combined with the source-position check, must still update exactly one of
	// the colliding keys.
	ownerOf := func(cur walPos) []byte {
		// simulate the WAL lookup that maps a position back to its record's key.
		switch cur {
		case newPosA:
			return keyA
		case posB:
			return keyB
		default:
			return nil
		}
	}
	keyIdentityMatch := func(want []byte, source walPos) MatchKeyFunc {
		return func(slot Slot) (bool, error) {
			if slot.Hash != getKeyHash(want) {
				return false, nil
			}
			cur := decodePos(slot.Value)
			return cur == source && string(ownerOf(cur)) == string(want), nil
		}
	}
	newPosB := walPos{segment: 20, offset: 20}
	assert.Nil(t, table.Update(keyB, encodePos(newPosB), keyIdentityMatch(keyB, posB)))
	gotB3, foundB3 := posOf(keyB, newPosB)
	gotA3, foundA3 := posOf(keyA, newPosA)
	assert.True(t, foundB3)
	assert.True(t, foundA3)
	assert.Equal(t, newPosB, gotB3)
	assert.Equal(t, newPosA, gotA3)
	assert.Equal(t, uint32(2), table.Size())
	assert.Equal(t, 2, countReachableSlots(table))
}

// TestTable_Update_AcrossSplitsAndReopen: accepted updates survive bucket
// splits and a table reopen, and the slot/key-count invariants hold throughout.
func TestTable_Update_AcrossSplitsAndReopen(t *testing.T) {
	table, dir := openUpdateTable(t)

	const count = 2000
	keys := make([][]byte, count)
	oldPositions := make([]walPos, count)
	for i := 0; i < count; i++ {
		keys[i] = GetTestKey(i)
		oldPositions[i] = walPos{segment: 0, offset: uint64(i)}
		assert.Nil(t, table.Put(keys[i], encodePos(oldPositions[i]), func(Slot) (bool, error) {
			return false, nil
		}))
	}
	// force plenty of linear-hash splits (load factor defaults to 0.7).
	assert.Greater(t, table.meta.NumBuckets, uint32(1))

	// migrate every key to a new WAL position; each must be accepted once.
	for i := 0; i < count; i++ {
		newPos := walPos{segment: 1, offset: uint64(100000 + i)}
		assert.Nil(t, table.Update(keys[i], encodePos(newPos), posMatch(keys[i], oldPositions[i])))
		oldPositions[i] = newPos
	}
	assert.Equal(t, uint32(count), table.Size())
	assert.Equal(t, count, countReachableSlots(table))

	// replaying the same migrations now fails: every slot already moved.
	for i := 0; i < count; i++ {
		stale := walPos{segment: 0, offset: uint64(i)}
		err := table.Update(keys[i], encodePos(walPos{segment: 2, offset: uint64(i)}), posMatch(keys[i], stale))
		assert.ErrorIs(t, err, ErrNoMatch)
	}
	assert.Equal(t, uint32(count), table.Size())
	assert.Equal(t, count, countReachableSlots(table))

	assert.Nil(t, table.Close())

	// reopen: updates made before the close must persist, and stale migrations
	// must still be rejected against the on-disk state.
	reopened, err := Open(Options{DirPath: dir, SlotValueLength: 16, LoadFactor: 0.7})
	assert.Nil(t, err)
	defer destroyTable(reopened)

	assert.Equal(t, uint32(count), reopened.Size())
	for i := 0; i < count; i++ {
		got, found := getPos(t, reopened, keys[i])
		assert.True(t, found)
		assert.Equal(t, oldPositions[i], got)

		stale := walPos{segment: 0, offset: uint64(i)}
		err := reopened.Update(keys[i], encodePos(walPos{segment: 3}), posMatch(keys[i], stale))
		assert.ErrorIs(t, err, ErrNoMatch)
	}
	assert.Equal(t, uint32(count), reopened.Size())
	assert.Equal(t, count, countReachableSlots(reopened))
}

// TestTable_Update_BadValueLength keeps Update consistent with Put.
func TestTable_Update_BadValueLength(t *testing.T) {
	table, _ := openUpdateTable(t)
	defer destroyTable(table)

	key := GetTestKey(7)
	oldPos := walPos{segment: 1}
	assert.Nil(t, table.Put(key, encodePos(oldPos), func(Slot) (bool, error) {
		return false, nil
	}))
	err := table.Update(key, []byte("short"), posMatch(key, oldPos))
	assert.Error(t, err)
}
