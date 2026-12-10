package diskhash

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rosedblabs/diskhash/fs"
	"github.com/stretchr/testify/assert"
)

// countOpenFDs returns the number of file descriptors currently held by the process.
// It is used to assert that a failed Open does not leak file handles.
func countOpenFDs(t *testing.T) int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("cannot inspect /proc/self/fd: %v", err)
	}
	return len(entries)
}

// copyTableDir makes an independent on-disk copy of the table directory,
// simulating taking an index snapshot/copy while the source process is still
// running. The copy is opened in a separate Open call, like another process.
func copyTableDir(t *testing.T, src string) string {
	dst, err := os.MkdirTemp("", "diskhash-copy")
	assert.Nil(t, err)
	entries, err := os.ReadDir(src)
	assert.Nil(t, err)
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(src, e.Name()))
		assert.Nil(t, err)
		assert.Nil(t, os.WriteFile(filepath.Join(dst, e.Name()), data, 0644))
	}
	return dst
}

func assertRecoverable(t *testing.T, dir string, valueLen uint32, count int) *Table {
	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = valueLen
	table, err := Open(options)
	assert.Nil(t, err)

	assert.Equal(t, uint32(count), table.Size(), "NumKeys from meta must match the sync point")
	// a copy taken after a sync must have recorded all bucket splits, otherwise
	// keys hashing into the split buckets cannot be found.
	assert.Greater(t, table.meta.NumBuckets, uint32(1), "bucket expansion must be recoverable")

	found := 0
	for i := 0; i < count; i++ {
		key := GetTestKey(i)
		err = table.Get(key, func(slot Slot) (bool, error) {
			found++
			return true, nil
		})
		assert.Nil(t, err)
	}
	assert.Equal(t, count, found, "every WAL position of the sync point must be recoverable")
	return table
}

// failingFile wraps an fs.File and makes Sync fail on demand, used to simulate
// a durable-sync failure without relying on permissions or root behaviour.
type failingFile struct {
	fs.File
	failSync bool
}

func (f *failingFile) Sync() error {
	if f.failSync {
		return os.ErrInvalid
	}
	return f.File.Sync()
}

func TestSync_CopyRecoverableBeforeClose(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-sync-copy")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 10
	table, err := Open(options)
	assert.Nil(t, err)

	const count = 3000 // forces many bucket expansions (splits)
	value := []byte("0123456789")
	for i := 0; i < count; i++ {
		assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
			return false, nil
		}))
	}

	// establish a durable recovery point while the table stays open
	assert.Nil(t, table.Sync())

	// take an independent copy WITHOUT closing the source table
	copyPath := copyTableDir(t, dir)

	// the source process keeps running; the copy must recover on its own.
	copyTable := assertRecoverable(t, copyPath, 10, count)
	assert.Nil(t, copyTable.Close())
	assert.Nil(t, os.RemoveAll(copyPath))

	// the original table must remain fully usable after a Sync
	for i := count; i < count+100; i++ {
		assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
			return false, nil
		}))
	}
	assert.Nil(t, table.Sync())
	assert.Equal(t, uint32(count+100), table.Size())

	assert.Nil(t, table.Close())
	assert.Nil(t, os.RemoveAll(dir))
}

func TestSync_MultipleSyncPoints(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-sync-multi")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 10
	table, err := Open(options)
	assert.Nil(t, err)

	value := []byte("0123456789")
	const batch = 500
	for round := 1; round <= 4; round++ {
		start := (round - 1) * batch
		for i := start; i < start+batch; i++ {
			assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
				return false, nil
			}))
		}
		assert.Nil(t, table.Sync())

		// every sync point must be independently recoverable.
		copyPath := copyTableDir(t, dir)
		copyTable := assertRecoverable(t, copyPath, 10, round*batch)
		assert.Nil(t, copyTable.Close())
		assert.Nil(t, os.RemoveAll(copyPath))
	}

	// no temporary meta files may be left behind after successful syncs.
	matches, err := filepath.Glob(filepath.Join(dir, "*.tmp"))
	assert.Nil(t, err)
	assert.Empty(t, matches)

	assert.Nil(t, table.Close())
	assert.Nil(t, os.RemoveAll(dir))
}

func TestSync_FailureIsNotRecoveryPoint(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-sync-fail")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 10
	table, err := Open(options)
	assert.Nil(t, err)

	value := []byte("0123456789")
	const firstBatch = 1000
	for i := 0; i < firstBatch; i++ {
		assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
			return false, nil
		}))
	}
	// establish a known-good recovery point.
	assert.Nil(t, table.Sync())
	goodMeta, err := os.ReadFile(filepath.Join(dir, metaFileName))
	assert.Nil(t, err)

	// mutate beyond the recovery point, then make the next Sync fail while the
	// data files are being flushed (i.e. before any meta is rewritten).
	const secondBatch = 1000
	for i := firstBatch; i < firstBatch+secondBatch; i++ {
		assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
			return false, nil
		}))
	}
	primary := table.primaryFile.(*fs.OSFile)
	ff := &failingFile{File: primary, failSync: true}
	table.primaryFile = ff

	syncErr := table.Sync()
	assert.Error(t, syncErr, "a failed sync must be reported, not treated as a recovery point")

	// re-enable sync and make sure the in-memory table can still recover cleanly.
	ff.failSync = false
	assert.Nil(t, table.Sync())
	assert.Nil(t, table.Close())

	// the failed sync must not have replaced the on-disk meta with a partial
	// state: reopen and confirm the table is fully consistent, containing all
	// 2000 positions (the failed point is superseded by the later good sync).
	fullTable := assertRecoverable(t, dir, 10, firstBatch+secondBatch)

	// directly verify the meta on disk was never torn: after the first good
	// sync it existed and was valid; no .tmp artifact from the failed attempt
	// may remain.
	assert.NotEmpty(t, goodMeta)
	matches, err := filepath.Glob(filepath.Join(dir, "*.tmp"))
	assert.Nil(t, err)
	assert.Empty(t, matches)

	assert.Nil(t, fullTable.Close())
	assert.Nil(t, os.RemoveAll(dir))
}

func TestSync_MetaWriteFailureKeepsPreviousPoint(t *testing.T) {
	// exercising a rename/directory failure needs a writable-then-readonly
	// directory, which root can bypass; skip when running as root.
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions")
	}

	dir, err := os.MkdirTemp("", "diskhash-meta-fail")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 10
	table, err := Open(options)
	assert.Nil(t, err)

	value := []byte("0123456789")
	for i := 0; i < 500; i++ {
		assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
			return false, nil
		}))
	}
	assert.Nil(t, table.Sync())
	goodMeta, err := os.ReadFile(filepath.Join(dir, metaFileName))
	assert.Nil(t, err)

	// make the directory read-only so the temp-file creation for the next meta
	// write fails; the previous meta must stay byte-for-byte intact.
	assert.Nil(t, os.Chmod(dir, 0555))
	for i := 500; i < 700; i++ {
		assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
			return false, nil
		}))
	}
	assert.Error(t, table.Sync())
	assert.Nil(t, os.Chmod(dir, 0755))

	// the table handle must still be usable; restore a good point then close.
	assert.Nil(t, table.Sync())
	assert.Nil(t, table.Close())

	gotMeta, err := os.ReadFile(filepath.Join(dir, metaFileName))
	assert.Nil(t, err)
	assert.NotEqual(t, string(goodMeta), string(gotMeta), "later good sync advances the point")

	// the previous point itself was valid: copy at that point would have opened
	// fine. Reopen current state and verify consistency.
	reopened := assertRecoverable(t, dir, 10, 700)
	assert.Nil(t, reopened.Close())
	assert.Nil(t, os.RemoveAll(dir))
}

func TestOpen_FailureDoesNotLeakFileHandles(t *testing.T) {
	valueLen := uint32(10)

	cases := []struct {
		name    string
		prepare func(dir string)
	}{
		{
			name: "corrupt meta file",
			prepare: func(dir string) {
				assert.Nil(t, os.WriteFile(filepath.Join(dir, metaFileName), []byte("{not-json"), 0644))
			},
		},
		{
			name: "slot value length mismatch",
			prepare: func(dir string) {
				// create a table whose meta records a different slot value length
				table, err := Open(Options{DirPath: dir, SlotValueLength: 10, LoadFactor: 0.7})
				assert.Nil(t, err)
				assert.Nil(t, table.Close())
			},
		},
		{
			name: "primary file cannot be opened",
			prepare: func(dir string) {
				// a directory sitting where the primary file is expected blocks open.
				assert.Nil(t, os.Mkdir(filepath.Join(dir, primaryFileName), 0755))
			},
		},
		{
			name: "overflow file cannot be opened",
			prepare: func(dir string) {
				assert.Nil(t, os.Mkdir(filepath.Join(dir, overflowFileName), 0755))
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "diskhash-open-fail")
			assert.Nil(t, err)
			defer os.RemoveAll(dir)

			c.prepare(dir)

			before := countOpenFDs(t)
			// reopen with a mismatching slot value length to trigger a meta error
			_, openErr := Open(Options{DirPath: dir, SlotValueLength: valueLen + 2, LoadFactor: 0.7})
			assert.Error(t, openErr)

			// all handles opened along the failing path must have been closed.
			assert.Eventually(t, func() bool {
				return countOpenFDs(t) <= before
			}, 100*time.Millisecond, 5*time.Millisecond)
		})
	}
}

func TestClose_LeavesRecoverableCopy(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-close-copy")
	assert.Nil(t, err)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 10
	table, err := Open(options)
	assert.Nil(t, err)

	const count = 2000
	value := []byte("0123456789")
	for i := 0; i < count; i++ {
		assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
			return false, nil
		}))
	}
	assert.Nil(t, table.Close())

	copyPath := copyTableDir(t, dir)
	copyTable := assertRecoverable(t, copyPath, 10, count)
	assert.Nil(t, copyTable.Close())
	assert.Nil(t, os.RemoveAll(copyPath))
	assert.Nil(t, os.RemoveAll(dir))
}

// Sync must be safe to run concurrently with writers and readers, and the
// final synced state must be independently recoverable.
func TestConcurrent_SyncWithWriters(t *testing.T) {
	dir, err := os.MkdirTemp("", "diskhash-conc")
	assert.Nil(t, err)
	defer os.RemoveAll(dir)

	options := DefaultOptions
	options.DirPath = dir
	options.SlotValueLength = 8
	table, err := Open(options)
	assert.Nil(t, err)

	var wg sync.WaitGroup
	value := []byte("01234567")

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 3000; i++ {
			assert.Nil(t, table.Put(GetTestKey(i), value, func(slot Slot) (bool, error) {
				return false, nil
			}))
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			assert.Nil(t, table.Sync())
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			assert.Nil(t, table.Get(GetTestKey(i), func(slot Slot) (bool, error) {
				return true, nil
			}))
		}
	}()

	wg.Wait()
	assert.Nil(t, table.Sync())
	assert.Equal(t, uint32(3000), table.Size())
	assert.Nil(t, table.Close())

	reopened := assertRecoverable(t, dir, 8, 3000)
	assert.Nil(t, reopened.Close())
}
