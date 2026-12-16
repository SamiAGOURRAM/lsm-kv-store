package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
)

func mustOpen(t *testing.T, dir string, opts *Options) *DB {
	t.Helper()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func mustPut(t *testing.T, db *DB, k, v string) {
	t.Helper()
	if err := db.Put([]byte(k), []byte(v)); err != nil {
		t.Fatalf("put %q: %v", k, err)
	}
}

func wantValue(t *testing.T, db *DB, k, want string) {
	t.Helper()
	got, err := db.Get([]byte(k))
	if err != nil {
		t.Fatalf("get %q: %v", k, err)
	}
	if string(got) != want {
		t.Fatalf("get %q = %q, want %q", k, got, want)
	}
}

func wantMissing(t *testing.T, db *DB, k string) {
	t.Helper()
	if _, err := db.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get %q: err = %v, want ErrNotFound", k, err)
	}
}

func key(i int) string { return fmt.Sprintf("key%06d", i) }

func TestPutGetDelete(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)
	defer db.Close()

	mustPut(t, db, "a", "1")
	mustPut(t, db, "a", "2")
	mustPut(t, db, "empty", "")
	wantValue(t, db, "a", "2")
	wantValue(t, db, "empty", "")
	wantMissing(t, db, "b")

	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	wantMissing(t, db, "a")
	if err := db.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key: err = %v", err)
	}
}

// A process that stops without Close keeps every acknowledged write: the
// log is replayed at the next Open.
func TestRecoveryFromLogWithoutClose(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	for i := 0; i < 100; i++ {
		mustPut(t, db, key(i), "v")
	}
	db.Delete([]byte(key(7)))
	db.wal.close() // simulate a crash: no flush, no Close

	db2 := mustOpen(t, dir, nil)
	defer db2.Close()
	wantValue(t, db2, key(99), "v")
	wantMissing(t, db2, key(7))
}

// A crash in the middle of a log write leaves a partial record. Replay
// keeps every complete record before it, and later writes survive too.
func TestTornLogTail(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "first", "1")
	mustPut(t, db, "second", "2")
	walPath := db.path(db.man.WAL, ".wal")
	db.wal.close()

	st, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(walPath, st.Size()-3); err != nil { // cut the last record
		t.Fatal(err)
	}

	db = mustOpen(t, dir, nil)
	wantValue(t, db, "first", "1")
	wantMissing(t, db, "second")
	mustPut(t, db, "third", "3")
	db.Close()

	db = mustOpen(t, dir, nil)
	defer db.Close()
	wantValue(t, db, "first", "1")
	wantValue(t, db, "third", "3")
}

func TestFlushCompactAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := &Options{MemtableSize: 2 << 10, MaxTables: 3, NoSync: true}
	db := mustOpen(t, dir, opts)
	for i := 0; i < 3000; i++ {
		mustPut(t, db, key(i), fmt.Sprint("v", i))
	}
	for i := 0; i < 3000; i += 3 {
		if err := db.Delete([]byte(key(i))); err != nil {
			t.Fatal(err)
		}
	}
	if len(db.tables) == 0 || len(db.tables) > opts.MaxTables {
		t.Fatalf("tables = %d, want 1..%d", len(db.tables), opts.MaxTables)
	}
	check := func(db *DB) {
		t.Helper()
		for i := 0; i < 3000; i++ {
			if i%3 == 0 {
				wantMissing(t, db, key(i))
			} else {
				wantValue(t, db, key(i), fmt.Sprint("v", i))
			}
		}
	}
	check(db)
	db.Close()

	db = mustOpen(t, dir, opts)
	defer db.Close()
	check(db)

	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if len(db.tables) != 1 {
		t.Fatalf("tables after Compact = %d, want 1", len(db.tables))
	}
	check(db)
	// After a full compaction the deleted keys are gone from disk.
	it := db.tables[0].iter(nil)
	for it.next() {
		if it.kind() == kindDelete {
			t.Fatalf("tombstone for %q left after full compaction", it.key())
		}
	}
	if it.err() != nil {
		t.Fatal(it.err())
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	if len(files) != 1 {
		t.Fatalf("sst files on disk = %v, want 1", files)
	}
}

// A newer value in the memtable or a newer table hides older values.
func TestNewestValueWins(t *testing.T) {
	db := mustOpen(t, t.TempDir(), &Options{MaxTables: 10})
	defer db.Close()
	mustPut(t, db, "k", "old")
	db.Flush()
	mustPut(t, db, "k", "new")
	db.Flush()
	wantValue(t, db, "k", "new")
	db.Delete([]byte("k"))
	wantMissing(t, db, "k") // tombstone in the memtable
	db.Flush()
	wantMissing(t, db, "k") // tombstone in the newest table
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	wantMissing(t, db, "k")
}

func TestScan(t *testing.T) {
	db := mustOpen(t, t.TempDir(), &Options{MaxTables: 10})
	defer db.Close()
	mustPut(t, db, "a", "1")
	mustPut(t, db, "c", "old")
	db.Flush()
	mustPut(t, db, "b", "2")
	mustPut(t, db, "c", "3")
	mustPut(t, db, "d", "4")
	db.Flush()
	db.Delete([]byte("b"))
	mustPut(t, db, "e", "5")

	var got []string
	err := db.Scan([]byte("b"), []byte("e"), func(k, v []byte) bool {
		got = append(got, string(k)+"="+string(v))
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := "c=3 d=4"; fmt.Sprint(got) != "["+want+"]" {
		t.Fatalf("scan = %v, want [%s]", got, want)
	}
}

// A damaged table must give an error, never a wrong answer.
func TestCorruptTableIsDetected(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "value")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	path := db.path(db.tables[0].id, ".sst")
	db.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(data, []byte("value"))
	data[i] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	db = mustOpen(t, dir, nil)
	defer db.Close()
	if _, err := db.Get([]byte("k")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("get from damaged table: err = %v, want ErrCorrupt", err)
	}
}

// Files left by a flush or compaction that a crash interrupted are removed.
func TestOrphanFilesRemovedAtOpen(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "v")
	db.Close()
	for _, name := range []string{"000099.sst", "000098.sst.tmp", "000097.wal"} {
		os.WriteFile(filepath.Join(dir, name), []byte("junk"), 0o644)
	}
	db = mustOpen(t, dir, nil)
	defer db.Close()
	wantValue(t, db, "k", "v")
	for _, name := range []string{"000099.sst", "000098.sst.tmp", "000097.wal"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("%s not removed", name)
		}
	}
}

// Random operations, with flushes, compactions and reopens, must give the
// same answers as a plain map.
func TestRandomOperationsMatchMap(t *testing.T) {
	dir := t.TempDir()
	opts := &Options{MemtableSize: 1 << 10, MaxTables: 3, NoSync: true}
	db := mustOpen(t, dir, opts)
	defer func() { db.Close() }()
	model := map[string]string{}
	rng := rand.New(rand.NewPCG(42, 7))

	for step := 0; step < 20000; step++ {
		k := key(rng.IntN(500))
		switch op := rng.IntN(100); {
		case op < 55:
			v := fmt.Sprint(step)
			mustPut(t, db, k, v)
			model[k] = v
		case op < 75:
			if err := db.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
			delete(model, k)
		case op < 98:
			got, err := db.Get([]byte(k))
			want, ok := model[k]
			if ok != (err == nil) || (ok && string(got) != want) {
				t.Fatalf("step %d: get %q = %q, %v; want %q, present=%v", step, k, got, err, want, ok)
			}
		case op < 99:
			if err := db.Compact(); err != nil {
				t.Fatal(err)
			}
		default:
			db.Close()
			db = mustOpen(t, dir, opts)
		}
	}

	var keys []string
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var got []string
	if err := db.Scan(nil, nil, func(k, v []byte) bool {
		if model[string(k)] != string(v) {
			t.Errorf("scan %q = %q, want %q", k, v, model[string(k)])
		}
		got = append(got, string(k))
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != fmt.Sprint(keys) {
		t.Fatalf("scan returned %d keys, want %d", len(got), len(keys))
	}
}

// Run with -race: readers and a writer at the same time.
func TestConcurrentReadersAndWriter(t *testing.T) {
	db := mustOpen(t, t.TempDir(), &Options{MemtableSize: 4 << 10, NoSync: true})
	defer db.Close()
	for i := 0; i < 200; i++ {
		mustPut(t, db, key(i), "v")
	}
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				if _, err := db.Get([]byte(key(i % 200))); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for i := 200; i < 3000; i++ {
		mustPut(t, db, key(i), "v")
	}
	wg.Wait()
}

func BenchmarkPut(b *testing.B) {
	db, _ := Open(b.TempDir(), &Options{NoSync: true})
	defer db.Close()
	v := bytes.Repeat([]byte("x"), 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Put([]byte(key(i)), v)
	}
}

func BenchmarkGet(b *testing.B) {
	db, _ := Open(b.TempDir(), &Options{NoSync: true})
	defer db.Close()
	v := bytes.Repeat([]byte("x"), 100)
	for i := 0; i < 100000; i++ {
		db.Put([]byte(key(i)), v)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Get([]byte(key(i % 100000)))
	}
}
