// Package lsm is a persistent key-value store built on a log-structured
// merge tree (LSM tree).
//
// Writes go to a write-ahead log, then to an in-memory skiplist (the
// memtable). When the memtable is full, it is written to disk as an
// immutable sorted file (an SSTable). Reads look in the memtable, then in
// the SSTables from newest to oldest. When there are too many SSTables,
// compaction merges them into one and drops deleted keys.
package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

var (
	ErrNotFound = errors.New("lsm: key not found")
	ErrClosed   = errors.New("lsm: database is closed")
	ErrEmptyKey = errors.New("lsm: key is empty")
)

// Options configure a DB. The zero value gives the defaults.
type Options struct {
	// MemtableSize is the memtable size in bytes that starts a flush.
	// Default 4 MiB.
	MemtableSize int
	// MaxTables is the number of SSTables that starts a compaction.
	// Default 4.
	MaxTables int
	// NoSync skips the fsync after each write. Writes are faster, but a
	// power loss can lose the last writes. A process crash loses nothing.
	NoSync bool
}

// DB is a key-value store in one directory. It is safe for concurrent use.
// Writes are serialized; reads run in parallel.
type DB struct {
	mu     sync.RWMutex
	dir    string
	opts   Options
	man    manifest
	mem    *memtable
	wal    *wal
	tables []*table // newest first
	broken error    // set when the log cannot be trusted; refuses later writes
	closed bool
}

// Open opens the database in dir, creating it if needed, and replays the
// write-ahead log.
func Open(dir string, opts *Options) (*DB, error) {
	db := &DB{dir: dir, mem: newMemtable()}
	if opts != nil {
		db.opts = *opts
	}
	if db.opts.MemtableSize <= 0 {
		db.opts.MemtableSize = 4 << 20
	}
	if db.opts.MaxTables <= 1 {
		db.opts.MaxTables = 4
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	man, ok, err := readManifest(dir)
	if err != nil {
		return nil, fmt.Errorf("lsm: read manifest: %w", err)
	}
	if !ok {
		man = manifest{NextFile: 2, WAL: 1}
		if err := writeManifest(dir, man); err != nil {
			return nil, err
		}
	}
	db.man = man
	for _, id := range man.Tables {
		t, err := openTable(db.path(id, ".sst"), id)
		if err != nil {
			db.closeFiles()
			return nil, err
		}
		db.tables = append(db.tables, t)
	}
	if err := db.removeOrphans(); err != nil {
		db.closeFiles()
		return nil, err
	}
	if err := replayWAL(db.path(man.WAL, ".wal"), db.mem.put); err != nil {
		db.closeFiles()
		return nil, fmt.Errorf("lsm: replay log: %w", err)
	}
	if db.wal, err = openWAL(db.path(man.WAL, ".wal"), !db.opts.NoSync); err != nil {
		db.closeFiles()
		return nil, err
	}
	return db, nil
}

func (db *DB) path(id uint64, ext string) string {
	return filepath.Join(db.dir, fmt.Sprintf("%06d%s", id, ext))
}

// removeOrphans deletes files the manifest does not name: the output of a
// flush or compaction that a crash interrupted, and old logs.
func (db *DB) removeOrphans() error {
	live := map[string]bool{filepath.Base(db.path(db.man.WAL, ".wal")): true}
	for _, id := range db.man.Tables {
		live[filepath.Base(db.path(id, ".sst"))] = true
	}
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		base, ext, _ := strings.Cut(name, ".")
		if _, err := strconv.ParseUint(base, 10, 64); err != nil || live[name] {
			continue
		}
		if ext == "sst" || ext == "wal" || ext == "sst.tmp" {
			if err := os.Remove(filepath.Join(db.dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Get returns the value of key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	if v, k, ok := db.mem.get(key); ok {
		if k == kindDelete {
			return nil, ErrNotFound
		}
		return clone(v), nil
	}
	for _, t := range db.tables {
		v, k, found, err := t.get(key)
		if err != nil {
			return nil, err
		}
		if found {
			if k == kindDelete {
				return nil, ErrNotFound
			}
			return clone(v), nil
		}
	}
	return nil, ErrNotFound
}

// Put sets key to value.
func (db *DB) Put(key, value []byte) error { return db.write(kindPut, key, value) }

// Delete removes key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error { return db.write(kindDelete, key, nil) }

func (db *DB) write(k kind, key, value []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if db.broken != nil {
		return db.broken
	}
	if err := db.wal.append(k, key, value); err != nil {
		// The log may now end with a partial record; replay would stop
		// there and drop any later write. Refuse writes until reopen.
		db.broken = fmt.Errorf("lsm: write-ahead log failed, reopen the database: %w", err)
		return db.broken
	}
	db.mem.put(k, key, value)
	if db.mem.size >= db.opts.MemtableSize {
		if err := db.flushLocked(); err != nil {
			return fmt.Errorf("lsm: write is logged, but the flush failed: %w", err)
		}
	}
	return nil
}

// Scan calls fn for each key in [start, end) in increasing order, with its
// value. A nil start means the first key; a nil end means no upper bound.
// Scan stops when fn returns false. fn must not write to the database.
func (db *DB) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	its := []iterator{db.mem.iter(start)}
	for _, t := range db.tables {
		its = append(its, t.iter(start))
	}
	it := newMergeIter(its)
	for it.next() {
		if end != nil && bytes.Compare(it.key(), end) >= 0 {
			break
		}
		if it.kind() == kindDelete {
			continue
		}
		if !fn(clone(it.key()), clone(it.value())) {
			break
		}
	}
	return it.err()
}

// Flush writes the memtable to a new SSTable.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	return db.flushLocked()
}

// Compact flushes the memtable, then merges all SSTables into one.
func (db *DB) Compact() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if err := db.flushLocked(); err != nil {
		return err
	}
	return db.compactLocked()
}

// flushLocked writes the memtable to an SSTable, then starts a new log.
// Order matters for crash safety: the table is complete on disk before the
// manifest names it, and the old log is deleted only after that.
func (db *DB) flushLocked() error {
	if db.mem.count == 0 {
		return nil
	}
	next := db.man
	tableID, walID := next.NextFile, next.NextFile+1
	next.NextFile += 2
	if err := writeTable(db.path(tableID, ".sst"), db.mem.iter(nil), false); err != nil {
		return err
	}
	t, err := openTable(db.path(tableID, ".sst"), tableID)
	if err != nil {
		return err
	}
	w, err := openWAL(db.path(walID, ".wal"), !db.opts.NoSync)
	if err != nil {
		t.close()
		return err
	}
	next.WAL = walID
	next.Tables = append([]uint64{tableID}, db.man.Tables...)
	if err := writeManifest(db.dir, next); err != nil {
		t.close()
		w.close()
		return err
	}
	oldWAL := db.man.WAL
	db.wal.close()
	os.Remove(db.path(oldWAL, ".wal")) // an orphan log is removed at the next Open
	db.man, db.wal, db.mem = next, w, newMemtable()
	db.tables = append([]*table{t}, db.tables...)
	if len(db.tables) > db.opts.MaxTables {
		return db.compactLocked()
	}
	return nil
}

// compactLocked merges every SSTable into one. The output holds the oldest
// data, so tombstones can be dropped: no older value is left to hide.
func (db *DB) compactLocked() error {
	if len(db.tables) <= 1 {
		return nil
	}
	its := make([]iterator, len(db.tables))
	for i, t := range db.tables {
		its[i] = t.iter(nil)
	}
	next := db.man
	id := next.NextFile
	next.NextFile++
	if err := writeTable(db.path(id, ".sst"), newMergeIter(its), true); err != nil {
		return err
	}
	t, err := openTable(db.path(id, ".sst"), id)
	if err != nil {
		return err
	}
	next.Tables = []uint64{id}
	if err := writeManifest(db.dir, next); err != nil {
		t.close()
		return err
	}
	old := db.tables
	db.man, db.tables = next, []*table{t}
	for _, o := range old {
		o.close()
		os.Remove(db.path(o.id, ".sst")) // an orphan table is removed at the next Open
	}
	return nil
}

// Close closes the database. The memtable is not flushed: the log keeps it.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	return db.closeFiles()
}

func (db *DB) closeFiles() error {
	var errs []error
	if db.wal != nil {
		errs = append(errs, db.wal.close())
	}
	for _, t := range db.tables {
		errs = append(errs, t.close())
	}
	return errors.Join(errs...)
}
