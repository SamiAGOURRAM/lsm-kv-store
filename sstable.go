package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
)

// SSTable file layout:
//
//	data block* | index block | bloom block | footer
//
// Data block:  entries, then crc32 of the entries (4 bytes).
// Entry:       kind byte | uvarint len(key) | uvarint len(value) | key | value
// Index block: per data block: uvarint len(lastKey) | lastKey | uvarint offset | uvarint length;
//
//	then crc32 (4 bytes).
//
// Bloom block: filter bytes, then crc32 (4 bytes).
// Footer:      index offset, index length, bloom offset, bloom length, magic (5 x uint64).
const (
	blockSize   = 4096
	bitsPerKey  = 10
	footerSize  = 40
	sstMagic    = uint64(0x4c534d4b56535354) // "LSMKVSST"
	crcSize     = 4
	maxEntryLen = 1 << 30
)

// ErrCorrupt reports a table whose bytes do not match their checksum.
var ErrCorrupt = errors.New("lsm: corrupt table")

// writeTable writes the entries of it to path. When dropTombstones is set,
// delete entries are left out: this is safe only when the output holds the
// oldest data, so no older value can come back.
// The file is written under a temporary name, synced, then renamed.
func writeTable(path string, it iterator, dropTombstones bool) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := &sstWriter{f: f, w: bufio.NewWriterSize(f, 64<<10)}
	err = w.writeAll(it, dropTombstones)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

type sstWriter struct {
	f       *os.File
	w       *bufio.Writer
	off     uint64
	block   []byte
	lastKey []byte
	index   []byte
	hashes  []uint64
}

func (w *sstWriter) writeAll(it iterator, dropTombstones bool) error {
	for it.next() {
		if dropTombstones && it.kind() == kindDelete {
			continue
		}
		if err := w.add(it.kind(), it.key(), it.value()); err != nil {
			return err
		}
	}
	if err := it.err(); err != nil {
		return err
	}
	return w.finish()
}

func (w *sstWriter) add(k kind, key, value []byte) error {
	w.block = append(w.block, byte(k))
	w.block = binary.AppendUvarint(w.block, uint64(len(key)))
	w.block = binary.AppendUvarint(w.block, uint64(len(value)))
	w.block = append(w.block, key...)
	w.block = append(w.block, value...)
	w.lastKey = append(w.lastKey[:0], key...)
	w.hashes = append(w.hashes, bloomHash(key))
	if len(w.block) >= blockSize {
		return w.finishBlock()
	}
	return nil
}

func (w *sstWriter) writeChecked(b []byte) (uint64, uint64, error) {
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
	off := w.off
	if _, err := w.w.Write(b); err != nil {
		return 0, 0, err
	}
	w.off += uint64(len(b))
	return off, uint64(len(b)), nil
}

func (w *sstWriter) finishBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	off, n, err := w.writeChecked(w.block)
	if err != nil {
		return err
	}
	w.index = binary.AppendUvarint(w.index, uint64(len(w.lastKey)))
	w.index = append(w.index, w.lastKey...)
	w.index = binary.AppendUvarint(w.index, off)
	w.index = binary.AppendUvarint(w.index, n)
	w.block = w.block[:0]
	return nil
}

func (w *sstWriter) finish() error {
	if err := w.finishBlock(); err != nil {
		return err
	}
	indexOff, indexLen, err := w.writeChecked(w.index)
	if err != nil {
		return err
	}
	bloomOff, bloomLen, err := w.writeChecked(buildBloom(w.hashes, bitsPerKey))
	if err != nil {
		return err
	}
	var footer []byte
	for _, v := range []uint64{indexOff, indexLen, bloomOff, bloomLen, sstMagic} {
		footer = binary.LittleEndian.AppendUint64(footer, v)
	}
	if _, err := w.w.Write(footer); err != nil {
		return err
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	return w.f.Sync()
}

type indexEntry struct {
	lastKey []byte
	off, n  uint64
}

// table is an open SSTable. Reads use ReadAt, so many goroutines can read
// one table at the same time.
type table struct {
	id    uint64
	f     *os.File
	index []indexEntry
	bloom []byte
}

func openTable(path string, id uint64) (t *table, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := uint64(st.Size())
	if size < footerSize {
		return nil, fmt.Errorf("%w: %s: file too short", ErrCorrupt, path)
	}
	footer := make([]byte, footerSize)
	if _, err := f.ReadAt(footer, int64(size-footerSize)); err != nil {
		return nil, err
	}
	var v [5]uint64
	for i := range v {
		v[i] = binary.LittleEndian.Uint64(footer[i*8:])
	}
	if v[4] != sstMagic || v[0]+v[1] > size || v[2]+v[3] > size {
		return nil, fmt.Errorf("%w: %s: bad footer", ErrCorrupt, path)
	}
	t = &table{id: id, f: f}
	idx, err := t.readChecked(v[0], v[1])
	if err != nil {
		return nil, err
	}
	if t.bloom, err = t.readChecked(v[2], v[3]); err != nil {
		return nil, err
	}
	for len(idx) > 0 {
		var e indexEntry
		var ok bool
		if e.lastKey, idx, ok = readBytes(idx); !ok {
			return nil, fmt.Errorf("%w: %s: bad index", ErrCorrupt, path)
		}
		if e.off, idx, ok = readUvarint(idx); !ok {
			return nil, fmt.Errorf("%w: %s: bad index", ErrCorrupt, path)
		}
		if e.n, idx, ok = readUvarint(idx); !ok || e.n < crcSize {
			return nil, fmt.Errorf("%w: %s: bad index", ErrCorrupt, path)
		}
		t.index = append(t.index, e)
	}
	return t, nil
}

// readChecked reads n bytes at off and checks the trailing crc32.
func (t *table) readChecked(off, n uint64) ([]byte, error) {
	if n < crcSize || n > maxEntryLen {
		return nil, fmt.Errorf("%w: table %d: bad block length", ErrCorrupt, t.id)
	}
	buf := make([]byte, n)
	if _, err := t.f.ReadAt(buf, int64(off)); err != nil {
		return nil, err
	}
	body := buf[:n-crcSize]
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(buf[n-crcSize:]) {
		return nil, fmt.Errorf("%w: table %d: checksum mismatch at offset %d", ErrCorrupt, t.id, off)
	}
	return body, nil
}

// findBlock returns the first block whose last key is >= key.
func (t *table) findBlock(key []byte) int {
	return sort.Search(len(t.index), func(i int) bool {
		return bytes.Compare(t.index[i].lastKey, key) >= 0
	})
}

func (t *table) get(key []byte) (value []byte, k kind, found bool, err error) {
	if !bloomMayContain(t.bloom, bloomHash(key)) {
		return nil, 0, false, nil
	}
	i := t.findBlock(key)
	if i == len(t.index) {
		return nil, 0, false, nil
	}
	b, err := t.readChecked(t.index[i].off, t.index[i].n)
	if err != nil {
		return nil, 0, false, err
	}
	for len(b) > 0 {
		ek, ekey, evalue, rest, err := decodeEntry(b)
		if err != nil {
			return nil, 0, false, fmt.Errorf("table %d: %w", t.id, err)
		}
		switch c := bytes.Compare(ekey, key); {
		case c == 0:
			return evalue, ek, true, nil
		case c > 0:
			return nil, 0, false, nil
		}
		b = rest
	}
	return nil, 0, false, nil
}

func (t *table) close() error { return t.f.Close() }

func (t *table) iter(start []byte) iterator {
	it := &tableIter{t: t, start: start}
	if start != nil {
		it.bi = t.findBlock(start)
	}
	return it
}

type tableIter struct {
	t     *table
	bi    int    // next block to load
	buf   []byte // entries left in the current block
	start []byte
	k     kind
	ckey  []byte
	val   []byte
	e     error
}

func (it *tableIter) next() bool {
	for it.e == nil {
		if len(it.buf) == 0 {
			if it.bi >= len(it.t.index) {
				return false
			}
			e := it.t.index[it.bi]
			it.buf, it.e = it.t.readChecked(e.off, e.n)
			it.bi++
			continue
		}
		k, key, value, rest, err := decodeEntry(it.buf)
		if err != nil {
			it.e = fmt.Errorf("table %d: %w", it.t.id, err)
			return false
		}
		it.buf = rest
		if it.start != nil && bytes.Compare(key, it.start) < 0 {
			continue
		}
		it.k, it.ckey, it.val = k, key, value
		return true
	}
	return false
}

func (it *tableIter) key() []byte   { return it.ckey }
func (it *tableIter) value() []byte { return it.val }
func (it *tableIter) kind() kind    { return it.k }
func (it *tableIter) err() error    { return it.e }

func decodeEntry(b []byte) (k kind, key, value, rest []byte, err error) {
	if len(b) < 1 {
		return 0, nil, nil, nil, ErrCorrupt
	}
	k = kind(b[0])
	if k != kindPut && k != kindDelete {
		return 0, nil, nil, nil, ErrCorrupt
	}
	klen, b, ok1 := readUvarint(b[1:])
	vlen, b, ok2 := readUvarint(b)
	if !ok1 || !ok2 || klen > uint64(len(b)) || vlen > uint64(len(b))-klen {
		return 0, nil, nil, nil, ErrCorrupt
	}
	return k, b[:klen], b[klen : klen+vlen], b[klen+vlen:], nil
}

func readUvarint(b []byte) (uint64, []byte, bool) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, b, false
	}
	return v, b[n:], true
}

func readBytes(b []byte) ([]byte, []byte, bool) {
	n, b, ok := readUvarint(b)
	if !ok || n > uint64(len(b)) {
		return nil, b, false
	}
	return b[:n], b[n:], true
}
