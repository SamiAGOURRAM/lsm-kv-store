package lsm

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io/fs"
	"os"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// wal is the write-ahead log. Every write goes to the log before the
// memtable, so a crash loses no acknowledged write.
//
// Record layout: crc32(payload) uint32 | len(payload) uint32 | payload
// Payload:       kind byte | uvarint len(key) | key | value
type wal struct {
	f    *os.File
	sync bool
	buf  []byte
}

func openWAL(path string, sync bool) (*wal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &wal{f: f, sync: sync}, nil
}

func (w *wal) append(k kind, key, value []byte) error {
	b := append(w.buf[:0], 0, 0, 0, 0, 0, 0, 0, 0, byte(k))
	b = binary.AppendUvarint(b, uint64(len(key)))
	b = append(b, key...)
	b = append(b, value...)
	p := b[8:]
	binary.LittleEndian.PutUint32(b[0:], crc32.Checksum(p, crcTable))
	binary.LittleEndian.PutUint32(b[4:], uint32(len(p)))
	w.buf = b
	if _, err := w.f.Write(b); err != nil {
		return err
	}
	if w.sync {
		return w.f.Sync()
	}
	return nil
}

func (w *wal) close() error { return w.f.Close() }

// replayWAL calls fn for each complete record of the log, in order.
// Replay stops at the first short or corrupt record: this is the record a
// crash interrupted. The file is then cut back to the last good record, so
// new records do not follow damaged bytes.
func replayWAL(path string, fn func(k kind, key, value []byte)) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	off := 0
	for off+8 <= len(data) {
		sum := binary.LittleEndian.Uint32(data[off:])
		n := int(binary.LittleEndian.Uint32(data[off+4:]))
		if n < 2 || n > len(data)-off-8 {
			break
		}
		p := data[off+8 : off+8+n]
		if crc32.Checksum(p, crcTable) != sum {
			break
		}
		k := kind(p[0])
		klen, m := binary.Uvarint(p[1:])
		if m <= 0 || klen > uint64(len(p)-1-m) || (k != kindPut && k != kindDelete) {
			break
		}
		key := p[1+m : 1+m+int(klen)]
		fn(k, key, p[1+m+int(klen):])
		off += 8 + n
	}
	if off < len(data) {
		return os.Truncate(path, int64(off))
	}
	return nil
}
