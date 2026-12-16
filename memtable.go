package lsm

import (
	"bytes"
	"math/rand/v2"
)

// kind tells if an entry sets a value or deletes the key (a tombstone).
type kind byte

const (
	kindPut    kind = 1
	kindDelete kind = 2
)

const maxLevel = 16

type node struct {
	key   []byte
	value []byte
	kind  kind
	next  []*node
}

// memtable is a skiplist sorted by key. It holds the newest writes until
// they are flushed to an SSTable. It is not safe for concurrent writes:
// the DB lock protects it.
type memtable struct {
	head  *node
	level int
	size  int // approximate memory use in bytes
	count int
	rng   *rand.Rand
}

func newMemtable() *memtable {
	return &memtable{
		head:  &node{next: make([]*node, maxLevel)},
		level: 1,
		rng:   rand.New(rand.NewPCG(1, 2)),
	}
}

func (m *memtable) randomLevel() int {
	l := 1
	for l < maxLevel && m.rng.IntN(4) == 0 {
		l++
	}
	return l
}

// findPrev fills prev with the last node before key on each level.
func (m *memtable) findPrev(key []byte, prev *[maxLevel]*node) *node {
	x := m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].key, key) < 0 {
			x = x.next[i]
		}
		if prev != nil {
			prev[i] = x
		}
	}
	return x.next[0]
}

// put inserts or replaces key. The memtable keeps its own copies.
func (m *memtable) put(k kind, key, value []byte) {
	var prev [maxLevel]*node
	if n := m.findPrev(key, &prev); n != nil && bytes.Equal(n.key, key) {
		m.size += len(value) - len(n.value)
		n.value = clone(value)
		n.kind = k
		return
	}
	lvl := m.randomLevel()
	if lvl > m.level {
		for i := m.level; i < lvl; i++ {
			prev[i] = m.head
		}
		m.level = lvl
	}
	n := &node{key: clone(key), value: clone(value), kind: k, next: make([]*node, lvl)}
	for i := 0; i < lvl; i++ {
		n.next[i] = prev[i].next[i]
		prev[i].next[i] = n
	}
	m.size += len(key) + len(value) + 16*lvl
	m.count++
}

func (m *memtable) get(key []byte) ([]byte, kind, bool) {
	if n := m.findPrev(key, nil); n != nil && bytes.Equal(n.key, key) {
		return n.value, n.kind, true
	}
	return nil, 0, false
}

// iter returns an iterator over the entries with key >= start (all entries if start is nil).
func (m *memtable) iter(start []byte) iterator {
	return &memIter{first: m.findPrev(start, nil)}
}

type memIter struct {
	first, cur *node
	started    bool
}

func (it *memIter) next() bool {
	if !it.started {
		it.cur, it.started = it.first, true
	} else if it.cur != nil {
		it.cur = it.cur.next[0]
	}
	return it.cur != nil
}

func (it *memIter) key() []byte   { return it.cur.key }
func (it *memIter) value() []byte { return it.cur.value }
func (it *memIter) kind() kind    { return it.cur.kind }
func (it *memIter) err() error    { return nil }

func clone(b []byte) []byte {
	c := make([]byte, len(b))
	copy(c, b)
	return c
}
