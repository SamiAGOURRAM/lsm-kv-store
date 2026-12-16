package lsm

import "bytes"

// iterator walks entries in increasing key order. The first call to next
// moves to the first entry. Key and value slices stay valid after next.
type iterator interface {
	next() bool
	key() []byte
	value() []byte
	kind() kind
	err() error
}

// mergeIter merges sorted sources. Sources are ordered newest first: when
// several sources hold the same key, the entry of the newest one wins and
// the older ones are skipped.
type mergeIter struct {
	its     []iterator
	valid   []bool
	started bool
	k       kind
	cur     []byte
	val     []byte
	e       error
}

func newMergeIter(its []iterator) *mergeIter {
	return &mergeIter{its: its, valid: make([]bool, len(its))}
}

func (m *mergeIter) advance(i int) bool {
	m.valid[i] = m.its[i].next()
	if !m.valid[i] && m.its[i].err() != nil {
		m.e = m.its[i].err()
		return false
	}
	return true
}

func (m *mergeIter) next() bool {
	if m.e != nil {
		return false
	}
	if !m.started {
		m.started = true
		for i := range m.its {
			if !m.advance(i) {
				return false
			}
		}
	}
	best := -1
	for i, it := range m.its {
		if m.valid[i] && (best < 0 || bytes.Compare(it.key(), m.its[best].key()) < 0) {
			best = i
		}
	}
	if best < 0 {
		return false
	}
	b := m.its[best]
	m.k, m.cur, m.val = b.kind(), b.key(), b.value()
	for i, it := range m.its {
		if m.valid[i] && bytes.Equal(it.key(), m.cur) {
			if !m.advance(i) {
				return false
			}
		}
	}
	return true
}

func (m *mergeIter) key() []byte   { return m.cur }
func (m *mergeIter) value() []byte { return m.val }
func (m *mergeIter) kind() kind    { return m.k }
func (m *mergeIter) err() error    { return m.e }
