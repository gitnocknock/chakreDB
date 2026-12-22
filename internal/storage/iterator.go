package storage

import (
	"bytes"
	"container/heap"
	"sort"
)

type internalIterator interface {
	SeekGE(key []byte) // nil seeks to the first entry
	Valid() bool
	Next()
	Key() []byte
	Value() []byte
	Kind() Kind
	Error() error
}

// mergeIter merges sources ordered newest-first. When several sources hold
// the same key, only the newest (lowest index) entry is surfaced. Tombstones
// are surfaced too; callers decide whether to hide them.
type mergeIter struct {
	srcs []internalIterator
	h    mergeHeap
}

type mergeHeap struct {
	srcs []internalIterator
	idx  []int
}

func (h *mergeHeap) Len() int { return len(h.idx) }
func (h *mergeHeap) Less(i, j int) bool {
	a, b := h.idx[i], h.idx[j]
	if c := bytes.Compare(h.srcs[a].Key(), h.srcs[b].Key()); c != 0 {
		return c < 0
	}
	return a < b
}
func (h *mergeHeap) Swap(i, j int) { h.idx[i], h.idx[j] = h.idx[j], h.idx[i] }
func (h *mergeHeap) Push(x any)    { h.idx = append(h.idx, x.(int)) }
func (h *mergeHeap) Pop() any {
	x := h.idx[len(h.idx)-1]
	h.idx = h.idx[:len(h.idx)-1]
	return x
}

func newMergeIter(srcs []internalIterator) *mergeIter {
	return &mergeIter{srcs: srcs, h: mergeHeap{srcs: srcs}}
}

func (m *mergeIter) SeekGE(key []byte) {
	m.h.idx = m.h.idx[:0]
	for i, s := range m.srcs {
		s.SeekGE(key)
		if s.Valid() {
			m.h.idx = append(m.h.idx, i)
		}
	}
	heap.Init(&m.h)
}

func (m *mergeIter) Valid() bool { return m.h.Len() > 0 }
func (m *mergeIter) top() internalIterator {
	return m.srcs[m.h.idx[0]]
}
func (m *mergeIter) Key() []byte   { return m.top().Key() }
func (m *mergeIter) Value() []byte { return m.top().Value() }
func (m *mergeIter) Kind() Kind    { return m.top().Kind() }

func (m *mergeIter) Next() {
	cur := bytes.Clone(m.Key())
	for m.h.Len() > 0 && bytes.Equal(m.top().Key(), cur) {
		s := m.top()
		s.Next()
		if s.Valid() {
			heap.Fix(&m.h, 0)
		} else {
			heap.Pop(&m.h)
		}
	}
}

func (m *mergeIter) Error() error {
	for _, s := range m.srcs {
		if err := s.Error(); err != nil {
			return err
		}
	}
	return nil
}

// levelIter concatenates the non-overlapping, sorted tables of one level,
// opening each table lazily.
type levelIter struct {
	tables []*table
	ti     int
	it     *tableIter
	err    error
}

func (l *levelIter) SeekGE(key []byte) {
	l.ti = 0
	if key != nil {
		l.ti = sort.Search(len(l.tables), func(i int) bool { return bytes.Compare(l.tables[i].largest, key) >= 0 })
	}
	l.it = nil
	if l.ti < len(l.tables) {
		l.it = newTableIter(l.tables[l.ti])
		l.it.SeekGE(key)
		l.skipEmpty()
	}
}

func (l *levelIter) skipEmpty() {
	for l.it != nil && !l.it.Valid() {
		if l.it.Error() != nil {
			l.err = l.it.Error()
			l.it = nil
			return
		}
		l.ti++
		if l.ti >= len(l.tables) {
			l.it = nil
			return
		}
		l.it = newTableIter(l.tables[l.ti])
		l.it.SeekGE(nil)
	}
}

func (l *levelIter) Valid() bool   { return l.it != nil && l.it.Valid() }
func (l *levelIter) Next()         { l.it.Next(); l.skipEmpty() }
func (l *levelIter) Key() []byte   { return l.it.Key() }
func (l *levelIter) Value() []byte { return l.it.Value() }
func (l *levelIter) Kind() Kind    { return l.it.Kind() }
func (l *levelIter) Error() error  { return l.err }
