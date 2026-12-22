package storage

import (
	"bytes"
	"math/rand/v2"
	"sync/atomic"
)

const maxHeight = 12

type slValue struct {
	kind  Kind
	value []byte
}

type slNode struct {
	key  []byte
	val  atomic.Pointer[slValue]
	next [maxHeight]atomic.Pointer[slNode]
}

// skiplist is a single-writer, lock-free-reader ordered map. The DB
// serializes writers; readers traverse concurrently using atomic loads. A new
// node is fully initialised before it is published by the level-0 store, so
// readers never observe a partially linked node. Overwrites of an existing key
// swap the value pointer atomically.
type skiplist struct {
	head   *slNode
	height atomic.Int32
	bytes  atomic.Int64
	count  atomic.Int64
	rnd    *rand.Rand
}

func newSkiplist() *skiplist {
	s := &skiplist{head: &slNode{}, rnd: rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))}
	s.height.Store(1)
	return s
}

func (s *skiplist) randomHeight() int {
	h := 1
	for h < maxHeight && s.rnd.IntN(4) == 0 {
		h++
	}
	return h
}

// findGE returns the first node with key >= key, filling prev with the
// rightmost node before it on every level when prev is non-nil.
func (s *skiplist) findGE(key []byte, prev *[maxHeight]*slNode) *slNode {
	x := s.head
	level := int(s.height.Load()) - 1
	for {
		next := x.next[level].Load()
		if next != nil && bytes.Compare(next.key, key) < 0 {
			x = next
			continue
		}
		if prev != nil {
			prev[level] = x
		}
		if level == 0 {
			return next
		}
		level--
	}
}

// put inserts or overwrites key. Callers must serialize put calls.
func (s *skiplist) put(key []byte, kind Kind, value []byte) {
	var prev [maxHeight]*slNode
	v := &slValue{kind: kind, value: value}
	n := s.findGE(key, &prev)
	if n != nil && bytes.Equal(n.key, key) {
		old := n.val.Swap(v)
		s.bytes.Add(int64(len(value) - len(old.value)))
		return
	}
	h := s.randomHeight()
	if cur := int(s.height.Load()); h > cur {
		for i := cur; i < h; i++ {
			prev[i] = s.head
		}
		s.height.Store(int32(h))
	}
	node := &slNode{key: key}
	node.val.Store(v)
	for i := 0; i < h; i++ {
		node.next[i].Store(prev[i].next[i].Load())
	}
	for i := 0; i < h; i++ {
		prev[i].next[i].Store(node)
	}
	s.bytes.Add(int64(len(key) + len(value) + 32))
	s.count.Add(1)
}

func (s *skiplist) get(key []byte) (*slValue, bool) {
	n := s.findGE(key, nil)
	if n != nil && bytes.Equal(n.key, key) {
		return n.val.Load(), true
	}
	return nil, false
}

// skiplistIter implements internalIterator.
type skiplistIter struct {
	s    *skiplist
	node *slNode
	val  *slValue
}

func (it *skiplistIter) SeekGE(key []byte) {
	if key == nil {
		it.node = it.s.head.next[0].Load()
	} else {
		it.node = it.s.findGE(key, nil)
	}
	it.load()
}

func (it *skiplistIter) load() {
	if it.node != nil {
		it.val = it.node.val.Load()
	}
}

func (it *skiplistIter) Valid() bool   { return it.node != nil }
func (it *skiplistIter) Next()         { it.node = it.node.next[0].Load(); it.load() }
func (it *skiplistIter) Key() []byte   { return it.node.key }
func (it *skiplistIter) Value() []byte { return it.val.value }
func (it *skiplistIter) Kind() Kind    { return it.val.kind }
func (it *skiplistIter) Error() error  { return nil }

// memtable is the mutable in-memory component backed by one WAL file.
type memtable struct {
	sl     *skiplist
	walNum uint64
}

func newMemtable(walNum uint64) *memtable { return &memtable{sl: newSkiplist(), walNum: walNum} }

func (m *memtable) size() int64 { return m.sl.bytes.Load() }
func (m *memtable) empty() bool { return m.sl.count.Load() == 0 }
func (m *memtable) iter() *skiplistIter {
	return &skiplistIter{s: m.sl}
}
