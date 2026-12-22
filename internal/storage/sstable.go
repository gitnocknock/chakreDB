package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// SSTable layout:
//
//	[data block][crc32c] ... [data block][crc32c]
//	[index block]   uvarint(len(lastKey)) lastKey uvarint(offset) uvarint(length) ...
//	[bloom filter]
//	[footer]        indexOff u64 | indexLen u64 | bloomOff u64 | bloomLen u64 | magic u64
//
// Data block entries are: kind u8 | uvarint(len(key)) | uvarint(len(val)) | key | val.
const (
	tableMagic      uint64 = 0x6368616b72654442 // "chakreDB"
	footerSize             = 40
	targetBlockSize        = 4096
)

type blockHandle struct{ offset, length uint64 }

type indexEntry struct {
	lastKey []byte
	bh      blockHandle
}

type tableWriter struct {
	path       string
	f          *os.File
	bw         *bufio.Writer
	offset     uint64
	block      []byte
	blockLast  []byte
	index      []indexEntry
	hashes     []uint64
	entries    int
	bitsPerKey int
	limiter    *rateLimiter
}

func newTableWriter(path string, bitsPerKey int, limiter *rateLimiter) (*tableWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &tableWriter{path: path, f: f, bw: bufio.NewWriterSize(f, 256<<10), bitsPerKey: bitsPerKey, limiter: limiter}, nil
}

// add appends an entry. Keys must be strictly increasing.
func (w *tableWriter) add(kind Kind, key, value []byte) error {
	w.block = append(w.block, byte(kind))
	w.block = binary.AppendUvarint(w.block, uint64(len(key)))
	w.block = binary.AppendUvarint(w.block, uint64(len(value)))
	w.block = append(w.block, key...)
	w.block = append(w.block, value...)
	w.blockLast = append(w.blockLast[:0], key...)
	w.hashes = append(w.hashes, bloomHash(key))
	w.entries++
	if len(w.block) >= targetBlockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *tableWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	bh := blockHandle{offset: w.offset, length: uint64(len(w.block))}
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.Checksum(w.block, crcTable))
	if _, err := w.bw.Write(w.block); err != nil {
		return err
	}
	if _, err := w.bw.Write(crc[:]); err != nil {
		return err
	}
	w.offset += bh.length + 4
	w.index = append(w.index, indexEntry{lastKey: bytes.Clone(w.blockLast), bh: bh})
	w.limiter.wait(len(w.block))
	w.block = w.block[:0]
	return nil
}

func (w *tableWriter) estimatedSize() uint64 { return w.offset + uint64(len(w.block)) }

func (w *tableWriter) finish() (uint64, error) {
	if err := w.flushBlock(); err != nil {
		return 0, err
	}
	var idx []byte
	for _, e := range w.index {
		idx = binary.AppendUvarint(idx, uint64(len(e.lastKey)))
		idx = append(idx, e.lastKey...)
		idx = binary.AppendUvarint(idx, e.bh.offset)
		idx = binary.AppendUvarint(idx, e.bh.length)
	}
	bloom := buildBloom(w.hashes, w.bitsPerKey)
	indexOff := w.offset
	bloomOff := indexOff + uint64(len(idx))
	var footer [footerSize]byte
	binary.LittleEndian.PutUint64(footer[0:], indexOff)
	binary.LittleEndian.PutUint64(footer[8:], uint64(len(idx)))
	binary.LittleEndian.PutUint64(footer[16:], bloomOff)
	binary.LittleEndian.PutUint64(footer[24:], uint64(len(bloom)))
	binary.LittleEndian.PutUint64(footer[32:], tableMagic)
	for _, b := range [][]byte{idx, bloom, footer[:]} {
		if _, err := w.bw.Write(b); err != nil {
			return 0, err
		}
	}
	if err := w.bw.Flush(); err != nil {
		return 0, err
	}
	if err := w.f.Sync(); err != nil {
		return 0, err
	}
	size := bloomOff + uint64(len(bloom)) + footerSize
	return size, w.f.Close()
}

func (w *tableWriter) abort() {
	w.f.Close()
	os.Remove(w.path)
}

// table is an open, immutable SSTable. Its index and bloom filter are held in
// memory; data blocks are read on demand.
type table struct {
	num      uint64
	path     string
	f        *os.File
	size     uint64
	index    []indexEntry
	bloom    []byte
	smallest []byte
	largest  []byte

	refs     atomic.Int32
	obsolete atomic.Bool
	once     sync.Once
}

func openTable(path string, num uint64) (*table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t, err := loadTable(f, path, num)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("open table %s: %w", path, err)
	}
	return t, nil
}

func loadTable(f *os.File, path string, num uint64) (*table, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := uint64(st.Size())
	if size < footerSize {
		return nil, ErrCorruption
	}
	var footer [footerSize]byte
	if _, err := f.ReadAt(footer[:], int64(size-footerSize)); err != nil {
		return nil, err
	}
	if binary.LittleEndian.Uint64(footer[32:]) != tableMagic {
		return nil, ErrCorruption
	}
	indexOff := binary.LittleEndian.Uint64(footer[0:])
	indexLen := binary.LittleEndian.Uint64(footer[8:])
	bloomOff := binary.LittleEndian.Uint64(footer[16:])
	bloomLen := binary.LittleEndian.Uint64(footer[24:])
	if indexOff+indexLen > size || bloomOff+bloomLen > size {
		return nil, ErrCorruption
	}
	idx := make([]byte, indexLen)
	if _, err := f.ReadAt(idx, int64(indexOff)); err != nil {
		return nil, err
	}
	t := &table{num: num, path: path, f: f, size: size, bloom: make([]byte, bloomLen)}
	if _, err := f.ReadAt(t.bloom, int64(bloomOff)); err != nil {
		return nil, err
	}
	for len(idx) > 0 {
		key, rest, err := readLenPrefixed(idx)
		if err != nil {
			return nil, err
		}
		off, n1 := binary.Uvarint(rest)
		if n1 <= 0 {
			return nil, ErrCorruption
		}
		ln, n2 := binary.Uvarint(rest[n1:])
		if n2 <= 0 {
			return nil, ErrCorruption
		}
		t.index = append(t.index, indexEntry{lastKey: key, bh: blockHandle{off, ln}})
		idx = rest[n1+n2:]
	}
	if len(t.index) == 0 {
		return nil, ErrCorruption
	}
	blk, err := t.readBlock(0)
	if err != nil {
		return nil, err
	}
	_, key, _, _, err := decodeEntry(blk)
	if err != nil {
		return nil, err
	}
	t.smallest = bytes.Clone(key)
	t.largest = t.index[len(t.index)-1].lastKey
	return t, nil
}

func (t *table) ref() { t.refs.Add(1) }

// unref drops a reference; the file is deleted once an obsolete table is no
// longer referenced by any version.
func (t *table) unref() {
	if t.refs.Add(-1) == 0 && t.obsolete.Load() {
		t.once.Do(func() {
			t.f.Close()
			os.Remove(t.path)
		})
	}
}

func (t *table) close() { t.once.Do(func() { t.f.Close() }) }

func (t *table) overlaps(lo, hi []byte) bool {
	return bytes.Compare(t.smallest, hi) <= 0 && bytes.Compare(t.largest, lo) >= 0
}

func (t *table) readBlock(i int) ([]byte, error) {
	bh := t.index[i].bh
	buf := make([]byte, bh.length+4)
	if _, err := t.f.ReadAt(buf, int64(bh.offset)); err != nil {
		return nil, err
	}
	if crc32.Checksum(buf[:bh.length], crcTable) != binary.LittleEndian.Uint32(buf[bh.length:]) {
		return nil, fmt.Errorf("%w: block checksum mismatch in %s", ErrCorruption, t.path)
	}
	return buf[:bh.length], nil
}

// findBlock returns the first block whose last key is >= key.
func (t *table) findBlock(key []byte) int {
	return sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].lastKey, key) >= 0 })
}

func decodeEntry(b []byte) (kind Kind, key, value, rest []byte, err error) {
	if len(b) < 1 {
		return 0, nil, nil, nil, ErrCorruption
	}
	kind = Kind(b[0])
	b = b[1:]
	kl, n1 := binary.Uvarint(b)
	if n1 <= 0 {
		return 0, nil, nil, nil, ErrCorruption
	}
	vl, n2 := binary.Uvarint(b[n1:])
	if n2 <= 0 {
		return 0, nil, nil, nil, ErrCorruption
	}
	b = b[n1+n2:]
	if uint64(len(b)) < kl+vl {
		return 0, nil, nil, nil, ErrCorruption
	}
	return kind, b[:kl], b[kl : kl+vl], b[kl+vl:], nil
}

// get looks up key, consulting the bloom filter before touching disk.
func (t *table) get(key []byte, st *Stats) (Kind, []byte, bool, error) {
	atomic.AddInt64(&st.BloomChecks, 1)
	if !bloomMayContain(t.bloom, bloomHash(key)) {
		atomic.AddInt64(&st.BloomNegatives, 1)
		return 0, nil, false, nil
	}
	i := t.findBlock(key)
	if i == len(t.index) {
		return 0, nil, false, nil
	}
	blk, err := t.readBlock(i)
	if err != nil {
		return 0, nil, false, err
	}
	for len(blk) > 0 {
		kind, k, v, rest, err := decodeEntry(blk)
		if err != nil {
			return 0, nil, false, err
		}
		switch c := bytes.Compare(k, key); {
		case c == 0:
			return kind, v, true, nil
		case c > 0:
			return 0, nil, false, nil
		}
		blk = rest
	}
	return 0, nil, false, nil
}

// tableIter iterates a single SSTable in key order.
type tableIter struct {
	t     *table
	bi    int
	block []byte
	kind  Kind
	key   []byte
	value []byte
	valid bool
	err   error
}

func newTableIter(t *table) *tableIter { return &tableIter{t: t} }

func (it *tableIter) SeekGE(key []byte) {
	it.bi = 0
	if key != nil {
		it.bi = it.t.findBlock(key)
	}
	it.loadBlock()
	for it.valid && key != nil && bytes.Compare(it.key, key) < 0 {
		it.Next()
	}
}

func (it *tableIter) loadBlock() {
	for it.bi < len(it.t.index) {
		blk, err := it.t.readBlock(it.bi)
		if err != nil {
			it.err, it.valid = err, false
			return
		}
		it.block = blk
		if it.decodeNext() {
			return
		}
		it.bi++
	}
	it.valid = false
}

func (it *tableIter) decodeNext() bool {
	if len(it.block) == 0 {
		return false
	}
	kind, k, v, rest, err := decodeEntry(it.block)
	if err != nil {
		it.err, it.valid = err, false
		return false
	}
	it.kind, it.key, it.value, it.block = kind, k, v, rest
	it.valid = true
	return true
}

func (it *tableIter) Next() {
	if it.decodeNext() {
		return
	}
	if it.err != nil {
		return
	}
	it.bi++
	it.loadBlock()
}

func (it *tableIter) Valid() bool   { return it.valid }
func (it *tableIter) Key() []byte   { return it.key }
func (it *tableIter) Value() []byte { return it.value }
func (it *tableIter) Kind() Kind    { return it.kind }
func (it *tableIter) Error() error  { return it.err }

// rateLimiter is a token bucket bounding background compaction I/O so it does
// not starve foreground reads and writes.
type rateLimiter struct {
	mu     sync.Mutex
	rate   float64
	tokens float64
	last   time.Time
}

func newRateLimiter(bytesPerSec int64) *rateLimiter {
	if bytesPerSec <= 0 {
		return nil
	}
	return &rateLimiter{rate: float64(bytesPerSec), tokens: float64(bytesPerSec), last: time.Now()}
}

func (l *rateLimiter) wait(n int) {
	if l == nil {
		return
	}
	l.mu.Lock()
	now := time.Now()
	l.tokens = min(l.rate, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	l.last = now
	l.tokens -= float64(n)
	deficit := -l.tokens
	l.mu.Unlock()
	if deficit > 0 {
		time.Sleep(time.Duration(deficit / l.rate * float64(time.Second)))
	}
}
