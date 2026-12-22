// Package storage implements a Log-Structured Merge Tree key-value engine.
//
// Write path: WAL append (+fsync) -> skiplist memtable. Full memtables are
// frozen and flushed by a background goroutine to L0 SSTables. Leveled
// compaction merges L0 into L1 and Ln into Ln+1 as levels exceed their size
// targets, discarding shadowed versions and (at the bottom) tombstones.
//
// Read path: active memtable -> frozen memtables -> L0 (newest first) ->
// L1..L3 (binary search by key range), with bloom filters guarding every
// SSTable lookup.
package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const numLevels = 4

var ErrClosed = errors.New("storage: database closed")

type Options struct {
	MemtableSize        int64 // bytes before a memtable is frozen
	MaxImmutable        int   // frozen memtables allowed before writes stall
	L0CompactionTrigger int   // L0 file count that triggers L0->L1
	L1MaxBytes          int64 // size target of L1; each deeper level is 10x
	TargetFileSize      int64 // compaction output file size
	BloomBitsPerKey     int
	SyncWrites          bool  // fsync the WAL on every write
	CompactionRateLimit int64 // bytes/sec, 0 = unlimited
	Logger              *log.Logger
}

func (o *Options) fill() {
	if o.MemtableSize <= 0 {
		o.MemtableSize = 4 << 20
	}
	if o.MaxImmutable <= 0 {
		o.MaxImmutable = 2
	}
	if o.L0CompactionTrigger <= 0 {
		o.L0CompactionTrigger = 4
	}
	if o.L1MaxBytes <= 0 {
		o.L1MaxBytes = 10 << 20
	}
	if o.TargetFileSize <= 0 {
		o.TargetFileSize = 2 << 20
	}
	if o.BloomBitsPerKey <= 0 {
		o.BloomBitsPerKey = 10
	}
	if o.Logger == nil {
		o.Logger = log.New(os.Stderr, "[storage] ", log.LstdFlags)
	}
}

// Stats are engine counters exported as metrics.
type Stats struct {
	LevelFiles             [numLevels]int
	LevelBytes             [numLevels]int64
	MemtableBytes          int64
	ImmutableMemtables     int
	UserBytesWritten       int64
	FlushBytesWritten      int64
	CompactionBytesWritten int64
	Flushes                int64
	Compactions            int64
	WriteStalls            int64
	BloomChecks            int64
	BloomNegatives         int64
	WriteAmplification     float64
}

type version struct {
	levels [numLevels][]*table
	refs   atomic.Int32
}

func newVersion(levels [numLevels][]*table) *version {
	v := &version{levels: levels}
	v.refs.Store(1)
	for _, lvl := range levels {
		for _, t := range lvl {
			t.ref()
		}
	}
	return v
}

func (v *version) ref() { v.refs.Add(1) }
func (v *version) unref() {
	if v.refs.Add(-1) == 0 {
		for _, lvl := range v.levels {
			for _, t := range lvl {
				t.unref()
			}
		}
	}
}

type manifest struct {
	NextFile  uint64              `json:"next_file"`
	LogNumber uint64              `json:"log_number"`
	Levels    [numLevels][]uint64 `json:"levels"`
}

// DB is an LSM-tree key-value store. It is safe for concurrent use.
type DB struct {
	dir     string
	opts    Options
	limiter *rateLimiter

	writeMu sync.Mutex   // serializes writers (WAL append + memtable insert)
	mu      sync.RWMutex // guards the fields below
	stall   *sync.Cond
	mem     *memtable
	imm     []*memtable // oldest first
	wal     *wal
	current *version
	nextNum uint64
	logNum  uint64
	closed  bool
	bgErr   error

	compactPtr [numLevels][]byte // round-robin compaction cursor per level (bg goroutine only)

	bgCh    chan struct{}
	closeCh chan struct{}
	wg      sync.WaitGroup
	stats   Stats
}

func tablePath(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", num))
}
func walPath(dir string, num uint64) string { return filepath.Join(dir, fmt.Sprintf("%06d.log", num)) }

// Open opens (or creates) a database in dir, replaying any WAL files left by
// a previous process.
func Open(dir string, opts Options) (*DB, error) {
	opts.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &DB{
		dir:     dir,
		opts:    opts,
		limiter: newRateLimiter(opts.CompactionRateLimit),
		bgCh:    make(chan struct{}, 1),
		closeCh: make(chan struct{}),
		nextNum: 1,
	}
	d.stall = sync.NewCond(&d.mu)

	var m manifest
	if data, err := os.ReadFile(filepath.Join(dir, "MANIFEST")); err == nil {
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("storage: bad manifest: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	d.nextNum = max(m.NextFile, 1)

	var levels [numLevels][]*table
	live := map[uint64]bool{}
	for l, nums := range m.Levels {
		for _, num := range nums {
			t, err := openTable(tablePath(dir, num), num)
			if err != nil {
				return nil, err
			}
			levels[l] = append(levels[l], t)
			live[num] = true
		}
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var wals []uint64
	for _, e := range entries {
		name := e.Name()
		ext := filepath.Ext(name)
		num, err := strconv.ParseUint(strings.TrimSuffix(name, ext), 10, 64)
		if err != nil {
			continue
		}
		d.nextNum = max(d.nextNum, num+1)
		switch ext {
		case ".log":
			if num >= m.LogNumber {
				wals = append(wals, num)
			} else {
				os.Remove(filepath.Join(dir, name))
			}
		case ".sst":
			if !live[num] { // output of an interrupted flush/compaction
				os.Remove(filepath.Join(dir, name))
			}
		}
	}
	slices.Sort(wals)

	// Replay WALs into a recovery memtable and flush it straight to L0 so the
	// old logs can be discarded.
	recovered := newMemtable(0)
	for _, num := range wals {
		err := replayWAL(walPath(dir, num), func(p []byte) error {
			return decodeBatch(p, func(k Kind, key, val []byte) {
				recovered.sl.put(bytes.Clone(key), k, bytes.Clone(val))
			})
		})
		if err != nil {
			return nil, err
		}
	}
	if !recovered.empty() {
		num := d.nextNum
		d.nextNum++
		t, _, err := d.writeTable(num, recovered.iter(), false, nil)
		if err != nil {
			return nil, err
		}
		levels[0] = append([]*table{t}, levels[0]...)
	}

	walNum := d.nextNum
	d.nextNum++
	w, err := createWAL(walPath(dir, walNum), walNum, opts.SyncWrites)
	if err != nil {
		return nil, err
	}
	d.wal, d.mem, d.logNum = w, newMemtable(walNum), walNum
	d.current = newVersion(levels)
	if err := d.writeManifestLocked(); err != nil {
		return nil, err
	}
	for _, num := range wals {
		os.Remove(walPath(dir, num))
	}

	d.wg.Add(1)
	go d.bgLoop()
	d.signalBG()
	return d, nil
}

func (d *DB) writeManifestLocked() error {
	m := manifest{NextFile: d.nextNum, LogNumber: d.logNum}
	for l, lvl := range d.current.levels {
		m.Levels[l] = []uint64{}
		for _, t := range lvl {
			m.Levels[l] = append(m.Levels[l], t.num)
		}
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(d.dir, "MANIFEST.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(d.dir, "MANIFEST"))
}

func (d *DB) signalBG() {
	select {
	case d.bgCh <- struct{}{}:
	default:
	}
}

func (d *DB) Put(key, value []byte) error {
	b := NewBatch()
	b.Put(key, value)
	return d.Write(b)
}

func (d *DB) Delete(key []byte) error {
	b := NewBatch()
	b.Delete(key)
	return d.Write(b)
}

// Write applies a batch atomically and durably.
func (d *DB) Write(b *Batch) error {
	if b.Len() == 0 {
		return nil
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	d.mu.Lock()
	if len(d.imm) >= d.opts.MaxImmutable {
		d.stats.WriteStalls++
	}
	for len(d.imm) >= d.opts.MaxImmutable && !d.closed && d.bgErr == nil {
		d.stall.Wait()
	}
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	if d.bgErr != nil {
		err := d.bgErr
		d.mu.Unlock()
		return err
	}
	mem, w := d.mem, d.wal
	d.mu.Unlock()

	if err := w.append(b.data); err != nil {
		return err
	}
	if err := decodeBatch(b.data, func(k Kind, key, val []byte) {
		mem.sl.put(bytes.Clone(key), k, bytes.Clone(val))
	}); err != nil {
		return err
	}
	atomic.AddInt64(&d.stats.UserBytesWritten, int64(len(b.data)))

	if mem.size() >= d.opts.MemtableSize {
		d.mu.Lock()
		err := d.rotateLocked()
		d.mu.Unlock()
		return err
	}
	return nil
}

// rotateLocked freezes the active memtable and starts a new WAL. Requires
// writeMu and mu.
func (d *DB) rotateLocked() error {
	num := d.nextNum
	d.nextNum++
	w, err := createWAL(walPath(d.dir, num), num, d.opts.SyncWrites)
	if err != nil {
		return err
	}
	if err := d.wal.close(); err != nil {
		w.close()
		return err
	}
	d.imm = append(d.imm, d.mem)
	d.mem, d.wal = newMemtable(num), w
	d.signalBG()
	return nil
}

// Flush freezes the active memtable and waits until every frozen memtable
// has been written to L0.
func (d *DB) Flush() error {
	d.writeMu.Lock()
	d.mu.Lock()
	if !d.mem.empty() {
		if err := d.rotateLocked(); err != nil {
			d.mu.Unlock()
			d.writeMu.Unlock()
			return err
		}
	}
	d.writeMu.Unlock()
	for len(d.imm) > 0 && d.bgErr == nil && !d.closed {
		d.stall.Wait()
	}
	err := d.bgErr
	d.mu.Unlock()
	return err
}

func (d *DB) snapshotState() (*memtable, []*memtable, *version) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	d.current.ref()
	return d.mem, slices.Clone(d.imm), d.current
}

// Get returns the value for key. The returned slice is owned by the caller.
func (d *DB) Get(key []byte) ([]byte, bool, error) {
	mem, imm, v := d.snapshotState()
	defer v.unref()

	if val, ok := mem.sl.get(key); ok {
		return bytes.Clone(val.value), val.kind == KindPut, nil
	}
	for i := len(imm) - 1; i >= 0; i-- {
		if val, ok := imm[i].sl.get(key); ok {
			return bytes.Clone(val.value), val.kind == KindPut, nil
		}
	}
	for _, t := range v.levels[0] {
		if !t.overlaps(key, key) {
			continue
		}
		kind, val, ok, err := t.get(key, &d.stats)
		if err != nil {
			return nil, false, err
		}
		if ok {
			return bytes.Clone(val), kind == KindPut, nil
		}
	}
	for l := 1; l < numLevels; l++ {
		lvl := v.levels[l]
		i := sort.Search(len(lvl), func(i int) bool { return bytes.Compare(lvl[i].largest, key) >= 0 })
		if i == len(lvl) || bytes.Compare(lvl[i].smallest, key) > 0 {
			continue
		}
		kind, val, ok, err := lvl[i].get(key, &d.stats)
		if err != nil {
			return nil, false, err
		}
		if ok {
			return bytes.Clone(val), kind == KindPut, nil
		}
	}
	return nil, false, nil
}

// Iterator yields live keys in [start, end) in ascending order. Key and Value
// are only valid until the next call to Next.
type Iterator struct {
	v     *version
	m     *mergeIter
	end   []byte
	valid bool
}

// NewIterator returns an iterator over [start, end). A nil bound is
// unbounded. The iterator must be closed.
func (d *DB) NewIterator(start, end []byte) *Iterator {
	mem, imm, v := d.snapshotState()
	srcs := []internalIterator{mem.iter()}
	for i := len(imm) - 1; i >= 0; i-- {
		srcs = append(srcs, imm[i].iter())
	}
	for _, t := range v.levels[0] {
		srcs = append(srcs, newTableIter(t))
	}
	for l := 1; l < numLevels; l++ {
		if len(v.levels[l]) > 0 {
			srcs = append(srcs, &levelIter{tables: v.levels[l]})
		}
	}
	it := &Iterator{v: v, m: newMergeIter(srcs), end: end}
	it.m.SeekGE(start)
	it.skip()
	return it
}

func (it *Iterator) skip() {
	for it.m.Valid() {
		if it.end != nil && bytes.Compare(it.m.Key(), it.end) >= 0 {
			break
		}
		if it.m.Kind() == KindPut {
			it.valid = true
			return
		}
		it.m.Next()
	}
	it.valid = false
}

func (it *Iterator) Valid() bool   { return it.valid }
func (it *Iterator) Next()         { it.m.Next(); it.skip() }
func (it *Iterator) Key() []byte   { return it.m.Key() }
func (it *Iterator) Value() []byte { return it.m.Value() }
func (it *Iterator) Error() error  { return it.m.Error() }
func (it *Iterator) Close() error {
	err := it.m.Error()
	if it.v != nil {
		it.v.unref()
		it.v = nil
	}
	return err
}

// Stats returns a snapshot of engine counters.
func (d *DB) Stats() Stats {
	d.mu.RLock()
	s := Stats{
		MemtableBytes:      d.mem.size(),
		ImmutableMemtables: len(d.imm),
		WriteStalls:        d.stats.WriteStalls,
	}
	for l, lvl := range d.current.levels {
		s.LevelFiles[l] = len(lvl)
		for _, t := range lvl {
			s.LevelBytes[l] += int64(t.size)
		}
	}
	d.mu.RUnlock()
	s.UserBytesWritten = atomic.LoadInt64(&d.stats.UserBytesWritten)
	s.FlushBytesWritten = atomic.LoadInt64(&d.stats.FlushBytesWritten)
	s.CompactionBytesWritten = atomic.LoadInt64(&d.stats.CompactionBytesWritten)
	s.Flushes = atomic.LoadInt64(&d.stats.Flushes)
	s.Compactions = atomic.LoadInt64(&d.stats.Compactions)
	s.BloomChecks = atomic.LoadInt64(&d.stats.BloomChecks)
	s.BloomNegatives = atomic.LoadInt64(&d.stats.BloomNegatives)
	if s.UserBytesWritten > 0 {
		s.WriteAmplification = float64(s.UserBytesWritten+s.FlushBytesWritten+s.CompactionBytesWritten) / float64(s.UserBytesWritten)
	}
	return s
}

// Close stops background work and closes all files. Unflushed memtables are
// recovered from their WALs on the next Open.
func (d *DB) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	d.stall.Broadcast()
	d.mu.Unlock()
	close(d.closeCh)
	d.wg.Wait()

	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	err := d.wal.close()
	for _, lvl := range d.current.levels {
		for _, t := range lvl {
			t.close()
		}
	}
	return err
}

// ---------------------------------------------------------------------------
// Background flush and compaction. All version edits happen on the single
// background goroutine, so it may read d.current without holding d.mu.

func (d *DB) bgLoop() {
	defer d.wg.Done()
	for {
		select {
		case <-d.bgCh:
		case <-d.closeCh:
			return
		}
		for {
			select {
			case <-d.closeCh:
				return
			default:
			}
			did, err := d.bgStep()
			if err != nil {
				d.opts.Logger.Printf("background error: %v", err)
				d.mu.Lock()
				d.bgErr = err
				d.stall.Broadcast()
				d.mu.Unlock()
				return
			}
			if !did {
				break
			}
		}
	}
}

func (d *DB) bgStep() (bool, error) {
	d.mu.RLock()
	var m *memtable
	if len(d.imm) > 0 {
		m = d.imm[0]
	}
	d.mu.RUnlock()
	if m != nil {
		return true, d.flush(m)
	}
	if c := d.pickCompaction(); c != nil {
		return true, d.compact(c)
	}
	return false, nil
}

func (d *DB) allocNum() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := d.nextNum
	d.nextNum++
	return n
}

// writeTable writes the entries of it to a new SSTable.
func (d *DB) writeTable(num uint64, it internalIterator, dropTombstones bool, limiter *rateLimiter) (*table, uint64, error) {
	w, err := newTableWriter(tablePath(d.dir, num), d.opts.BloomBitsPerKey, limiter)
	if err != nil {
		return nil, 0, err
	}
	for it.SeekGE(nil); it.Valid(); it.Next() {
		if dropTombstones && it.Kind() == KindDelete {
			continue
		}
		if err := w.add(it.Kind(), it.Key(), it.Value()); err != nil {
			w.abort()
			return nil, 0, err
		}
	}
	if err := it.Error(); err != nil {
		w.abort()
		return nil, 0, err
	}
	size, err := w.finish()
	if err != nil {
		w.abort()
		return nil, 0, err
	}
	t, err := openTable(tablePath(d.dir, num), num)
	return t, size, err
}

func (d *DB) flush(m *memtable) error {
	t, size, err := d.writeTable(d.allocNum(), m.iter(), false, nil)
	if err != nil {
		return err
	}
	d.mu.Lock()
	levels := d.current.levels
	levels[0] = append([]*table{t}, levels[0]...)
	d.imm = d.imm[1:]
	d.logNum = d.mem.walNum
	if len(d.imm) > 0 {
		d.logNum = d.imm[0].walNum
	}
	err = d.installLocked(levels, nil)
	d.stall.Broadcast()
	d.mu.Unlock()
	if err != nil {
		return err
	}
	os.Remove(walPath(d.dir, m.walNum))
	atomic.AddInt64(&d.stats.FlushBytesWritten, int64(size))
	atomic.AddInt64(&d.stats.Flushes, 1)
	return nil
}

// installLocked persists and installs a new version. Tables in obsolete are
// deleted once no reader references them.
func (d *DB) installLocked(levels [numLevels][]*table, obsolete []*table) error {
	old := d.current
	d.current = newVersion(levels)
	if err := d.writeManifestLocked(); err != nil {
		d.current.unref()
		d.current = old
		return err
	}
	for _, t := range obsolete {
		t.obsolete.Store(true)
	}
	old.unref()
	return nil
}

type compaction struct {
	level    int
	inputs   []*table // from level, newest first for L0
	overlaps []*table // from level+1, sorted
}

func (d *DB) maxBytes(level int) int64 {
	b := d.opts.L1MaxBytes
	for i := 1; i < level; i++ {
		b *= 10
	}
	return b
}

func keyRange(ts ...[]*table) (lo, hi []byte) {
	for _, group := range ts {
		for _, t := range group {
			if lo == nil || bytes.Compare(t.smallest, lo) < 0 {
				lo = t.smallest
			}
			if hi == nil || bytes.Compare(t.largest, hi) > 0 {
				hi = t.largest
			}
		}
	}
	return lo, hi
}

func overlapping(lvl []*table, lo, hi []byte) []*table {
	var out []*table
	for _, t := range lvl {
		if t.overlaps(lo, hi) {
			out = append(out, t)
		}
	}
	return out
}

func (d *DB) pickCompaction() *compaction {
	v := d.current
	if len(v.levels[0]) >= d.opts.L0CompactionTrigger {
		lo, hi := keyRange(v.levels[0])
		return &compaction{level: 0, inputs: slices.Clone(v.levels[0]), overlaps: overlapping(v.levels[1], lo, hi)}
	}
	for l := 1; l < numLevels-1; l++ {
		var size int64
		for _, t := range v.levels[l] {
			size += int64(t.size)
		}
		if size <= d.maxBytes(l) {
			continue
		}
		pick := v.levels[l][0]
		for _, t := range v.levels[l] {
			if bytes.Compare(t.smallest, d.compactPtr[l]) > 0 {
				pick = t
				break
			}
		}
		d.compactPtr[l] = pick.largest
		return &compaction{level: l, inputs: []*table{pick}, overlaps: overlapping(v.levels[l+1], pick.smallest, pick.largest)}
	}
	return nil
}

func (d *DB) compact(c *compaction) error {
	out := c.level + 1
	var srcs []internalIterator
	for _, t := range c.inputs {
		srcs = append(srcs, newTableIter(t))
	}
	if len(c.overlaps) > 0 {
		srcs = append(srcs, &levelIter{tables: c.overlaps})
	}
	m := newMergeIter(srcs)

	// Tombstones can be dropped when no deeper level may hold an older
	// version of any key in the compaction's range.
	lo, hi := keyRange(c.inputs, c.overlaps)
	drop := true
	for l := out + 1; l < numLevels; l++ {
		if len(overlapping(d.current.levels[l], lo, hi)) > 0 {
			drop = false
		}
	}

	var outputs []*table
	var written uint64
	var w *tableWriter
	var wnum uint64
	abort := func(err error) error {
		if w != nil {
			w.abort()
		}
		for _, t := range outputs {
			t.close()
			os.Remove(t.path)
		}
		return err
	}
	finish := func() error {
		size, err := w.finish()
		if err != nil {
			return err
		}
		t, err := openTable(tablePath(d.dir, wnum), wnum)
		if err != nil {
			return err
		}
		outputs = append(outputs, t)
		written += size
		w = nil
		return nil
	}
	for m.SeekGE(nil); m.Valid(); m.Next() {
		if drop && m.Kind() == KindDelete {
			continue
		}
		if w == nil {
			wnum = d.allocNum()
			var err error
			if w, err = newTableWriter(tablePath(d.dir, wnum), d.opts.BloomBitsPerKey, d.limiter); err != nil {
				return abort(err)
			}
		}
		if err := w.add(m.Kind(), m.Key(), m.Value()); err != nil {
			return abort(err)
		}
		if int64(w.estimatedSize()) >= d.opts.TargetFileSize {
			if err := finish(); err != nil {
				return abort(err)
			}
		}
	}
	if err := m.Error(); err != nil {
		return abort(err)
	}
	if w != nil {
		if err := finish(); err != nil {
			return abort(err)
		}
	}

	d.mu.Lock()
	levels := d.current.levels
	levels[c.level] = without(levels[c.level], c.inputs)
	next := append(without(levels[out], c.overlaps), outputs...)
	sort.Slice(next, func(i, j int) bool { return bytes.Compare(next[i].smallest, next[j].smallest) < 0 })
	levels[out] = next
	err := d.installLocked(levels, append(slices.Clone(c.inputs), c.overlaps...))
	d.mu.Unlock()
	if err != nil {
		return abort(err)
	}
	atomic.AddInt64(&d.stats.CompactionBytesWritten, int64(written))
	atomic.AddInt64(&d.stats.Compactions, 1)
	return nil
}

func without(lvl, remove []*table) []*table {
	out := make([]*table, 0, len(lvl))
	for _, t := range lvl {
		if !slices.Contains(remove, t) {
			out = append(out, t)
		}
	}
	return out
}
