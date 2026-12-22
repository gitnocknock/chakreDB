// Package kv is the replicated state machine run by every shard's Raft
// group. It stores versioned values in an LSM engine and implements the
// shard-local halves of the transaction protocols:
//
//   - one-phase commit for transactions touching a single shard
//     (validate read versions + absence of locks, then apply)
//   - prepare / resolve for two-phase commit across shards
//   - decide, the first-writer-wins transaction record used to make the 2PC
//     outcome durable and recoverable
//
// Key layout inside the shard's LSM:
//
//	'd' + key   version u64 BE | value      committed data
//	'i' + key   JSON lock                   2PC read/write intents
//	'p' + txnID JSON Command                prepared transaction
//	't' + txnID JSON TxnRecord              decision record (anchor shard)
//	'a'         u64 BE                      last applied Raft index
package kv

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"

	"chakredb/internal/storage"
)

const (
	pfxData     = 'd'
	pfxIntent   = 'i'
	pfxPrepared = 'p'
	pfxTxn      = 't'
)

var keyApplied = []byte{'a'}

type Op string

const (
	OpCommit  Op = "commit"  // single-shard (1PC) commit
	OpPrepare Op = "prepare" // 2PC phase one
	OpResolve Op = "resolve" // 2PC phase two (commit or abort)
	OpDecide  Op = "decide"  // write the transaction record if absent
	OpGC      Op = "gc"      // delete a transaction record
)

type TxnStatus string

const (
	StatusCommitted TxnStatus = "committed"
	StatusAborted   TxnStatus = "aborted"
)

// Read records the version of a key observed by a transaction (0 = absent).
type Read struct {
	Key     []byte
	Version uint64
}

type Write struct {
	Key    []byte
	Value  []byte
	Delete bool
}

type Command struct {
	Op     Op
	TxnID  string    `json:",omitempty"`
	Ts     uint64    `json:",omitempty"` // HLC commit timestamp
	Reads  []Read    `json:",omitempty"`
	Writes []Write   `json:",omitempty"`
	Commit bool      `json:",omitempty"` // OpResolve
	Status TxnStatus `json:",omitempty"` // OpDecide
	Anchor uint32    `json:",omitempty"` // shard holding the txn record
}

type Result struct {
	OK       bool
	Status   TxnStatus
	Conflict string
}

type TxnRecord struct {
	Status TxnStatus `json:"status"`
	Ts     uint64    `json:"ts"`
}

type lock struct {
	Writer  string   `json:"w,omitempty"`
	Readers []string `json:"r,omitempty"`
}

func (l *lock) empty() bool { return l.Writer == "" && len(l.Readers) == 0 }

func (l *lock) heldByOther(txn string) bool {
	if l.Writer != "" && l.Writer != txn {
		return true
	}
	for _, r := range l.Readers {
		if r != txn {
			return true
		}
	}
	return false
}

// Value is the result of a point read.
type Value struct {
	Value   []byte
	Version uint64
	Found   bool
	Locked  bool // a prepared transaction holds a write intent on the key
}

type KV struct {
	Key     []byte
	Value   []byte
	Version uint64
}

// FSM implements raft.FSM over a storage.DB.
type FSM struct {
	mu      sync.RWMutex // Apply excludes readers so batches are atomic to them
	db      *storage.DB
	applied atomic.Uint64
}

func NewFSM(db *storage.DB) (*FSM, error) {
	f := &FSM{db: db}
	v, ok, err := db.Get(keyApplied)
	if err != nil {
		return nil, err
	}
	if ok && len(v) == 8 {
		f.applied.Store(binary.BigEndian.Uint64(v))
	}
	return f, nil
}

func (f *FSM) DB() *storage.DB         { return f.db }
func (f *FSM) AppliedIndex() uint64    { return f.applied.Load() }
func prefixed(p byte, k []byte) []byte { return append([]byte{p}, k...) }

func encodeVersioned(version uint64, value []byte) []byte {
	b := make([]byte, 8+len(value))
	binary.BigEndian.PutUint64(b, version)
	copy(b[8:], value)
	return b
}

func decodeVersioned(b []byte) (uint64, []byte, error) {
	if len(b) < 8 {
		return 0, nil, fmt.Errorf("kv: corrupt versioned value")
	}
	return binary.BigEndian.Uint64(b), b[8:], nil
}

// applyCtx accumulates one command's effects; lock and version changes are
// cached so a command observes its own writes.
type applyCtx struct {
	f        *FSM
	b        *storage.Batch
	locks    map[string]*lock
	versions map[string]uint64
}

func (c *applyCtx) lock(key []byte) *lock {
	if l, ok := c.locks[string(key)]; ok {
		return l
	}
	l := &lock{}
	if v, ok, err := c.f.db.Get(prefixed(pfxIntent, key)); err != nil {
		panic(err)
	} else if ok {
		json.Unmarshal(v, l)
	}
	c.locks[string(key)] = l
	return l
}

func (c *applyCtx) version(key []byte) uint64 {
	if v, ok := c.versions[string(key)]; ok {
		return v
	}
	v, ok, err := c.f.db.Get(prefixed(pfxData, key))
	if err != nil {
		panic(err)
	}
	var ver uint64
	if ok {
		ver, _, _ = decodeVersioned(v)
	}
	c.versions[string(key)] = ver
	return ver
}

func (c *applyCtx) write(w Write, ts uint64) {
	if w.Delete {
		c.b.Delete(prefixed(pfxData, w.Key))
		c.versions[string(w.Key)] = 0
		return
	}
	// Versions strictly increase per key so OCC validation never confuses
	// two different writes, even if HLC timestamps from different nodes tie.
	ver := max(ts, c.version(w.Key)+1)
	c.b.Put(prefixed(pfxData, w.Key), encodeVersioned(ver, w.Value))
	c.versions[string(w.Key)] = ver
}

func (c *applyCtx) flushLocks() {
	for k, l := range c.locks {
		if l.empty() {
			c.b.Delete(prefixed(pfxIntent, []byte(k)))
		} else {
			v, _ := json.Marshal(l)
			c.b.Put(prefixed(pfxIntent, []byte(k)), v)
		}
	}
}

func (c *applyCtx) get(key []byte) ([]byte, bool) {
	v, ok, err := c.f.db.Get(key)
	if err != nil {
		panic(err)
	}
	return v, ok
}

// Apply executes a committed Raft entry. Storage errors are fatal: a replica
// that cannot apply deterministically must not continue.
func (f *FSM) Apply(index uint64, data []byte) any {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := &applyCtx{f: f, b: storage.NewBatch(), locks: map[string]*lock{}, versions: map[string]uint64{}}
	var res Result
	if len(data) > 0 {
		var cmd Command
		if err := json.Unmarshal(data, &cmd); err != nil {
			res = Result{Conflict: "malformed command"}
		} else {
			res = c.apply(&cmd)
		}
	}
	var idx [8]byte
	binary.BigEndian.PutUint64(idx[:], index)
	c.b.Put(keyApplied, idx[:])
	if err := f.db.Write(c.b); err != nil {
		panic(fmt.Sprintf("kv: apply index %d: %v", index, err))
	}
	f.applied.Store(index)
	return res
}

func (c *applyCtx) apply(cmd *Command) Result {
	switch cmd.Op {
	case OpCommit:
		for _, r := range cmd.Reads {
			if c.lock(r.Key).Writer != "" {
				return Result{Conflict: fmt.Sprintf("key %q has a pending write intent", r.Key)}
			}
			if c.version(r.Key) != r.Version {
				return Result{Conflict: fmt.Sprintf("key %q changed since read", r.Key)}
			}
		}
		for _, w := range cmd.Writes {
			if !c.lock(w.Key).empty() {
				return Result{Conflict: fmt.Sprintf("key %q is locked by a prepared transaction", w.Key)}
			}
		}
		for _, w := range cmd.Writes {
			c.write(w, cmd.Ts)
		}
		return Result{OK: true}

	case OpPrepare:
		if _, ok := c.get(prefixed(pfxPrepared, []byte(cmd.TxnID))); ok {
			return Result{OK: true} // retried prepare
		}
		if v, ok := c.get(prefixed(pfxTxn, []byte(cmd.TxnID))); ok {
			var rec TxnRecord
			json.Unmarshal(v, &rec)
			if rec.Status == StatusAborted {
				return Result{Conflict: "transaction already aborted"}
			}
		}
		for _, r := range cmd.Reads {
			if l := c.lock(r.Key); l.Writer != "" && l.Writer != cmd.TxnID {
				return Result{Conflict: fmt.Sprintf("key %q has a pending write intent", r.Key)}
			}
			if c.version(r.Key) != r.Version {
				return Result{Conflict: fmt.Sprintf("key %q changed since read", r.Key)}
			}
		}
		for _, w := range cmd.Writes {
			if c.lock(w.Key).heldByOther(cmd.TxnID) {
				return Result{Conflict: fmt.Sprintf("key %q is locked by another transaction", w.Key)}
			}
		}
		for _, r := range cmd.Reads {
			l := c.lock(r.Key)
			l.Readers = append(l.Readers, cmd.TxnID)
		}
		for _, w := range cmd.Writes {
			c.lock(w.Key).Writer = cmd.TxnID
		}
		c.flushLocks()
		rec, _ := json.Marshal(cmd)
		c.b.Put(prefixed(pfxPrepared, []byte(cmd.TxnID)), rec)
		return Result{OK: true}

	case OpResolve:
		v, ok := c.get(prefixed(pfxPrepared, []byte(cmd.TxnID)))
		if !ok {
			return Result{OK: true} // already resolved
		}
		var p Command
		if err := json.Unmarshal(v, &p); err != nil {
			return Result{Conflict: "corrupt prepare record"}
		}
		if cmd.Commit {
			for _, w := range p.Writes {
				c.write(w, cmd.Ts)
			}
		}
		for _, r := range p.Reads {
			l := c.lock(r.Key)
			l.Readers = removeString(l.Readers, p.TxnID)
		}
		for _, w := range p.Writes {
			if l := c.lock(w.Key); l.Writer == p.TxnID {
				l.Writer = ""
			}
		}
		c.flushLocks()
		c.b.Delete(prefixed(pfxPrepared, []byte(cmd.TxnID)))
		return Result{OK: true}

	case OpDecide:
		key := prefixed(pfxTxn, []byte(cmd.TxnID))
		if v, ok := c.get(key); ok {
			var rec TxnRecord
			json.Unmarshal(v, &rec)
			return Result{OK: true, Status: rec.Status}
		}
		rec, _ := json.Marshal(TxnRecord{Status: cmd.Status, Ts: cmd.Ts})
		c.b.Put(key, rec)
		return Result{OK: true, Status: cmd.Status}

	case OpGC:
		c.b.Delete(prefixed(pfxTxn, []byte(cmd.TxnID)))
		return Result{OK: true}
	}
	return Result{Conflict: "unknown op " + string(cmd.Op)}
}

func removeString(s []string, v string) []string {
	out := s[:0]
	for _, x := range s {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}

// Get reads the committed value of key.
func (f *FSM) Get(key []byte) (Value, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var out Value
	v, ok, err := f.db.Get(prefixed(pfxData, key))
	if err != nil {
		return out, err
	}
	if ok {
		out.Found = true
		if out.Version, out.Value, err = decodeVersioned(v); err != nil {
			return out, err
		}
	}
	lv, ok, err := f.db.Get(prefixed(pfxIntent, key))
	if err != nil {
		return out, err
	}
	if ok {
		var l lock
		json.Unmarshal(lv, &l)
		out.Locked = l.Writer != ""
	}
	return out, nil
}

func prefixEnd(p byte, end []byte) []byte {
	if end == nil {
		return []byte{p + 1}
	}
	return prefixed(p, end)
}

// Scan returns committed key/values in [start, end) (nil end = unbounded),
// and whether any key in the range carries a pending write intent.
func (f *FSM) Scan(start, end []byte, limit int) ([]KV, bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var out []KV
	it := f.db.NewIterator(prefixed(pfxData, start), prefixEnd(pfxData, end))
	for ; it.Valid() && (limit <= 0 || len(out) < limit); it.Next() {
		ver, val, err := decodeVersioned(it.Value())
		if err != nil {
			it.Close()
			return nil, false, err
		}
		out = append(out, KV{Key: bytes.Clone(it.Key()[1:]), Value: bytes.Clone(val), Version: ver})
	}
	if err := it.Close(); err != nil {
		return nil, false, err
	}
	// Intents are rare (only in-flight 2PC transactions), so scanning them
	// separately is cheap. This also catches in-flight inserts.
	locked := false
	lit := f.db.NewIterator(prefixed(pfxIntent, start), prefixEnd(pfxIntent, end))
	for ; lit.Valid(); lit.Next() {
		var l lock
		json.Unmarshal(lit.Value(), &l)
		if l.Writer != "" {
			locked = true
			break
		}
	}
	return out, locked, lit.Close()
}

// Prepared lists transactions prepared on this shard and not yet resolved.
func (f *FSM) Prepared() ([]Command, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var out []Command
	it := f.db.NewIterator([]byte{pfxPrepared}, []byte{pfxPrepared + 1})
	for ; it.Valid(); it.Next() {
		var c Command
		if err := json.Unmarshal(it.Value(), &c); err == nil {
			out = append(out, c)
		}
	}
	return out, it.Close()
}

// Snapshot serializes every key in the shard (data, intents, records).
func (f *FSM) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var buf []byte
	it := f.db.NewIterator(nil, nil)
	for ; it.Valid(); it.Next() {
		buf = binary.AppendUvarint(buf, uint64(len(it.Key())))
		buf = append(buf, it.Key()...)
		buf = binary.AppendUvarint(buf, uint64(len(it.Value())))
		buf = append(buf, it.Value()...)
	}
	return buf, it.Close()
}

// Restore replaces the shard's contents with a snapshot. The applied-index
// key is removed first and written last, so a crash mid-restore leaves
// AppliedIndex at 0 and Raft restores again on restart.
func (f *FSM) Restore(index uint64, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.db.Delete(keyApplied); err != nil {
		return err
	}
	b := storage.NewBatch()
	flush := func(force bool) error {
		if b.Len() > 0 && (force || b.Size() > 1<<20) {
			if err := f.db.Write(b); err != nil {
				return err
			}
			b = storage.NewBatch()
		}
		return nil
	}
	it := f.db.NewIterator(nil, nil)
	for ; it.Valid(); it.Next() {
		b.Delete(bytes.Clone(it.Key()))
		if err := flush(false); err != nil {
			it.Close()
			return err
		}
	}
	if err := it.Close(); err != nil {
		return err
	}
	if err := flush(true); err != nil {
		return err
	}
	for len(data) > 0 {
		k, n := binary.Uvarint(data)
		if n <= 0 || uint64(len(data)-n) < k {
			return fmt.Errorf("kv: corrupt snapshot")
		}
		key := data[n : n+int(k)]
		data = data[n+int(k):]
		vl, n := binary.Uvarint(data)
		if n <= 0 || uint64(len(data)-n) < vl {
			return fmt.Errorf("kv: corrupt snapshot")
		}
		val := data[n : n+int(vl)]
		data = data[n+int(vl):]
		if !bytes.Equal(key, keyApplied) {
			b.Put(key, val)
		}
		if err := flush(false); err != nil {
			return err
		}
	}
	var idx [8]byte
	binary.BigEndian.PutUint64(idx[:], index)
	b.Put(keyApplied, idx[:])
	if err := flush(true); err != nil {
		return err
	}
	f.applied.Store(index)
	return nil
}
