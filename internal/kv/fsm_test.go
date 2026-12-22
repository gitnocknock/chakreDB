package kv

import (
	"encoding/json"
	"testing"

	"chakredb/internal/storage"
)

func newFSM(t *testing.T) *FSM {
	db, err := storage.Open(t.TempDir(), storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	f, err := NewFSM(db)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

var idx uint64

func apply(f *FSM, c Command) Result {
	data, _ := json.Marshal(c)
	idx++
	return f.Apply(idx, data).(Result)
}

func TestOCCValidation(t *testing.T) {
	f := newFSM(t)
	k := []byte("x")
	if r := apply(f, Command{Op: OpCommit, Ts: 10, Writes: []Write{{Key: k, Value: []byte("1")}}}); !r.OK {
		t.Fatal(r)
	}
	v, _ := f.Get(k)
	// A stale read version must fail validation.
	if r := apply(f, Command{Op: OpCommit, Ts: 20, Reads: []Read{{Key: k, Version: v.Version - 1}}, Writes: []Write{{Key: k, Value: []byte("2")}}}); r.OK {
		t.Fatal("stale read committed")
	}
	if r := apply(f, Command{Op: OpCommit, Ts: 20, Reads: []Read{{Key: k, Version: v.Version}}, Writes: []Write{{Key: k, Value: []byte("2")}}}); !r.OK {
		t.Fatal(r)
	}
	v2, _ := f.Get(k)
	if v2.Version <= v.Version || string(v2.Value) != "2" {
		t.Fatalf("bad version progression %d -> %d", v.Version, v2.Version)
	}
}

func TestPrepareLocksAndResolve(t *testing.T) {
	f := newFSM(t)
	k := []byte("acct")
	apply(f, Command{Op: OpCommit, Ts: 1, Writes: []Write{{Key: k, Value: []byte("100")}}})
	v, _ := f.Get(k)
	if r := apply(f, Command{Op: OpPrepare, TxnID: "t1", Ts: 5, Reads: []Read{{Key: k, Version: v.Version}}, Writes: []Write{{Key: k, Value: []byte("50")}}}); !r.OK {
		t.Fatal(r)
	}
	if g, _ := f.Get(k); !g.Locked || string(g.Value) != "100" {
		t.Fatal("expected locked key showing committed value")
	}
	// Competing writers conflict with the intent.
	if r := apply(f, Command{Op: OpCommit, Ts: 6, Writes: []Write{{Key: k, Value: []byte("0")}}}); r.OK {
		t.Fatal("write through intent")
	}
	if r := apply(f, Command{Op: OpPrepare, TxnID: "t2", Ts: 6, Writes: []Write{{Key: k, Value: []byte("0")}}}); r.OK {
		t.Fatal("conflicting prepare")
	}
	apply(f, Command{Op: OpResolve, TxnID: "t1", Ts: 5, Commit: true})
	if g, _ := f.Get(k); g.Locked || string(g.Value) != "50" {
		t.Fatalf("resolve did not apply: %+v", g)
	}
	if p, _ := f.Prepared(); len(p) != 0 {
		t.Fatal("prepare record not removed")
	}
}

func TestDecideFirstWins(t *testing.T) {
	f := newFSM(t)
	if r := apply(f, Command{Op: OpDecide, TxnID: "t", Status: StatusAborted}); r.Status != StatusAborted {
		t.Fatal(r)
	}
	if r := apply(f, Command{Op: OpDecide, TxnID: "t", Status: StatusCommitted}); r.Status != StatusAborted {
		t.Fatal("decision overwritten")
	}
}

func TestSnapshotRestore(t *testing.T) {
	a, b := newFSM(t), newFSM(t)
	for i := 0; i < 50; i++ {
		apply(a, Command{Op: OpCommit, Ts: uint64(i), Writes: []Write{{Key: []byte{byte(i)}, Value: []byte("v")}}})
	}
	apply(b, Command{Op: OpCommit, Ts: 1, Writes: []Write{{Key: []byte("stale"), Value: []byte("x")}}})
	snap, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Restore(a.AppliedIndex(), snap); err != nil {
		t.Fatal(err)
	}
	if v, _ := b.Get([]byte("stale")); v.Found {
		t.Fatal("restore kept stale key")
	}
	kvs, _, _ := b.Scan(nil, nil, 0)
	if len(kvs) != 50 || b.AppliedIndex() != a.AppliedIndex() {
		t.Fatalf("restored %d keys at %d", len(kvs), b.AppliedIndex())
	}
}
