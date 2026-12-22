package cluster

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func benchCluster(b *testing.B) *LocalCluster {
	lc, err := StartLocal(b.TempDir(), LocalOptions{Nodes: 3, Shards: 8})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(lc.Stop)
	return lc
}

// BenchmarkReplicatedPut measures a Raft-replicated single-key write
// (majority ack) from many concurrent clients.
func BenchmarkReplicatedPut(b *testing.B) {
	r := benchCluster(b).Node("n1").Router()
	var i atomic.Int64
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			k := []byte(fmt.Sprintf("k%d", i.Add(1)))
			if err := r.Put(ctx, nil, k, []byte("value")); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkStrongGet measures a linearizable (ReadIndex) point read.
func BenchmarkStrongGet(b *testing.B) {
	r := benchCluster(b).Node("n1").Router()
	ctx := context.Background()
	for i := 0; i < 1000; i++ {
		r.Put(ctx, nil, []byte(fmt.Sprintf("k%d", i)), []byte("value"))
	}
	b.SetParallelism(16)
	b.ResetTimer()
	var i atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := r.Get(ctx, nil, []byte(fmt.Sprintf("k%d", i.Add(1)%1000))); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkCrossShardTxn measures a two-key read-modify-write transaction
// whose keys live on different shards (two-phase commit).
func BenchmarkCrossShardTxn(b *testing.B) {
	lc := benchCluster(b)
	r := lc.Node("n1").Router()
	topo := lc.Node("n1").Topology()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var pairs [][2]string
	for i := 0; len(pairs) < 64; i++ {
		a, c := fmt.Sprintf("a%d", i), fmt.Sprintf("b%d", i)
		if topo.ShardFor([]byte(a)) != topo.ShardFor([]byte(c)) {
			pairs = append(pairs, [2]string{a, c})
			r.Put(ctx, nil, []byte(a), b64(1000))
			r.Put(ctx, nil, []byte(c), b64(1000))
		}
	}
	var i atomic.Int64
	b.SetParallelism(8)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p := pairs[i.Add(1)%int64(len(pairs))]
			if err := transfer(ctx, r, p[0], p[1], 1); err != nil {
				b.Fatal(err)
			}
		}
	})
}
