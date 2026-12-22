# chakreDB

A distributed SQL database written from scratch in Go: an LSM-tree storage
engine, Raft consensus for each shard, distributed ACID transactions, hybrid
logical clocks, consistent-hash sharding across regions, and a SQL layer that
speaks the PostgreSQL wire protocol. Apart from the Go standard library it has
no dependencies.

```
$ make demo                                   # 5 nodes, 8 shards, 4 regions, one process
$ psql -h 127.0.0.1 -p 26257
chakredb=> CREATE TABLE users (id INT PRIMARY KEY, name TEXT, region TEXT);
chakredb=> INSERT INTO users VALUES (1, 'ada', 'us-east'), (2, 'grace', 'eu-west');
chakredb=> EXPLAIN SELECT name FROM users WHERE id IN (1, 2);
                       QUERY PLAN
---------------------------------------------------------
 Project 1 column(s)
   Filter id IN (1, 2)
     PointLookup users [id=1 → shard 8; id=2 → shard 3]
```

## Architecture

```
            psql / drivers          HTTP JSON API          chakrecli
                  │ pgwire               │ /sql /kv /scan       │
┌─────────────────▼──────────────────────▼──────────────────────▼──────────┐
│ SQL LAYER        lexer → parser → planner → executor           internal/sql │
│                  PK lookup · index scan · full scan · hash join · GROUP BY │
├──────────────────────────────────────────────────────────────────────────┤
│ TRANSACTIONS     OCC read set · buffered writes · 1PC / 2PC · resolver    │
│ & ROUTING        latency-aware replica choice · leader hints · HLC        │
│                                                          internal/cluster │
├──────────────────────────────────────────────────────────────────────────┤
│ CONSENSUS        one Raft group per shard: pre-vote, ReadIndex,           │
│                  check-quorum, snapshots, InstallSnapshot  internal/raft  │
├──────────────────────────────────────────────────────────────────────────┤
│ STATE MACHINE    versioned KV · write intents · txn records  internal/kv  │
├──────────────────────────────────────────────────────────────────────────┤
│ STORAGE          WAL → skiplist memtable → SSTables (bloom + index)       │
│                  leveled compaction L0–L3          internal/storage       │
└──────────────────────────────────────────────────────────────────────────┘
  sharding: keys → shards and shards → nodes via consistent hashing   internal/ring
```

| Package | What it does |
|---|---|
| [internal/storage](internal/storage) | LSM-tree engine. Every write is appended to a CRC-framed WAL and fsynced before it goes into the memtable. The memtable is a skiplist with one writer and lock-free readers. Full memtables are flushed to immutable SSTables made of 4 KB checksummed blocks, an index block and a bloom filter (10 bits/key, ~1% false positives). A background goroutine runs leveled compaction with a rate limiter, merging L0→L1 and Ln→Ln+1 and dropping tombstones when no deeper level overlaps. Reads and iterators pin a ref-counted version, so compaction never deletes a file someone is reading. |
| [internal/raft](internal/raft) | Raft implemented from scratch: leader election with randomized timeouts and **pre-vote**, log replication with fast conflict backtracking, **check-quorum** so an isolated leader steps down, **ReadIndex** for linearizable reads, snapshot-based log compaction, and `InstallSnapshot` for followers that fall behind. Term, vote, log and snapshots are persisted and survive crashes. |
| [internal/kv](internal/kv) | The state machine each shard replicates. It stores versioned values and implements the shard-side halves of the transaction protocols: 1PC commit, 2PC prepare/resolve with read and write intents, and a first-writer-wins transaction record. The applied Raft index is written in the same atomic batch as the data, so a restart never re-applies an entry. |
| [internal/cluster](internal/cluster) | Topology, the RPC transport (net/rpc, carrying HLC timestamps on every message), the router and the transaction coordinator. |
| [internal/hlc](internal/hlc) | Hybrid logical clocks: a 48-bit physical part and a 16-bit logical counter packed into a uint64, with a guard on maximum clock offset. |
| [internal/ring](internal/ring) | Consistent hashing with virtual nodes. Replica placement spreads replicas across regions. |
| [internal/sql](internal/sql) | SQL lexer, recursive-descent parser, planner and executor. |
| [internal/pgwire](internal/pgwire) | PostgreSQL v3 wire protocol (simple query flow). Errors carry proper SQLSTATE codes, e.g. `40001` for serialization failures. |
| [internal/server](internal/server) | HTTP API: KV, SQL sessions, `/status`, and Prometheus `/metrics`. |
| [internal/metrics](internal/metrics) | A small Prometheus text-format registry: counters, gauges and histograms. |

### Sharding and replication

Keys are hashed onto a ring of shards (64 virtual nodes per shard). Each shard
is then placed on a ring of nodes with **256 virtual nodes per node**. Walking
that ring, the first pass picks nodes in distinct regions and a second pass
fills in if there aren't enough, so a shard with 3 replicas lands in 3
regions whenever 3 are available. Every node derives the same placement from
the cluster config. Each shard runs its own Raft group, so consensus cost
grows with the number of shards rather than the size of the cluster.

### Consistency levels

Set per session with `SET consistency = strong | causal | eventual`, or per
HTTP request with `?consistency=`.

| Level | Served by | Guarantee |
|---|---|---|
| `strong` (default) | shard leader, after a ReadIndex heartbeat round | Linearizable |
| `causal` | nearest replica that has applied the session's causal token | Read-your-writes and monotonic reads, including across nodes. The token is a per-shard Raft index, carried in the `X-Causal-Token` header over HTTP. |
| `eventual` | nearest replica by measured RTT | May be stale; lowest latency |

"Nearest" uses a smoothed RTT, refreshed by a ping every second. Use
`chakredb demo --latency` to inject realistic inter-region delays and watch
the routing pick nearby replicas.

### Transactions

Transactions use **optimistic concurrency control**. Reads go to shard
leaders and record the version they saw. Writes are buffered on the client
and nothing is locked during execution. At commit:

- **Read-only:** every read and range scan is repeated and must return
  identical versions (a "double collect"). This proves there was a single
  instant when all the reads were current at once, so the snapshot is
  consistent and phantom-free without taking any locks.
- **One shard:** one Raft command validates the read versions and applies the
  writes atomically (1PC).
- **Several shards:** two-phase commit.
  1. *Prepare*: each shard validates its reads and places read/write intents,
     through Raft.
  2. *Decide*: the outcome is written to a transaction record on an anchor
     shard, through Raft. The first decision written wins.
  3. *Resolve*: each shard applies or discards its intents.

  If a coordinator crashes, the shard leader's **resolver** finds stale
  prepares and tries to record "aborted" on the anchor shard. Because the
  first decision wins, it either aborts the transaction or picks up the
  existing "committed" decision and rolls the transaction forward.

Versions only ever increase per key (`max(hlc_ts, prev+1)`), so validation
can't be fooled by HLC timestamps that tie across nodes. Conflicts surface as
SQLSTATE `40001`. Autocommit statements retry automatically with jittered
backoff. Commands that aren't idempotent are never resent once they may have
been delivered; if the outcome is unknown, the client gets an explicit
"ambiguous result" error instead of risking a double apply.

## Running it

```bash
make build          # bin/chakredb, bin/chakrecli
make demo           # whole cluster in one process (HTTP :9080+, Postgres :26257+)

# or a real multi-process cluster with fsync, see deploy/cluster.json
scripts/cluster.sh start
psql -h 127.0.0.1 -p 5441
scripts/cluster.sh kill n1      # SIGKILL a node; the cluster keeps serving
scripts/cluster.sh restart n1   # it recovers from its WAL and Raft log
scripts/cluster.sh stop
```

HTTP API:

```bash
curl -X PUT localhost:9080/kv/greeting -d 'hello'                 # returns X-Causal-Token
curl 'localhost:9083/kv/greeting?consistency=causal' -H 'X-Causal-Token: 7:9'
curl 'localhost:9080/scan?start=a&end=z&limit=10'
curl -X POST localhost:9080/sql -d '{"query":"SELECT count(*) FROM users"}'
curl localhost:9080/status      # Raft state of every node, shard map, RTTs, p50/p95/p99
curl localhost:9080/metrics     # Prometheus
```

### SQL supported

- `CREATE TABLE` with a primary key, `NOT NULL`, and types INT, FLOAT, TEXT, BOOL; `DROP TABLE`; `CREATE INDEX`
- `INSERT` (multi-row), `UPDATE`, and `DELETE`, with secondary indexes kept up to date
- `SELECT` with `WHERE`, inner and cross `JOIN`s, `GROUP BY` / `HAVING`, aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT(DISTINCT …)`), `ORDER BY`, `LIMIT` / `OFFSET`, `DISTINCT`
- Operators and functions: `LIKE`, `IN`, `BETWEEN`, `IS [NOT] NULL`, arithmetic, `||`, `UPPER`, `LOWER`, `LENGTH`, `ABS`, `COALESCE`
- `BEGIN` / `COMMIT` / `ROLLBACK`, with Postgres aborted-transaction semantics; `EXPLAIN`; `SHOW TABLES | CLUSTER | CONSISTENCY`; `DESCRIBE`

The planner uses a primary-key point lookup (one shard per key) when it can,
then an equality lookup on a secondary index, and otherwise a full scan of
every shard in parallel with a merge-sort. An equality `ON` clause becomes a
hash join; anything else is a nested loop.

## Testing

```bash
make test-race   # every package under the race detector
make chaos       # Jepsen-style test (below)
make fuzz        # native Go fuzzing of the SQL parser and WAL batch decoder
make bench
```

- **Chaos test** ([cluster_test.go](internal/cluster/cluster_test.go)):
  6 clients run concurrent cross-shard bank transfers on a 5-node cluster. A
  nemesis cycles through isolating a node, splitting the cluster 2/3, skewing
  clocks by ±200 ms, and crash-restarting a node. Throughout, read-only
  snapshot transactions check that the total balance never changes
  (atomicity and isolation), and after healing the final total must match
  (no committed write lost or applied twice). A typical run commits about
  9,000 transfers with zero invariant violations.
- **Raft tests**: elections, failover, an isolated leader refusing to serve
  linearizable reads, discarding uncommitted divergent entries, catching up
  through a snapshot, and recovery after restart.
- **Property-based storage test**: random puts, deletes, gets and restarts
  checked against a plain Go map. Also covered: a torn WAL tail, block
  corruption caught by checksums, and concurrent iterators running alongside
  compaction.
- **Crash recovery**: coordinator crashes at both 2PC failure points are
  recovered by the resolver.

## Benchmarks

`make bench` on an Apple M4 laptop. Storage numbers are single-threaded. The
cluster numbers come from a 3-node, 8-shard cluster running in one process
over loopback TCP, driven by many concurrent clients, so they measure
throughput rather than single-request latency. **fsync was off** for these
runs; with `sync_writes: true`, write throughput is limited by the disk's
flush latency.

| Benchmark | Result |
|---|---|
| LSM put (100 B values, WAL + memtable) | ~380k ops/s (2.6 µs/op) |
| LSM point get (200k keys, after flush) | ~560k ops/s (1.8 µs/op) |
| LSM get of a missing key (rejected by bloom filter) | 86 ns/op |
| Raft-replicated single-key write (majority ack) | ~96k ops/s |
| Linearizable point read (ReadIndex, concurrent reads share heartbeat rounds) | ~560k ops/s |
| Cross-shard read-modify-write transaction (2PC) | ~8.7k txn/s |

## Differences from the reference design

These are deliberate scope decisions:

- **Transport**: Go's `net/rpc` with gob encoding instead of gRPC, which keeps
  the build free of dependencies and code generation.
- **Parser**: hand-written recursive descent with precedence climbing, not a
  generated LALR parser.
- **Planner**: rule-based (PK lookup, then index, then scan). There are no
  table statistics or cost model yet.
- **Topology is static**: shards, placement and membership come from the
  config. Raft membership changes (joint consensus), automatic shard
  splitting and merging, and online rebalancing are not implemented. The ring
  keeps remapping to about 1/N of keys when nodes change, but data is not
  moved yet.
- **No CRDTs or vector clocks**: every write goes through its shard's Raft
  leader, so replicas never accept conflicting concurrent writes that would
  need merging. "Eventual" here means a follower read that may be stale, not
  writes accepted on several replicas.
- **Range scans in read-write transactions** are not protected against
  phantoms (point reads are fully validated). Read-only transactions are
  validated, ranges included.
- **Observability**: Prometheus metrics only; there's no OpenTelemetry
  tracing.
- **Postgres protocol**: only the simple query protocol is supported, not the
  extended (prepared statement) protocol.
- **Snapshots** go out as a single in-memory message, which is fine for
  shards up to a few hundred MB.
