# chakreDB

## What it is

chakreDB is a distributed SQL database written from scratch in Go. Data is
stored in an LSM-tree storage engine and split into shards with consistent
hashing, with replicas spread across regions. Each shard runs its own Raft
group. Transactions stay ACID even when they span shards, and timestamps come
from hybrid logical clocks. The SQL layer speaks the PostgreSQL wire protocol,
so you can connect with `psql`.

The quickest way to see it is the demo, which runs a whole cluster in one
process:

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

## Dependencies

There are no third-party Go modules. Everything is built on the standard
library, so the only thing you need to fetch is Go itself.

To build and run it:

- Go 1.26.4 or newer (the version in `go.mod`)
- `make`, for the build, test and demo targets
- `bash`, for `scripts/cluster.sh`, which runs a multi-process cluster

Optional:

- `psql` or another Postgres client, to run SQL against it
- `curl`, for the HTTP API examples

## Architecture

```
            psql / drivers          HTTP JSON API          chakrecli
                  │ pgwire               │ /sql /kv /scan       │
┌─────────────────▼──────────────────────▼──────────────────────▼────────────┐
│ SQL LAYER        lexer → parser → planner → executor          internal/sql │
│                  PK lookup · index scan · full scan · hash join · GROUP BY │
├────────────────────────────────────────────────────────────────────────────┤
│ TRANSACTIONS     OCC read set · buffered writes · 1PC / 2PC · resolver     │
│ & ROUTING        latency-aware replica choice · leader hints · HLC         │
│                                                          internal/cluster  │
├────────────────────────────────────────────────────────────────────────────┤
│ CONSENSUS        one Raft group per shard: pre-vote, ReadIndex,            │
│                  check-quorum, snapshots, InstallSnapshot  internal/raft   │
├────────────────────────────────────────────────────────────────────────────┤
│ STATE MACHINE    versioned KV · write intents · txn records  internal/kv   │
├────────────────────────────────────────────────────────────────────────────┤
│ STORAGE          WAL → skiplist memtable → SSTables (bloom + index)        │
│                  leveled compaction L0–L3          internal/storage        │
└────────────────────────────────────────────────────────────────────────────┘
  sharding: keys → shards and shards → nodes via consistent hashing   internal/ring
```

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

## What's next

Right now the cluster layout is fixed. Shards, replica placement and the list
of nodes all come from the config file, and none of it changes while the
cluster is running. Making that dynamic is the biggest thing on my list: Raft
membership changes so nodes can join and leave a live cluster, shards that
split when they grow too big (and merge when they shrink), and rebalancing
that actually moves data between nodes. The ring already works out where keys
should go when the set of nodes changes. What's missing is moving them there.

Other things I want to get to:
- **Prepared statements.** The Postgres server only handles the simple query
  protocol. Many drivers use the extended protocol by default, so supporting
  it would open chakreDB up to a lot more clients.
- **A cost-based planner.** Plans are picked by fixed rules today: primary key
  lookup, then a secondary index, then a full scan. With table statistics and
  a cost model it could make better choices, especially for joins.
- **Chunked snapshots.** A follower that falls far behind gets the whole
  snapshot in one message. That's fine up to a few hundred MB per shard, but
  streaming it in chunks would remove the limit.
- **Tracing.** Prometheus metrics cover the basics, but following one
  transaction across shards and nodes needs real distributed tracing,
  probably OpenTelemetry.
