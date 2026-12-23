# chakreDB

## What it is

chakreDB is a distributed SQL database I wrote from scratch in Go. It stores
data in an LSM tree, splits it into shards with consistent hashing, and keeps
copies of every shard in different regions. Each shard is its own Raft group.
Transactions stay ACID even when they touch several shards, and timestamps
come from hybrid logical clocks. On top of all that sits a SQL layer that
speaks the Postgres wire protocol, so you can point `psql` straight at it.

The easiest way to try it is the demo, which runs a whole cluster inside one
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

Nothing beyond Go itself. There are no third-party modules, just the standard
library.

You'll need:

- Go 1.26.4 or newer (that's what `go.mod` asks for)
- `make`, for building, testing and the demo
- `bash`, if you want to run a multi-process cluster with `scripts/cluster.sh`

Nice to have:

- `psql`, for running SQL against it
- `curl`, for poking at the HTTP API

## Architecture

```mermaid
flowchart TB
    pg["psql / Postgres clients"] -->|pgwire| SQL
    cli["chakrecli"] -->|"HTTP /sql"| SQL
    http["HTTP clients"] -->|"/sql"| SQL
    http -->|"/kv · /scan"| Router

    subgraph node["Every node"]
        SQL["<b>SQL layer</b><br/>parse → plan → execute"]
        Txn["<b>Transaction coordinator</b><br/>OCC · 1PC / 2PC · resolver"]
        Router["<b>Router</b><br/>latency-aware routing<br/>leader hints · HLC"]
        Ring["<b>Ring</b><br/>keys → shards → nodes"]
        SQL --> Txn
        SQL --> Router
        Txn --> Router
        Ring -.-> Router
    end

    Router -->|"net/rpc"| shard

    subgraph shard["Each shard: a Raft group with replicas in different regions"]
        direction LR
        Raft["<b>Raft</b><br/>pre-vote · ReadIndex<br/>check-quorum · snapshots"]
        KV["<b>KV state machine</b><br/>versioned values<br/>write intents · txn records"]
        LSM["<b>LSM storage</b><br/>WAL, memtable, SSTables<br/>leveled compaction"]
        Raft --> KV --> LSM
    end
```

### Sharding and replication

Keys get hashed onto a ring of shards, with 64 virtual nodes per shard. Shards
are then placed on a second ring, this one made of nodes, with **256 virtual
nodes per node**. To pick a shard's replicas, chakreDB walks that ring and
takes nodes from regions it hasn't used yet. Only when it runs out of new
regions does it go around again and fill in with whatever's left. So with 3
replicas and at least 3 regions, every shard ends up in 3 different regions.
Nodes don't have to agree on any of this at runtime: each one works out the
same placement from the cluster config. And since every shard has its own
Raft group, the cost of consensus grows with the number of shards, not with
the size of the cluster.

### Consistency levels

You pick a consistency level per session with
`SET consistency = strong | causal | eventual`, or per HTTP request with
`?consistency=`.

| Level | Who answers | What you get |
|---|---|---|
| `strong` (default) | the shard leader, after a ReadIndex heartbeat round | Linearizable reads |
| `causal` | the nearest replica that has caught up to your session's causal token | You always see your own writes (read-your-writes), and reads never go backwards (monotonic reads), even if you switch nodes. The token is a per-shard Raft index; over HTTP it travels in the `X-Causal-Token` header. |
| `eventual` | the nearest replica, by measured round-trip time | The fastest option, but the answer might be stale |

"Nearest" comes from a smoothed round-trip time that each node refreshes with
a ping every second. Run `chakredb demo --latency` to add simulated delays
between regions and you can watch the router pick nearby replicas.

![Read latency and missed writes at each consistency level, from a client in each region](docs/read-latency.svg)

*Each row is the same test repeated 200 times: a client in that region writes
a key, then immediately reads it back. It runs on the same cluster as
`chakredb demo --latency`.*

- **Strong** is the slow, safe option. Every read goes through the shard's
  leader and waits for a ReadIndex heartbeat round, so you pay roughly 170 to
  290 ms at the median no matter which region you're in.
- **Eventual** is fast, usually under a millisecond, because the nearest
  replica answers right away. The catch is that the replica often hasn't seen
  your write yet. From us-east that happened 9% of the time. From ap-south,
  which didn't have a single shard leader in this run, it was 65%.
- **Causal** never missed a write. Close to the leaders it's as fast as
  eventual. Farther away it waits for a nearby replica to catch up, which cost
  about 120 ms at the median from ap-south.

The numbers move around a bit between runs, since Raft elections decide where
the leaders end up. To measure it yourself, run `make chart` and give it
about 12 minutes. The raw numbers are in
[docs/read-latency.json](docs/read-latency.json).

### Transactions

Transactions use **optimistic concurrency control**, so nothing gets locked
while one is running. Reads go to the shard leaders and remember which version
they saw, and writes wait in a buffer on the client until commit. What
happens at commit depends on the transaction:

- **Read-only:** every read and range scan runs a second time, and the
  versions have to match the first pass exactly (a "double collect"). If they
  do, there was a single moment when all of those reads were true at once, so
  you get a consistent, phantom-free snapshot without taking any locks.
- **One shard:** a single Raft command checks the read versions and applies
  the writes atomically (1PC).
- **Several shards:** two-phase commit.
  1. *Prepare:* each shard checks its reads and places read and write
     intents, through Raft.
  2. *Decide:* the outcome goes into a transaction record on an anchor shard,
     also through Raft. Whichever decision is written first wins.
  3. *Resolve:* each shard applies or throws away its intents.

  If the coordinator crashes partway through, a **resolver** on the shard
  leader notices the stale prepares and tries to write "aborted" to the anchor
  shard. Since the first decision always wins, one of two things happens:
  either the abort lands and the transaction is rolled back, or a "committed"
  decision was already there and the resolver finishes the transaction
  instead.

Versions for a key only ever go up (`max(hlc_ts, prev+1)`), so two nodes
handing out the same HLC timestamp can't trick validation. When transactions
conflict you get SQLSTATE `40001`, and autocommit statements retry on their
own with jittered backoff. A command that isn't idempotent is never sent
again once it might have been delivered. If the outcome is unknown, you get
an explicit "ambiguous result" error instead of the risk of it being applied
twice.

## Running it

`make demo` is the quickest way in. For something closer to a real
deployment, `scripts/cluster.sh` starts five separate processes using
[deploy/cluster.json](deploy/cluster.json), with fsync turned on. You can
kill a node, watch the others keep serving, then bring it back and let it
recover from its WAL and Raft log.

```bash
make build          # builds bin/chakredb and bin/chakrecli
make demo           # the whole cluster in one process (HTTP on :9080+, Postgres on :26257+)

scripts/cluster.sh start
psql -h 127.0.0.1 -p 5441
scripts/cluster.sh kill n1      # SIGKILL a node; the others keep serving
scripts/cluster.sh restart n1   # it comes back from its WAL and Raft log
scripts/cluster.sh stop
```

Every node also has an HTTP API. With the demo running, you can write a key
on one node and read it back from another (port 9083 is n4), passing along
the causal token the write gave you (the `7:9` below is just an example):

```bash
curl -X PUT localhost:9080/kv/greeting -d 'hello'                 # the response includes an X-Causal-Token
curl 'localhost:9083/kv/greeting?consistency=causal' -H 'X-Causal-Token: 7:9'
curl 'localhost:9080/scan?start=a&end=z&limit=10'
curl -X POST localhost:9080/sql -d '{"query":"SELECT count(*) FROM users"}'
curl localhost:9080/status      # Raft state of every node, the shard map, RTTs, p50/p95/p99
curl localhost:9080/metrics     # Prometheus
```

### What SQL works

Here's what the SQL layer handles today:

- `CREATE TABLE` with a primary key, `NOT NULL`, and the types INT, FLOAT, TEXT and BOOL; `DROP TABLE`; `CREATE INDEX`
- `INSERT` (including multi-row), `UPDATE` and `DELETE`, with secondary indexes kept up to date
- `SELECT` with `WHERE`, inner and cross `JOIN`s, `GROUP BY` / `HAVING`, aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT(DISTINCT …)`), `ORDER BY`, `LIMIT` / `OFFSET` and `DISTINCT`
- Operators and functions: `LIKE`, `IN`, `BETWEEN`, `IS [NOT] NULL`, arithmetic, `||`, `UPPER`, `LOWER`, `LENGTH`, `ABS`, `COALESCE`
- `BEGIN` / `COMMIT` / `ROLLBACK`. Just like in Postgres, once a statement fails inside a transaction, everything after it is refused until the transaction ends.
- `EXPLAIN`, `SHOW TABLES | CLUSTER | CONSISTENCY` and `DESCRIBE`

The planner keeps things simple. If the query pins down the primary key, it
goes straight to the shard that owns each key. If not, it looks for an
equality match on a secondary index. Failing both, it scans every shard in
parallel and merge-sorts the results. A join with an equality `ON` clause
becomes a hash join, and anything else falls back to a nested loop.

## Testing

```bash
make test-race   # every package under the race detector
make chaos       # the Jepsen-style test described below
make fuzz        # Go's built-in fuzzing on the SQL parser and the WAL batch decoder
make bench
```

Most of the tests are about things going wrong:

- **Chaos test** ([cluster_test.go](internal/cluster/cluster_test.go)): six
  clients keep moving money between accounts on different shards of a 5-node
  cluster while a nemesis makes trouble. It isolates a node, splits the
  cluster 2/3, skews clocks by ±200 ms and crash-restarts a node, over and
  over. The whole time, read-only snapshot transactions check that the total
  balance never changes, which would catch atomicity and isolation bugs. Once
  everything heals, the final total has to match too, so no committed
  transfer was lost or applied twice. A typical run commits about 9,000
  transfers without a single violation.
- **Raft tests:** elections, failover, an isolated leader refusing to serve
  linearizable reads, throwing away uncommitted entries that diverged,
  catching up from a snapshot, and recovering after a restart.
- **Property-based storage test:** random puts, deletes, gets and restarts,
  checked against a plain Go map. Separate tests cover a torn WAL tail, block
  corruption (the checksums catch it), and iterators running while compaction
  is going on.
- **Crash recovery:** the tests crash the coordinator at both points where
  2PC can fail, and the resolver has to clean up after it each time.

## Benchmarks

These numbers come from `make bench` on an Apple M4 laptop. The storage
benchmarks are single-threaded. The cluster ones run a 3-node, 8-shard
cluster in one process over loopback TCP with lots of concurrent clients, so
they measure throughput, not how long a single request takes. One big
caveat: **fsync was off**. With `sync_writes: true`, write throughput is
limited by how fast your disk can flush.

| Benchmark | Result |
|---|---|
| LSM put (100 B values, WAL + memtable) | ~380k ops/s (2.6 µs/op) |
| LSM point get (200k keys, after a flush) | ~560k ops/s (1.8 µs/op) |
| LSM get of a missing key (the bloom filter rejects it) | 86 ns/op |
| Raft-replicated single-key write (majority ack) | ~96k ops/s |
| Linearizable point read (ReadIndex; concurrent reads share heartbeat rounds) | ~560k ops/s |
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

## License

chakreDB is released under the [MIT License](LICENSE). In short, you can use,
copy, change and share it, including commercially, as long as you keep the
copyright notice. See [opensource.org/license/mit](https://opensource.org/license/mit)
for more on what that means.
