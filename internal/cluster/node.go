package cluster

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"chakredb/internal/hlc"
	"chakredb/internal/kv"
	"chakredb/internal/metrics"
	"chakredb/internal/raft"
	"chakredb/internal/storage"
)

type Options struct {
	DataDir     string
	Logger      *log.Logger
	RPCListener net.Listener // optional pre-bound listener (tests)
	Storage     storage.Options
	// Raft timing overrides; zero values use Raft defaults.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	SnapshotThreshold  uint64
	// Transactions whose prepare records are older than ResolveAge are
	// recovered by the shard leader (coordinator presumed dead).
	ResolveInterval time.Duration
	ResolveAge      time.Duration
}

// Replica is one node's member of a shard's Raft group.
type Replica struct {
	Shard uint32
	Raft  *raft.Raft
	FSM   *kv.FSM
	DB    *storage.DB
}

// Node is a database server process.
type Node struct {
	ID      string
	cfg     *Config
	topo    *Topology
	self    NodeConfig
	opts    Options
	clock   *hlc.Clock
	trans   *Transport
	svc     *Service
	router  *Router
	Metrics *metrics.Registry
	log     *log.Logger

	mu       sync.RWMutex
	replicas map[uint32]*Replica
	rtt      map[string]time.Duration
	conns    map[net.Conn]bool
	ln       net.Listener

	stopped atomic.Bool
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func NewNode(cfg *Config, id string, opts Options) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	topo := NewTopology(cfg)
	self, ok := topo.Node(id)
	if !ok {
		return nil, fmt.Errorf("node %q not in cluster config", id)
	}
	if opts.Logger == nil {
		opts.Logger = log.New(os.Stderr, "["+id+"] ", log.LstdFlags|log.Lmicroseconds)
	}
	if opts.ResolveInterval == 0 {
		opts.ResolveInterval = time.Second
	}
	if opts.ResolveAge == 0 {
		opts.ResolveAge = 5 * time.Second
	}
	if opts.Storage.Logger == nil {
		opts.Storage.Logger = opts.Logger
	}
	opts.Storage.SyncWrites = cfg.SyncWrites
	n := &Node{
		ID:       id,
		cfg:      cfg,
		topo:     topo,
		self:     self,
		opts:     opts,
		clock:    hlc.NewClock(time.Duration(cfg.MaxClockOffsetMs) * time.Millisecond),
		Metrics:  metrics.NewRegistry(),
		log:      opts.Logger,
		replicas: map[uint32]*Replica{},
		rtt:      map[string]time.Duration{},
		conns:    map[net.Conn]bool{},
		stopCh:   make(chan struct{}),
	}
	n.trans = newTransport(n)
	n.svc = &Service{n: n}
	n.router = newRouter(n)
	return n, nil
}

func (n *Node) Router() *Router       { return n.router }
func (n *Node) Topology() *Topology   { return n.topo }
func (n *Node) Clock() *hlc.Clock     { return n.clock }
func (n *Node) Self() NodeConfig      { return n.self }
func (n *Node) Transport() *Transport { return n.trans }
func (n *Node) stopping() bool        { return n.stopped.Load() }

func (n *Node) replica(shard uint32) *Replica {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.replicas[shard]
}

func (n *Node) replicaList() []*Replica {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]*Replica, 0, len(n.replicas))
	for _, r := range n.replicas {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b *Replica) int { return int(a.Shard) - int(b.Shard) })
	return out
}

// Start binds the RPC listener and opens every local replica.
func (n *Node) Start() error {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Node", n.svc); err != nil {
		return err
	}
	ln := n.opts.RPCListener
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", n.self.RPCAddr); err != nil {
			return err
		}
	}
	n.ln = ln
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			n.mu.Lock()
			n.conns[conn] = true
			n.mu.Unlock()
			go func() {
				srv.ServeConn(conn)
				n.mu.Lock()
				delete(n.conns, conn)
				n.mu.Unlock()
			}()
		}
	}()

	for _, shard := range n.topo.ShardsOn(n.ID) {
		if err := n.openReplica(shard); err != nil {
			n.Stop()
			return fmt.Errorf("open shard %d: %w", shard, err)
		}
	}
	n.registerMetrics()
	n.wg.Add(2)
	go n.runResolver()
	go n.runPinger()
	n.log.Printf("node %s (%s) serving %d shard replicas on %s", n.ID, n.self.Region, len(n.replicas), ln.Addr())
	return nil
}

func (n *Node) openReplica(shard uint32) error {
	dir := filepath.Join(n.opts.DataDir, fmt.Sprintf("shard-%03d", shard))
	db, err := storage.Open(filepath.Join(dir, "lsm"), n.opts.Storage)
	if err != nil {
		return err
	}
	fsm, err := kv.NewFSM(db)
	if err != nil {
		db.Close()
		return err
	}
	r, err := raft.New(raft.Config{
		ID:                 n.ID,
		Group:              uint64(shard),
		Peers:              n.topo.Replicas(shard),
		Dir:                filepath.Join(dir, "raft"),
		ElectionTimeoutMin: n.opts.ElectionTimeoutMin,
		ElectionTimeoutMax: n.opts.ElectionTimeoutMax,
		HeartbeatInterval:  n.opts.HeartbeatInterval,
		SnapshotThreshold:  n.opts.SnapshotThreshold,
		Sync:               n.cfg.SyncWrites,
		Logger:             n.log,
	}, fsm, n.trans)
	if err != nil {
		db.Close()
		return err
	}
	n.mu.Lock()
	n.replicas[shard] = &Replica{Shard: shard, Raft: r, FSM: fsm, DB: db}
	n.mu.Unlock()
	return nil
}

// Stop shuts the node down. It is safe to call more than once.
func (n *Node) Stop() {
	if n.stopped.Swap(true) {
		return
	}
	close(n.stopCh)
	if n.ln != nil {
		n.ln.Close()
	}
	n.mu.Lock()
	for c := range n.conns {
		c.Close()
	}
	n.mu.Unlock()
	for _, r := range n.replicaList() {
		r.Raft.Stop()
		r.DB.Close()
	}
	n.trans.close()
	n.wg.Wait()
}

func (n *Node) simulatedDelay(peer string) time.Duration {
	if len(n.cfg.SimulatedLatencyMs) == 0 {
		return 0
	}
	pc, ok := n.topo.Node(peer)
	if !ok {
		return 0
	}
	return time.Duration(n.cfg.latency(n.self.Region, pc.Region)) * time.Millisecond
}

// RTT returns the smoothed round-trip time to a peer (0 for self).
func (n *Node) RTT(peer string) time.Duration {
	if peer == n.ID {
		return 0
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if d, ok := n.rtt[peer]; ok {
		return d
	}
	return time.Second
}

func (n *Node) runPinger() {
	defer n.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		var wg sync.WaitGroup
		for _, nc := range n.topo.Nodes() {
			if nc.ID == n.ID {
				continue
			}
			wg.Add(1)
			go func(id string) {
				defer wg.Done()
				start := time.Now()
				var reply PingReply
				err := n.trans.call(id, "Ping", &PingArgs{HLC: uint64(n.clock.Now())}, &reply, time.Second)
				sample := time.Since(start)
				if err != nil {
					sample = 10 * time.Second
				} else {
					n.trans.observe(reply.HLC)
				}
				n.mu.Lock()
				if prev, ok := n.rtt[id]; ok && err == nil {
					sample = time.Duration(0.7*float64(prev) + 0.3*float64(sample)) // EWMA
				}
				n.rtt[id] = sample
				n.mu.Unlock()
			}(nc.ID)
		}
		wg.Wait()
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
	}
}

// runResolver recovers transactions abandoned by a crashed coordinator. For
// each stale prepare record on a shard this node leads, it asks the anchor
// shard to decide "aborted"; the decision is first-writer-wins, so if the
// coordinator already committed, the existing "committed" record is returned
// and the prepare is committed instead.
func (n *Node) runResolver() {
	defer n.wg.Done()
	t := time.NewTicker(n.opts.ResolveInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
		for _, rep := range n.replicaList() {
			if !rep.Raft.IsLeader() {
				continue
			}
			cmds, err := rep.FSM.Prepared()
			if err != nil {
				continue
			}
			for _, c := range cmds {
				age := time.Since(hlc.Timestamp(c.Ts).Time())
				if age < n.opts.ResolveAge {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				if err := n.router.recoverTxn(ctx, rep.Shard, c); err != nil {
					n.log.Printf("resolver: txn %s on shard %d: %v", c.TxnID, rep.Shard, err)
				}
				cancel()
			}
		}
	}
}

// ClusterStatus gathers Raft status from every reachable node.
func (n *Node) ClusterStatus() []StatusReply {
	var mu sync.Mutex
	var out []StatusReply
	var wg sync.WaitGroup
	for _, nc := range n.topo.Nodes() {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			var reply StatusReply
			if err := n.trans.call(id, "Status", &StatusArgs{HLC: uint64(n.clock.Now())}, &reply, time.Second); err != nil {
				reply = StatusReply{Node: id}
			}
			mu.Lock()
			out = append(out, reply)
			mu.Unlock()
		}(nc.ID)
	}
	wg.Wait()
	slices.SortFunc(out, func(a, b StatusReply) int {
		if a.Node < b.Node {
			return -1
		}
		if a.Node > b.Node {
			return 1
		}
		return 0
	})
	return out
}

func (n *Node) registerMetrics() {
	m := n.Metrics
	for _, rep := range n.replicaList() {
		rep := rep
		l := metrics.Labels{"shard": strconv.Itoa(int(rep.Shard))}
		m.GaugeFunc("chakredb_raft_term", "Current Raft term.", l, func() float64 { return float64(rep.Raft.Status().Term) })
		m.GaugeFunc("chakredb_raft_is_leader", "1 if this replica is the shard leader.", l, func() float64 {
			if rep.Raft.IsLeader() {
				return 1
			}
			return 0
		})
		m.GaugeFunc("chakredb_raft_commit_index", "Raft commit index.", l, func() float64 { return float64(rep.Raft.Status().CommitIndex) })
		m.GaugeFunc("chakredb_raft_applied_index", "Raft applied index.", l, func() float64 { return float64(rep.Raft.Status().AppliedIndex) })
		m.GaugeFunc("chakredb_raft_elections_total", "Elections started by this replica.", l, func() float64 { return float64(rep.Raft.Status().Elections) })
		m.GaugeFunc("chakredb_raft_replication_lag_entries", "Max entries a follower trails the leader (leader only).", l, func() float64 {
			s := rep.Raft.Status()
			var lag uint64
			for _, mi := range s.MatchIndex {
				lag = max(lag, s.LastIndex-min(mi, s.LastIndex))
			}
			return float64(lag)
		})
		m.GaugeFunc("chakredb_lsm_write_amplification", "Bytes written to disk per user byte.", l, func() float64 { return rep.DB.Stats().WriteAmplification })
		m.GaugeFunc("chakredb_lsm_compactions_total", "Completed compactions.", l, func() float64 { return float64(rep.DB.Stats().Compactions) })
		m.GaugeFunc("chakredb_lsm_flushes_total", "Completed memtable flushes.", l, func() float64 { return float64(rep.DB.Stats().Flushes) })
		m.GaugeFunc("chakredb_lsm_memtable_bytes", "Active memtable size.", l, func() float64 { return float64(rep.DB.Stats().MemtableBytes) })
		m.GaugeFunc("chakredb_lsm_bloom_negatives_total", "SSTable lookups skipped by bloom filters.", l, func() float64 { return float64(rep.DB.Stats().BloomNegatives) })
		for lvl := 0; lvl < 4; lvl++ {
			lvl := lvl
			ll := metrics.Labels{"shard": l["shard"], "level": strconv.Itoa(lvl)}
			m.GaugeFunc("chakredb_lsm_level_files", "SSTables per level.", ll, func() float64 { return float64(rep.DB.Stats().LevelFiles[lvl]) })
			m.GaugeFunc("chakredb_lsm_level_bytes", "Bytes per level.", ll, func() float64 { return float64(rep.DB.Stats().LevelBytes[lvl]) })
		}
	}
	for _, nc := range n.topo.Nodes() {
		if nc.ID == n.ID {
			continue
		}
		id := nc.ID
		m.GaugeFunc("chakredb_peer_rtt_seconds", "Smoothed RTT to peer.", metrics.Labels{"peer": id, "region": nc.Region}, func() float64 { return n.RTT(id).Seconds() })
	}
}
