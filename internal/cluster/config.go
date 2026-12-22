// Package cluster wires storage, Raft and the KV state machine into a
// multi-node, multi-region database: shard placement, inter-node RPC,
// latency-aware request routing and the distributed transaction coordinator.
package cluster

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"chakredb/internal/ring"
)

type NodeConfig struct {
	ID       string `json:"id"`
	Region   string `json:"region"`
	RPCAddr  string `json:"rpc_addr"`
	HTTPAddr string `json:"http_addr,omitempty"`
	PGAddr   string `json:"pg_addr,omitempty"`
}

type Config struct {
	Nodes             []NodeConfig `json:"nodes"`
	Shards            int          `json:"shards"`
	ReplicationFactor int          `json:"replication_factor"`
	VirtualNodes      int          `json:"virtual_nodes"`
	SyncWrites        bool         `json:"sync_writes"`
	MaxClockOffsetMs  int          `json:"max_clock_offset_ms"`
	// SimulatedLatencyMs injects one-way delay between regions, keyed by
	// "regionA|regionB" (either order), to exercise latency-aware routing
	// on a single machine.
	SimulatedLatencyMs map[string]int `json:"simulated_latency_ms,omitempty"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return &c, c.Validate()
}

func (c *Config) Validate() error {
	if len(c.Nodes) == 0 {
		return fmt.Errorf("config: no nodes")
	}
	if c.Shards <= 0 {
		c.Shards = 8
	}
	if c.ReplicationFactor <= 0 {
		c.ReplicationFactor = 3
	}
	c.ReplicationFactor = min(c.ReplicationFactor, len(c.Nodes))
	if c.VirtualNodes <= 0 {
		c.VirtualNodes = 256
	}
	if c.MaxClockOffsetMs <= 0 {
		c.MaxClockOffsetMs = 500
	}
	seen := map[string]bool{}
	for _, n := range c.Nodes {
		if n.ID == "" || n.RPCAddr == "" {
			return fmt.Errorf("config: node needs id and rpc_addr")
		}
		if seen[n.ID] {
			return fmt.Errorf("config: duplicate node %s", n.ID)
		}
		seen[n.ID] = true
	}
	return nil
}

func (c *Config) latency(a, b string) int {
	if a == b {
		return 0
	}
	if v, ok := c.SimulatedLatencyMs[a+"|"+b]; ok {
		return v
	}
	return c.SimulatedLatencyMs[b+"|"+a]
}

// Topology is the deterministic mapping key -> shard -> replica nodes. Every
// node derives the same topology from the same config.
//
// Keys are assigned to shards by consistent hashing over a ring of shards.
// Shards are assigned to nodes by consistent hashing over a ring of nodes
// (256 virtual nodes each), preferring replicas in distinct regions.
type Topology struct {
	cfg       *Config
	nodes     map[string]NodeConfig
	shardRing *ring.Ring
	nodeRing  *ring.Ring
	replicas  map[uint32][]string
}

func NewTopology(cfg *Config) *Topology {
	t := &Topology{
		cfg:       cfg,
		nodes:     map[string]NodeConfig{},
		shardRing: ring.New(64),
		nodeRing:  ring.New(cfg.VirtualNodes),
		replicas:  map[uint32][]string{},
	}
	for _, n := range cfg.Nodes {
		t.nodes[n.ID] = n
		t.nodeRing.Add(n.ID)
	}
	for s := 1; s <= cfg.Shards; s++ {
		t.shardRing.Add("shard-" + strconv.Itoa(s))
		reps := t.nodeRing.LookupN([]byte(fmt.Sprintf("shard-%d", s)), cfg.ReplicationFactor,
			func(id string) string { return t.nodes[id].Region })
		slices.Sort(reps)
		t.replicas[uint32(s)] = reps
	}
	return t
}

func (t *Topology) ShardFor(key []byte) uint32 {
	id, _ := strconv.Atoi(strings.TrimPrefix(t.shardRing.Lookup(key), "shard-"))
	return uint32(id)
}

func (t *Topology) Replicas(shard uint32) []string { return t.replicas[shard] }

func (t *Topology) Shards() []uint32 {
	out := make([]uint32, 0, len(t.replicas))
	for s := range t.replicas {
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func (t *Topology) Node(id string) (NodeConfig, bool) {
	n, ok := t.nodes[id]
	return n, ok
}

func (t *Topology) Nodes() []NodeConfig { return t.cfg.Nodes }

// ShardsOn lists shards with a replica on node.
func (t *Topology) ShardsOn(node string) []uint32 {
	var out []uint32
	for _, s := range t.Shards() {
		if slices.Contains(t.replicas[s], node) {
			out = append(out, s)
		}
	}
	return out
}
