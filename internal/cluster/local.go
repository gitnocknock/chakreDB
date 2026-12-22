package cluster

import (
	"fmt"
	"io"
	"log"
	"net"
	"path/filepath"
	"sync"
	"time"
)

var defaultRegions = []string{"us-east", "us-west", "eu-west", "ap-south"}

// DemoLatencyMs is the one-way delay between the default regions that
// `chakredb demo --latency` injects, in the format of
// Config.SimulatedLatencyMs.
func DemoLatencyMs() map[string]int {
	return map[string]int{
		"us-east|us-west": 30, "us-east|eu-west": 40, "us-west|eu-west": 70,
		"us-east|ap-south": 100, "us-west|ap-south": 90, "eu-west|ap-south": 60,
	}
}

// LocalCluster runs a whole multi-node cluster inside one process, with
// nodes spread round-robin across regions. It backs the test suites and the
// `chakredb demo` command, and exposes fault injection for chaos testing.
type LocalCluster struct {
	Config *Config
	base   string
	logger *log.Logger
	opts   Options

	mu    sync.Mutex
	nodes map[string]*Node
}

type LocalOptions struct {
	Nodes   int
	Shards  int
	Logger  *log.Logger // nil discards logs
	Node    Options     // per-node overrides (DataDir/Logger/RPCListener are set automatically)
	Latency map[string]int
}

func StartLocal(dir string, o LocalOptions) (*LocalCluster, error) {
	if o.Logger == nil {
		o.Logger = log.New(io.Discard, "", 0)
	}
	cfg := &Config{Shards: o.Shards, ReplicationFactor: 3, MaxClockOffsetMs: 2000, SimulatedLatencyMs: o.Latency}
	var lns []net.Listener
	for i := 0; i < o.Nodes; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		lns = append(lns, ln)
		cfg.Nodes = append(cfg.Nodes, NodeConfig{
			ID: fmt.Sprintf("n%d", i+1), Region: defaultRegions[i%len(defaultRegions)], RPCAddr: ln.Addr().String(),
		})
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	c := &LocalCluster{Config: cfg, base: dir, logger: o.Logger, opts: o.Node, nodes: map[string]*Node{}}
	for i, nc := range cfg.Nodes {
		if err := c.start(nc.ID, lns[i]); err != nil {
			c.Stop()
			return nil, err
		}
	}
	return c, c.WaitLeaders(15 * time.Second)
}

func (c *LocalCluster) start(id string, ln net.Listener) error {
	opts := c.opts
	opts.DataDir = filepath.Join(c.base, id)
	opts.Logger = log.New(c.logger.Writer(), "["+id+"] ", c.logger.Flags())
	opts.RPCListener = ln
	n, err := NewNode(c.Config, id, opts)
	if err != nil {
		return err
	}
	if err := n.Start(); err != nil {
		return err
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	return nil
}

func (c *LocalCluster) Node(id string) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *LocalCluster) Nodes() []*Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*Node
	for _, nc := range c.Config.Nodes {
		if n := c.nodes[nc.ID]; n != nil {
			out = append(out, n)
		}
	}
	return out
}

// Restart stops a node (as a crash would) and starts it again from disk.
func (c *LocalCluster) Restart(id string) error {
	n := c.Node(id)
	n.Stop()
	nc, _ := n.topo.Node(id)
	var ln net.Listener
	var err error
	for i := 0; i < 100; i++ {
		if ln, err = net.Listen("tcp", nc.RPCAddr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	return c.start(id, ln)
}

// Partition cuts all traffic between side and the remaining nodes.
func (c *LocalCluster) Partition(side ...string) {
	in := map[string]bool{}
	for _, s := range side {
		in[s] = true
	}
	var a, b []string
	for _, nc := range c.Config.Nodes {
		if in[nc.ID] {
			a = append(a, nc.ID)
		} else {
			b = append(b, nc.ID)
		}
	}
	for _, n := range c.Nodes() {
		if in[n.ID] {
			n.trans.SetBlocked(b)
		} else {
			n.trans.SetBlocked(a)
		}
	}
}

func (c *LocalCluster) Heal() {
	for _, n := range c.Nodes() {
		n.trans.SetBlocked(nil)
	}
}

// WaitLeaders blocks until every shard has an elected leader.
func (c *LocalCluster) WaitLeaders(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		led := map[uint32]bool{}
		for _, n := range c.Nodes() {
			for _, r := range n.replicaList() {
				if r.Raft.IsLeader() {
					led[r.Shard] = true
				}
			}
		}
		if len(led) == c.Config.Shards {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fmt.Errorf("not every shard elected a leader within %v", timeout)
}

func (c *LocalCluster) Stop() {
	for _, n := range c.Nodes() {
		n.Stop()
	}
}
