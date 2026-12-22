package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// --- in-memory network with partitions -------------------------------------

type memNet struct {
	mu      sync.Mutex
	nodes   map[string]*Raft
	blocked map[string]bool // "a->b"
}

var errUnreachable = errors.New("unreachable")

func (n *memNet) target(from, to string) (*Raft, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.blocked[from+"->"+to] || n.blocked[to+"->"+from] {
		return nil, errUnreachable
	}
	r := n.nodes[to]
	if r == nil {
		return nil, errUnreachable
	}
	return r, nil
}

func (n *memNet) isolate(id string, others []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, o := range others {
		if o != id {
			n.blocked[id+"->"+o] = true
		}
	}
}

func (n *memNet) heal() {
	n.mu.Lock()
	n.blocked = map[string]bool{}
	n.mu.Unlock()
}

type memTransport struct {
	net  *memNet
	from string
}

func (t *memTransport) RequestVote(p string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	r, err := t.net.target(t.from, p)
	if err != nil {
		return nil, err
	}
	return r.HandleRequestVote(req)
}

func (t *memTransport) AppendEntries(p string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	r, err := t.net.target(t.from, p)
	if err != nil {
		return nil, err
	}
	return r.HandleAppendEntries(req)
}

func (t *memTransport) InstallSnapshot(p string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	r, err := t.net.target(t.from, p)
	if err != nil {
		return nil, err
	}
	return r.HandleInstallSnapshot(req)
}

// --- test state machine -----------------------------------------------------

type kvFSM struct {
	mu      sync.Mutex
	data    map[string]string
	applied uint64
	log     []string
}

func newKV() *kvFSM { return &kvFSM{data: map[string]string{}} }

func (f *kvFSM) Apply(index uint64, data []byte) any {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = index
	if len(data) == 0 {
		return nil
	}
	parts := strings.SplitN(string(data), "=", 2)
	f.data[parts[0]] = parts[1]
	f.log = append(f.log, string(data))
	return len(f.log)
}

func (f *kvFSM) Snapshot() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return json.Marshal(struct {
		Data map[string]string
		Log  []string
	}{f.data, f.log})
}

func (f *kvFSM) Restore(index uint64, b []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var s struct {
		Data map[string]string
		Log  []string
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	f.data, f.log, f.applied = s.Data, s.Log, index
	if f.data == nil {
		f.data = map[string]string{}
	}
	return nil
}

func (f *kvFSM) AppliedIndex() uint64 { f.mu.Lock(); defer f.mu.Unlock(); return f.applied }

func (f *kvFSM) get(k string) string { f.mu.Lock(); defer f.mu.Unlock(); return f.data[k] }
func (f *kvFSM) count() int          { f.mu.Lock(); defer f.mu.Unlock(); return len(f.log) }

// --- cluster harness --------------------------------------------------------

type cluster struct {
	t     *testing.T
	ids   []string
	net   *memNet
	dirs  map[string]string
	fsms  map[string]*kvFSM
	nodes map[string]*Raft
	snap  uint64
}

func newCluster(t *testing.T, n int, snapThreshold uint64) *cluster {
	c := &cluster{t: t, net: &memNet{nodes: map[string]*Raft{}, blocked: map[string]bool{}},
		dirs: map[string]string{}, fsms: map[string]*kvFSM{}, nodes: map[string]*Raft{}, snap: snapThreshold}
	base := t.TempDir()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i+1)
		c.ids = append(c.ids, id)
		c.dirs[id] = filepath.Join(base, id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, r := range c.nodes {
			r.Stop()
		}
	})
	return c
}

func (c *cluster) start(id string) {
	fsm := newKV()
	r, err := New(Config{
		ID: id, Group: 1, Peers: c.ids, Dir: c.dirs[id], SnapshotThreshold: c.snap,
		Logger: log.New(io.Discard, "", 0),
	}, fsm, &memTransport{net: c.net, from: id})
	if err != nil {
		c.t.Fatal(err)
	}
	c.fsms[id], c.nodes[id] = fsm, r
	c.net.mu.Lock()
	c.net.nodes[id] = r
	c.net.mu.Unlock()
}

func (c *cluster) stop(id string) {
	c.net.mu.Lock()
	delete(c.net.nodes, id)
	c.net.mu.Unlock()
	c.nodes[id].Stop()
	delete(c.nodes, id)
}

func (c *cluster) leader(exclude ...string) string {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		for id, r := range c.nodes {
			skip := false
			for _, e := range exclude {
				skip = skip || e == id
			}
			if !skip && r.IsLeader() {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no single leader elected")
	return ""
}

func (c *cluster) propose(leader, cmd string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err := c.nodes[leader].Propose(ctx, []byte(cmd))
	return err
}

func (c *cluster) waitConverged(want int) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, f := range c.fsms {
			if f.count() != want {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	for id, f := range c.fsms {
		c.t.Logf("%s applied %d commands", id, f.count())
	}
	c.t.Fatalf("cluster did not converge on %d commands", want)
}

// --- tests -----------------------------------------------------------------

func TestElectionAndReplication(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	for i := 0; i < 100; i++ {
		if err := c.propose(l, fmt.Sprintf("k%d=v%d", i, i)); err != nil {
			t.Fatal(err)
		}
	}
	c.waitConverged(100)
	for _, f := range c.fsms {
		if f.get("k42") != "v42" {
			t.Fatal("replica diverged")
		}
	}
}

func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, 5, 0)
	old := c.leader()
	if err := c.propose(old, "a=1"); err != nil {
		t.Fatal(err)
	}
	c.net.isolate(old, c.ids)
	nl := c.leader(old)
	if nl == old {
		t.Fatal("isolated node remained leader")
	}
	if err := c.propose(nl, "b=2"); err != nil {
		t.Fatal(err)
	}
	// The isolated leader must not be able to commit or serve linearizable reads.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := c.nodes[old].ReadIndex(ctx); err == nil {
		t.Fatal("isolated leader served a linearizable read")
	}
	c.net.heal()
	c.waitConverged(2)
	if c.fsms[old].get("b") != "2" {
		t.Fatal("old leader did not catch up")
	}
}

func TestDivergentLogsReconcile(t *testing.T) {
	c := newCluster(t, 3, 0)
	old := c.leader()
	c.net.isolate(old, c.ids)
	// These entries are appended on the isolated leader but never committed.
	for i := 0; i < 5; i++ {
		go c.propose(old, fmt.Sprintf("lost%d=x", i))
	}
	nl := c.leader(old)
	for i := 0; i < 10; i++ {
		if err := c.propose(nl, fmt.Sprintf("ok%d=y", i)); err != nil {
			t.Fatal(err)
		}
	}
	c.net.heal()
	c.waitConverged(10)
	for id, f := range c.fsms {
		if f.get("lost0") != "" {
			t.Fatalf("%s applied an uncommitted entry", id)
		}
	}
}

func TestSnapshotInstall(t *testing.T) {
	c := newCluster(t, 3, 20)
	l := c.leader()
	var lag string
	for _, id := range c.ids {
		if id != l {
			lag = id
			break
		}
	}
	c.net.isolate(lag, c.ids)
	for i := 0; i < 150; i++ {
		if err := c.propose(l, fmt.Sprintf("k%d=%d", i, i)); err != nil {
			t.Fatal(err)
		}
	}
	if s := c.nodes[l].Status(); s.SnapshotIndex == 0 {
		t.Fatal("leader did not compact its log")
	}
	c.net.heal()
	c.waitConverged(150)
	if c.fsms[lag].get("k149") != "149" {
		t.Fatal("lagging follower missing data after snapshot install")
	}
}

func TestRestartRecovery(t *testing.T) {
	c := newCluster(t, 3, 30)
	l := c.leader()
	for i := 0; i < 80; i++ {
		if err := c.propose(l, fmt.Sprintf("k%d=%d", i, i)); err != nil {
			t.Fatal(err)
		}
	}
	c.waitConverged(80)
	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	l = c.leader()
	if err := c.propose(l, "after=restart"); err != nil {
		t.Fatal(err)
	}
	c.waitConverged(81)
}

func TestReadIndexOnLeader(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.propose(l, "x=1")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	idx, err := c.nodes[l].ReadIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.nodes[l].WaitApplied(ctx, idx); err != nil {
		t.Fatal(err)
	}
	for _, id := range c.ids {
		if id != l {
			if _, err := c.nodes[id].ReadIndex(ctx); err == nil {
				t.Fatal("follower served ReadIndex")
			}
		}
	}
}
