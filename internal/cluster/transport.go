package cluster

import (
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"

	"chakredb/internal/hlc"
	"chakredb/internal/raft"
)

// ErrUnreachable means the request was definitely not delivered. The other
// two errors mean it may or may not have been processed.
var (
	ErrUnreachable = errors.New("cluster: peer unreachable")
	ErrConnLost    = errors.New("cluster: connection lost during rpc")
	ErrRPCTimeout  = errors.New("cluster: rpc timeout")
)

func delivered(err error) bool { return !errors.Is(err, ErrUnreachable) }

const (
	raftRPCTimeout = 500 * time.Millisecond
	snapRPCTimeout = 30 * time.Second
	kvRPCTimeout   = 4 * time.Second
)

// Transport is the node's RPC client: a pool of net/rpc connections, local
// short-circuiting for self-calls, injectable partitions for chaos testing,
// and HLC propagation on every response. It implements raft.Transport.
type Transport struct {
	n *Node

	mu      sync.Mutex
	clients map[string]*rpc.Client
	blocked map[string]bool
}

func newTransport(n *Node) *Transport {
	return &Transport{n: n, clients: map[string]*rpc.Client{}, blocked: map[string]bool{}}
}

// SetBlocked drops all traffic to the given peers (nil heals).
func (t *Transport) SetBlocked(peers []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.blocked = map[string]bool{}
	for _, p := range peers {
		t.blocked[p] = true
	}
}

func (t *Transport) isBlocked(peer string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.blocked[peer]
}

func (t *Transport) client(peer string) (*rpc.Client, error) {
	t.mu.Lock()
	if c, ok := t.clients[peer]; ok {
		t.mu.Unlock()
		return c, nil
	}
	t.mu.Unlock()
	nc, ok := t.n.topo.Node(peer)
	if !ok {
		return nil, fmt.Errorf("cluster: unknown node %s", peer)
	}
	conn, err := net.DialTimeout("tcp", nc.RPCAddr, time.Second)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	c := rpc.NewClient(conn)
	t.mu.Lock()
	defer t.mu.Unlock()
	if existing, ok := t.clients[peer]; ok {
		c.Close()
		return existing, nil
	}
	t.clients[peer] = c
	return c, nil
}

func (t *Transport) drop(peer string, c *rpc.Client) {
	t.mu.Lock()
	if t.clients[peer] == c {
		delete(t.clients, peer)
	}
	t.mu.Unlock()
	c.Close()
}

// call invokes Node.<method> on peer.
func (t *Transport) call(peer, method string, args, reply any, timeout time.Duration) error {
	if peer == t.n.ID {
		return t.callLocal(method, args, reply)
	}
	if t.isBlocked(peer) || t.n.stopping() {
		return ErrUnreachable
	}
	if d := t.n.simulatedDelay(peer); d > 0 {
		time.Sleep(d)
	}
	c, err := t.client(peer)
	if err != nil {
		return err
	}
	call := c.Go("Node."+method, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-call.Done:
		if call.Error != nil {
			if errors.Is(call.Error, rpc.ErrShutdown) || isNetErr(call.Error) {
				t.drop(peer, c)
				return fmt.Errorf("%w: %v", ErrConnLost, call.Error)
			}
			return call.Error
		}
		if t.isBlocked(peer) { // partition raised while in flight: drop the reply
			return ErrConnLost
		}
		if d := t.n.simulatedDelay(peer); d > 0 {
			time.Sleep(d)
		}
		return nil
	case <-timer.C:
		return ErrRPCTimeout
	}
}

func isNetErr(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) || err.Error() == "unexpected EOF" || err.Error() == "EOF"
}

func (t *Transport) callLocal(method string, args, reply any) error {
	s := t.n.svc
	switch method {
	case "Get":
		return s.Get(args.(*GetArgs), reply.(*GetReply))
	case "Scan":
		return s.Scan(args.(*ScanArgs), reply.(*ScanReply))
	case "Propose":
		return s.Propose(args.(*ProposeArgs), reply.(*ProposeReply))
	case "Ping":
		return s.Ping(args.(*PingArgs), reply.(*PingReply))
	case "Status":
		return s.Status(args.(*StatusArgs), reply.(*StatusReply))
	}
	return fmt.Errorf("cluster: no local dispatch for %s", method)
}

func (t *Transport) observe(ts uint64) {
	if _, err := t.n.clock.Update(hlc.Timestamp(ts)); err != nil {
		t.n.log.Printf("clock: %v", err)
	}
}

func (t *Transport) now() uint64 { return uint64(t.n.clock.Now()) }

func (t *Transport) RequestVote(peer string, req *raft.RequestVoteRequest) (*raft.RequestVoteResponse, error) {
	var reply RaftVoteReply
	if err := t.call(peer, "RequestVote", &RaftVoteArgs{HLC: t.now(), Req: *req}, &reply, raftRPCTimeout); err != nil {
		return nil, err
	}
	t.observe(reply.HLC)
	return &reply.Resp, nil
}

func (t *Transport) AppendEntries(peer string, req *raft.AppendEntriesRequest) (*raft.AppendEntriesResponse, error) {
	var reply RaftAppendReply
	if err := t.call(peer, "AppendEntries", &RaftAppendArgs{HLC: t.now(), Req: *req}, &reply, raftRPCTimeout); err != nil {
		return nil, err
	}
	t.observe(reply.HLC)
	return &reply.Resp, nil
}

func (t *Transport) InstallSnapshot(peer string, req *raft.InstallSnapshotRequest) (*raft.InstallSnapshotResponse, error) {
	var reply RaftSnapReply
	if err := t.call(peer, "InstallSnapshot", &RaftSnapArgs{HLC: t.now(), Req: *req}, &reply, snapRPCTimeout); err != nil {
		return nil, err
	}
	t.observe(reply.HLC)
	return &reply.Resp, nil
}

func (t *Transport) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for p, c := range t.clients {
		c.Close()
		delete(t.clients, p)
	}
}
