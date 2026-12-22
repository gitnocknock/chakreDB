// Command readlatency measures how long it takes to read back a key you just
// wrote, at each consistency level, from a client in each region. It runs
// the same 5-node, 8-shard, 4-region cluster as `chakredb demo --latency`
// inside one process, so the inter-region delays are simulated.
//
// It writes the raw results as JSON and draws them as an SVG chart for the
// README:
//
//	go run ./scripts/readlatency                                # measure, then draw
//	go run ./scripts/readlatency -from docs/read-latency.json   # redraw only
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"chakredb/internal/cluster"
)

// Report is everything one run measured, plus enough context to reproduce it.
type Report struct {
	Generated string            `json:"generated"`
	Command   string            `json:"command"`
	Commit    string            `json:"commit,omitempty"`
	Go        string            `json:"go"`
	Platform  string            `json:"platform"`
	Nodes     int               `json:"nodes"`
	Shards    int               `json:"shards"`
	Replicas  int               `json:"replicas_per_shard"`
	Samples   int               `json:"samples_per_cell"`
	LatencyMs map[string]int    `json:"simulated_one_way_latency_ms"`
	Leaders   map[string]string `json:"shard_leaders"` // shard -> "node (region)", at the end of the run
	Elections int               `json:"leader_changes_during_run"`
	Results   []Cell            `json:"results"`
}

// Cell is one client region at one consistency level.
type Cell struct {
	Region string  `json:"region"`
	Node   string  `json:"node"`
	Mode   string  `json:"mode"`
	N      int     `json:"n"`
	P50    float64 `json:"p50_ms"`
	P95    float64 `json:"p95_ms"`
	P99    float64 `json:"p99_ms"`
	Mean   float64 `json:"mean_ms"`
	Stale  int     `json:"stale_reads"` // reads that did not return the value just written
}

var modes = []cluster.Consistency{cluster.Strong, cluster.Causal, cluster.Eventual}

func main() {
	n := flag.Int("n", 200, "write-then-read samples per region and consistency level")
	out := flag.String("out", "docs", "directory for read-latency.json and read-latency.svg")
	from := flag.String("from", "", "skip measuring and redraw the chart from this JSON file")
	flag.Parse()

	var rep *Report
	if *from != "" {
		b, err := os.ReadFile(*from)
		if err != nil {
			log.Fatal(err)
		}
		rep = new(Report)
		if err := json.Unmarshal(b, rep); err != nil {
			log.Fatal(err)
		}
	} else {
		var err error
		if rep, err = measure(*n); err != nil {
			log.Fatal(err)
		}
		rep.Command = "go run ./scripts/readlatency " + strings.Join(os.Args[1:], " ")
		rep.Command = strings.TrimSpace(rep.Command)
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.MkdirAll(*out, 0o755); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*out, "read-latency.json"), append(b, '\n'), 0o644); err != nil {
			log.Fatal(err)
		}
	}
	svg := render(rep)
	path := filepath.Join(*out, "read-latency.svg")
	if err := os.WriteFile(path, []byte(svg), 0o644); err != nil {
		log.Fatal(err)
	}
	log.Printf("wrote %s", path)
}

func measure(samples int) (*Report, error) {
	dir, err := os.MkdirTemp("", "chakredb-readlatency-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)

	const nodes, shards = 5, 8
	lat := cluster.DemoLatencyMs()
	log.Printf("starting %d-node cluster with %d shards and simulated inter-region latency", nodes, shards)
	lc, err := cluster.StartLocal(dir, cluster.LocalOptions{Nodes: nodes, Shards: shards, Latency: lat})
	if err != nil {
		return nil, err
	}
	defer lc.Stop()

	// Give every node a few rounds of RTT pings, so "nearest replica" is
	// based on measured delay rather than the initial zero estimates.
	time.Sleep(5 * time.Second)
	leadersBefore := leaders(lc)

	// One client per region: the first node in each region acts as its gateway.
	var gateways []*cluster.Node
	seen := map[string]bool{}
	for _, nd := range lc.Nodes() {
		if r := nd.Self().Region; !seen[r] {
			seen[r] = true
			gateways = append(gateways, nd)
		}
	}

	ctx := context.Background()
	var cells []Cell
	for _, gw := range gateways {
		self := gw.Self()
		r := gw.Router()
		log.Printf("measuring from %s (%s)", self.ID, self.Region)
		sessions := map[cluster.Consistency]*cluster.Session{}
		lats := map[cluster.Consistency][]time.Duration{}
		stale := map[cluster.Consistency]int{}
		for _, m := range modes {
			sessions[m] = cluster.NewSession(m)
		}
		// Interleave the modes so slow drift (or a leader change) affects
		// all three equally. The first few rounds warm connections and the
		// router's leader cache and are not recorded.
		const warmup = 10
		for i := -warmup; i < samples; i++ {
			for _, m := range modes {
				key := []byte(fmt.Sprintf("rl/%s/%s/%d", self.Region, m, (i+warmup)%64))
				val := []byte(fmt.Sprintf("%d", i))
				if err := r.Put(ctx, sessions[m], key, val); err != nil {
					return nil, fmt.Errorf("put from %s: %w", self.ID, err)
				}
				start := time.Now()
				v, err := r.Get(ctx, sessions[m], key)
				d := time.Since(start)
				if err != nil {
					return nil, fmt.Errorf("get from %s at %s: %w", self.ID, m, err)
				}
				if i < 0 {
					continue
				}
				lats[m] = append(lats[m], d)
				if string(v.Value) != string(val) {
					stale[m]++
				}
			}
		}
		for _, m := range modes {
			cells = append(cells, summarize(self, m, lats[m], stale[m]))
		}
	}

	leadersAfter := leaders(lc)
	changes := 0
	for sh, l := range leadersAfter {
		if leadersBefore[sh] != l {
			changes++
		}
	}
	return &Report{
		Generated: time.Now().UTC().Format(time.RFC3339),
		Commit:    gitCommit(),
		Go:        runtime.Version(),
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
		Nodes:     nodes,
		Shards:    shards,
		Replicas:  lc.Config.ReplicationFactor,
		Samples:   samples,
		LatencyMs: lat,
		Leaders:   leadersAfter,
		Elections: changes,
		Results:   cells,
	}, nil
}

func summarize(self cluster.NodeConfig, m cluster.Consistency, ds []time.Duration, stale int) Cell {
	slices.Sort(ds)
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	q := func(p float64) float64 {
		i := int(p*float64(len(ds)-1) + 0.5)
		return ms(ds[i])
	}
	var sum time.Duration
	for _, d := range ds {
		sum += d
	}
	return Cell{
		Region: self.Region, Node: self.ID, Mode: m.String(), N: len(ds),
		P50: q(0.50), P95: q(0.95), P99: q(0.99),
		Mean:  ms(sum / time.Duration(len(ds))),
		Stale: stale,
	}
}

// leaders maps each shard to its current leader, as "node (region)".
func leaders(lc *cluster.LocalCluster) map[string]string {
	out := map[string]string{}
	for _, st := range lc.Nodes()[0].ClusterStatus() {
		for _, rs := range st.Raft {
			if rs.State == "leader" {
				out[fmt.Sprint(rs.Group)] = fmt.Sprintf("%s (%s)", st.Node, st.Region)
			}
		}
	}
	return out
}

func gitCommit() string {
	// --dirty marks a run made with uncommitted changes to tracked files.
	b, err := exec.Command("git", "describe", "--always", "--dirty").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
