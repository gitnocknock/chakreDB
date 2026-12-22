// Command chakredb runs a chakreDB server node, or a whole local demo
// cluster in a single process.
//
//	chakredb start --config cluster.json --id n1 --data ./data/n1
//	chakredb demo  --nodes 5 --shards 8
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"chakredb/internal/cluster"
	"chakredb/internal/pgwire"
	"chakredb/internal/server"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "start":
		start(os.Args[2:])
	case "demo":
		demo(os.Args[2:])
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  chakredb start --config cluster.json --id <node-id> [--data dir]
  chakredb demo  [--nodes 5] [--shards 8] [--data dir] [--http-port 9080] [--pg-port 26257] [--latency]`)
	os.Exit(2)
}

func serveClients(n *cluster.Node, httpAddr, pgAddr string, logger *log.Logger) {
	if httpAddr != "" {
		go func() {
			logger.Printf("HTTP API on http://%s (try /status, /metrics, POST /sql)", httpAddr)
			if err := http.ListenAndServe(httpAddr, server.New(n).Handler()); err != nil {
				logger.Fatalf("http: %v", err)
			}
		}()
	}
	if pgAddr != "" {
		ln, err := net.Listen("tcp", pgAddr)
		if err != nil {
			logger.Fatalf("pgwire: %v", err)
		}
		logger.Printf("PostgreSQL wire protocol on %s (psql -h %s -p %s)", pgAddr, host(pgAddr), port(pgAddr))
		go pgwire.NewServer(n, logger).Serve(ln)
	}
}

func host(addr string) string {
	h, _, _ := net.SplitHostPort(addr)
	if h == "" {
		return "localhost"
	}
	return h
}

func port(addr string) string {
	_, p, _ := net.SplitHostPort(addr)
	return p
}

func waitForSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
}

func start(args []string) {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	cfgPath := fs.String("config", "cluster.json", "cluster configuration file")
	id := fs.String("id", "", "this node's id")
	data := fs.String("data", "", "data directory (default ./data/<id>)")
	fs.Parse(args)
	if *id == "" {
		log.Fatal("--id is required")
	}
	if *data == "" {
		*data = filepath.Join("data", *id)
	}
	cfg, err := cluster.LoadConfig(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	logger := log.New(os.Stderr, "["+*id+"] ", log.LstdFlags)
	n, err := cluster.NewNode(cfg, *id, cluster.Options{DataDir: *data, Logger: logger})
	if err != nil {
		log.Fatal(err)
	}
	if err := n.Start(); err != nil {
		log.Fatal(err)
	}
	self := n.Self()
	serveClients(n, self.HTTPAddr, self.PGAddr, logger)
	waitForSignal()
	logger.Print("shutting down")
	n.Stop()
}

func demo(args []string) {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	nodes := fs.Int("nodes", 5, "number of nodes")
	shards := fs.Int("shards", 8, "number of shards")
	data := fs.String("data", "", "data directory (default: a temp dir, deleted on exit)")
	httpPort := fs.Int("http-port", 9080, "HTTP port of node n1 (node i uses port+i-1)")
	pgPort := fs.Int("pg-port", 26257, "PostgreSQL port of node n1 (node i uses port+i-1)")
	latency := fs.Bool("latency", false, "simulate inter-region network latency")
	verbose := fs.Bool("v", false, "log node internals")
	fs.Parse(args)

	dir := *data
	if dir == "" {
		var err error
		if dir, err = os.MkdirTemp("", "chakredb-demo-*"); err != nil {
			log.Fatal(err)
		}
		defer os.RemoveAll(dir)
	}
	logger := log.New(os.Stderr, "", log.LstdFlags)
	opts := cluster.LocalOptions{Nodes: *nodes, Shards: *shards}
	if *verbose {
		opts.Logger = logger
	}
	if *latency {
		opts.Latency = map[string]int{
			"us-east|us-west": 30, "us-east|eu-west": 40, "us-west|eu-west": 70,
			"us-east|ap-south": 100, "us-west|ap-south": 90, "eu-west|ap-south": 60,
		}
	}
	logger.Printf("starting %d-node demo cluster with %d shards in %s", *nodes, *shards, dir)
	lc, err := cluster.StartLocal(dir, opts)
	if err != nil {
		log.Fatal(err)
	}
	for i, n := range lc.Nodes() {
		self := n.Self()
		logger.Printf("node %s region=%-9s shards=%v", self.ID, self.Region, lc.Nodes()[i].Topology().ShardsOn(self.ID))
		serveClients(n, fmt.Sprintf("127.0.0.1:%d", *httpPort+i), fmt.Sprintf("127.0.0.1:%d", *pgPort+i), logger)
	}
	logger.Printf("ready — connect with: psql -h 127.0.0.1 -p %d   or   go run ./cmd/chakrecli", *pgPort)
	waitForSignal()
	logger.Print("shutting down")
	lc.Stop()
}
