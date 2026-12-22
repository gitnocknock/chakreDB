// Package server exposes a node over HTTP: a JSON key-value API, a SQL
// endpoint with server-side sessions, cluster status and Prometheus metrics.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"chakredb/internal/cluster"
	"chakredb/internal/sql"
)

type Server struct {
	node *cluster.Node

	mu       sync.Mutex
	sessions map[string]*session
}

type session struct {
	mu       sync.Mutex
	sql      *sql.Session
	lastUsed time.Time
}

func New(n *cluster.Node) *Server {
	s := &Server{node: n, sessions: map[string]*session{}}
	go s.reapSessions()
	return s
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key...}", s.kvGet)
	mux.HandleFunc("PUT /kv/{key...}", s.kvPut)
	mux.HandleFunc("DELETE /kv/{key...}", s.kvDelete)
	mux.HandleFunc("GET /scan", s.scan)
	mux.HandleFunc("POST /sql", s.sql)
	mux.HandleFunc("GET /status", s.status)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		s.node.Metrics.WritePrometheus(w)
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, cluster.ErrConflict):
		code = http.StatusConflict
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, cluster.ErrLocked):
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

// kvSession builds a session from the consistency query parameter and the
// X-Causal-Token header, so causal guarantees survive stateless requests.
func kvSession(r *http.Request) (*cluster.Session, error) {
	mode, err := cluster.ParseConsistency(r.URL.Query().Get("consistency"))
	if err != nil {
		return nil, err
	}
	sess := cluster.NewSession(mode)
	sess.DecodeTokens(r.Header.Get("X-Causal-Token"))
	return sess, nil
}

func reqCtx(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 10*time.Second)
}

func (s *Server) kvGet(w http.ResponseWriter, r *http.Request) {
	sess, err := kvSession(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ctx, cancel := reqCtx(r)
	defer cancel()
	key := r.PathValue("key")
	v, err := s.node.Router().Get(ctx, sess, []byte(key))
	if err != nil {
		writeErr(w, err)
		return
	}
	w.Header().Set("X-Causal-Token", sess.EncodeTokens())
	if !v.Found {
		writeJSON(w, http.StatusNotFound, map[string]any{"key": key, "found": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": string(v.Value), "version": v.Version, "found": true})
}

func (s *Server) kvPut(w http.ResponseWriter, r *http.Request) {
	sess, _ := kvSession(r)
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		writeErr(w, err)
		return
	}
	ctx, cancel := reqCtx(r)
	defer cancel()
	if err := s.node.Router().Put(ctx, sess, []byte(r.PathValue("key")), body); err != nil {
		writeErr(w, err)
		return
	}
	w.Header().Set("X-Causal-Token", sess.EncodeTokens())
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) kvDelete(w http.ResponseWriter, r *http.Request) {
	sess, _ := kvSession(r)
	ctx, cancel := reqCtx(r)
	defer cancel()
	if err := s.node.Router().Delete(ctx, sess, []byte(r.PathValue("key"))); err != nil {
		writeErr(w, err)
		return
	}
	w.Header().Set("X-Causal-Token", sess.EncodeTokens())
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) scan(w http.ResponseWriter, r *http.Request) {
	sess, err := kvSession(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	var end []byte
	if e := q.Get("end"); e != "" {
		end = []byte(e)
	}
	ctx, cancel := reqCtx(r)
	defer cancel()
	kvs, err := s.node.Router().Scan(ctx, sess, []byte(q.Get("start")), end, limit)
	if err != nil {
		writeErr(w, err)
		return
	}
	type item struct {
		Key     string `json:"key"`
		Value   string `json:"value"`
		Version uint64 `json:"version"`
	}
	out := []item{}
	for _, e := range kvs {
		if len(e.Key) > 0 && e.Key[0] == 0x01 { // hide SQL-internal keys
			continue
		}
		out = append(out, item{string(e.Key), string(e.Value), e.Version})
	}
	w.Header().Set("X-Causal-Token", sess.EncodeTokens())
	writeJSON(w, http.StatusOK, out)
}

type sqlRequest struct {
	Query   string `json:"query"`
	Session string `json:"session,omitempty"`
}

type sqlResult struct {
	Columns []string `json:"columns,omitempty"`
	Types   []string `json:"types,omitempty"`
	Rows    [][]any  `json:"rows,omitempty"`
	Tag     string   `json:"tag"`
}

type sqlResponse struct {
	Results []sqlResult `json:"results"`
	Error   string      `json:"error,omitempty"`
	Session string      `json:"session"`
	InTxn   bool        `json:"in_transaction"`
}

func (s *Server) session(id string) (string, *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess, ok := s.sessions[id]; ok && id != "" {
		return id, sess
	}
	if id == "" {
		var b [8]byte
		rand.Read(b[:])
		id = hex.EncodeToString(b[:])
	}
	sess := &session{sql: sql.NewSession(s.node)}
	s.sessions[id] = sess
	return id, sess
}

func (s *Server) reapSessions() {
	for range time.Tick(time.Minute) {
		s.mu.Lock()
		for id, sess := range s.sessions {
			sess.mu.Lock()
			idle := time.Since(sess.lastUsed) > 30*time.Minute
			sess.mu.Unlock()
			if idle {
				delete(s.sessions, id)
			}
		}
		s.mu.Unlock()
	}
}

func (s *Server) sql(w http.ResponseWriter, r *http.Request) {
	var req sqlRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be JSON {\"query\": \"...\"}"})
		return
	}
	id, sess := s.session(req.Session)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.lastUsed = time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	results, err := sess.sql.Execute(ctx, req.Query)
	resp := sqlResponse{Results: []sqlResult{}, Session: id, InTxn: sess.sql.InTxn()}
	for _, res := range results {
		out := sqlResult{Columns: res.Columns, Tag: res.Tag}
		for _, t := range res.Types {
			out.Types = append(out.Types, t.String())
		}
		for _, row := range res.Rows {
			vals := make([]any, len(row))
			for i, v := range row {
				vals[i] = v
			}
			out.Rows = append(out.Rows, vals)
		}
		resp.Results = append(resp.Results, out)
	}
	code := http.StatusOK
	if err != nil {
		resp.Error = err.Error()
		code = http.StatusBadRequest
		if errors.Is(err, cluster.ErrConflict) {
			code = http.StatusConflict
		}
	}
	writeJSON(w, code, resp)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	self := s.node.Self()
	rtts := map[string]string{}
	for _, nc := range s.node.Topology().Nodes() {
		rtts[nc.ID] = s.node.RTT(nc.ID).String()
	}
	lat := map[string]map[string]string{}
	for op, q := range s.node.Router().LatencyQuantiles() {
		lat[op] = map[string]string{
			"p50": time.Duration(q[0] * float64(time.Second)).String(),
			"p95": time.Duration(q[1] * float64(time.Second)).String(),
			"p99": time.Duration(q[2] * float64(time.Second)).String(),
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"node":       self.ID,
		"region":     self.Region,
		"hlc":        s.node.Clock().Now().String(),
		"peer_rtt":   rtts,
		"latency":    lat,
		"cluster":    s.node.ClusterStatus(),
		"shard_map":  shardMap(s.node.Topology()),
		"generation": time.Now().UTC().Format(time.RFC3339),
	})
}

func shardMap(t *cluster.Topology) map[string][]string {
	out := map[string][]string{}
	for _, sh := range t.Shards() {
		out[strconv.Itoa(int(sh))] = t.Replicas(sh)
	}
	return out
}
