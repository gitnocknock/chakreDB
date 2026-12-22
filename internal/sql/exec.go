package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"chakredb/internal/cluster"
	"chakredb/internal/kv"
)

// Reader is the read side of a KV transaction or session.
type Reader interface {
	Get(ctx context.Context, key []byte) ([]byte, bool, error)
	Scan(ctx context.Context, start, end []byte, limit int) ([]kv.KV, error)
}

// Writer buffers writes in a transaction.
type Writer interface {
	Reader
	Put(key, value []byte)
	Delete(key []byte)
}

// Result is the outcome of one statement.
type Result struct {
	Columns []string
	Types   []Type
	Rows    [][]Value
	Tag     string // command tag, e.g. "INSERT 0 3"
}

// Session executes SQL for one client connection. It is not safe for
// concurrent use.
type Session struct {
	node      *cluster.Node
	router    *cluster.Router
	txn       *cluster.Txn
	txnFailed bool // a statement failed inside BEGIN; only ROLLBACK/COMMIT allowed
	kvSess    *cluster.Session
}

func NewSession(n *cluster.Node) *Session {
	return &Session{node: n, router: n.Router(), kvSess: cluster.NewSession(cluster.Strong)}
}

func (s *Session) InTxn() bool                      { return s.txn != nil }
func (s *Session) TxnFailed() bool                  { return s.txnFailed }
func (s *Session) Consistency() cluster.Consistency { return s.kvSess.Mode }

// Execute runs every statement in query, returning the results of those that
// succeeded and the first error.
func (s *Session) Execute(ctx context.Context, query string) ([]*Result, error) {
	stmts, err := Parse(query)
	if err != nil {
		return nil, err
	}
	var out []*Result
	for _, st := range stmts {
		r, err := s.exec(ctx, st)
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
	return out, nil
}

// sessionReader serves autocommit reads at eventual or causal consistency.
type sessionReader struct {
	r    *cluster.Router
	sess *cluster.Session
}

func (sr *sessionReader) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	v, err := sr.r.Get(ctx, sr.sess, key)
	return v.Value, v.Found, err
}

func (sr *sessionReader) Scan(ctx context.Context, start, end []byte, limit int) ([]kv.KV, error) {
	return sr.r.Scan(ctx, sr.sess, start, end, limit)
}

func (s *Session) exec(ctx context.Context, st Statement) (*Result, error) {
	switch x := st.(type) {
	case *Begin:
		if s.txn != nil {
			return nil, errors.New("there is already a transaction in progress")
		}
		s.txn = s.router.Begin()
		return &Result{Tag: "BEGIN"}, nil
	case *Commit:
		if s.txn == nil {
			return &Result{Tag: "COMMIT"}, nil
		}
		txn, failed := s.txn, s.txnFailed
		s.txn, s.txnFailed = nil, false
		if failed {
			txn.Rollback()
			return &Result{Tag: "ROLLBACK"}, nil
		}
		if err := txn.Commit(ctx); err != nil {
			return nil, err
		}
		return &Result{Tag: "COMMIT"}, nil
	case *Rollback:
		if s.txn != nil {
			s.txn.Rollback()
			s.txn, s.txnFailed = nil, false
		}
		return &Result{Tag: "ROLLBACK"}, nil
	case *SetVar:
		if x.Name != "consistency" {
			return nil, fmt.Errorf("unrecognized setting %q (supported: consistency)", x.Name)
		}
		mode, err := cluster.ParseConsistency(x.Value)
		if err != nil {
			return nil, err
		}
		s.kvSess.Mode = mode
		return &Result{Tag: "SET"}, nil
	case *Show:
		switch x.What {
		case "CONSISTENCY":
			return &Result{Columns: []string{"consistency"}, Types: []Type{TypeText}, Rows: [][]Value{{s.kvSess.Mode.String()}}, Tag: "SHOW"}, nil
		case "CLUSTER":
			return s.showCluster(), nil
		}
	}

	if s.txn != nil {
		if s.txnFailed {
			return nil, errors.New("current transaction is aborted, commands ignored until end of transaction block")
		}
		res, err := s.execIn(ctx, s.txn, st)
		if err != nil {
			s.txnFailed = true
		}
		return res, err
	}
	if _, isRead := readOnly(st); isRead && s.kvSess.Mode != cluster.Strong {
		return s.execIn(ctx, &sessionReader{r: s.router, sess: s.kvSess}, st)
	}
	var res *Result
	err := s.router.RunTxn(ctx, func(tx *cluster.Txn) error {
		var err error
		res, err = s.execIn(ctx, tx, st)
		return err
	})
	return res, err
}

func readOnly(st Statement) (Statement, bool) {
	switch x := st.(type) {
	case *Select, *Show:
		return st, true
	case *Explain:
		return readOnly(x.Stmt)
	}
	return st, false
}

func (s *Session) execIn(ctx context.Context, r Reader, st Statement) (*Result, error) {
	w, _ := r.(Writer)
	needW := func() error {
		if w == nil {
			return errors.New("cannot write outside a strongly consistent transaction")
		}
		return nil
	}
	switch x := st.(type) {
	case *Select:
		return s.execSelect(ctx, r, x)
	case *Show:
		return s.execShow(ctx, r, x)
	case *Explain:
		return s.explain(ctx, r, x.Stmt)
	case *CreateTable:
		if err := needW(); err != nil {
			return nil, err
		}
		return s.createTable(ctx, w, x)
	case *DropTable:
		if err := needW(); err != nil {
			return nil, err
		}
		return s.dropTable(ctx, w, x)
	case *CreateIndex:
		if err := needW(); err != nil {
			return nil, err
		}
		return s.createIndex(ctx, w, x)
	case *Insert:
		if err := needW(); err != nil {
			return nil, err
		}
		return s.insert(ctx, w, x)
	case *Update:
		if err := needW(); err != nil {
			return nil, err
		}
		return s.update(ctx, w, x)
	case *Delete:
		if err := needW(); err != nil {
			return nil, err
		}
		return s.delete(ctx, w, x)
	}
	return nil, fmt.Errorf("statement %T not supported here", st)
}

// ---------------------------------------------------------------------------
// Catalog

func loadTable(ctx context.Context, r Reader, name string) (*TableDef, error) {
	data, ok, err := r.Get(ctx, catalogKey(name))
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("relation %q does not exist", name)
	}
	var t TableDef
	return &t, json.Unmarshal(data, &t)
}

func saveTable(w Writer, t *TableDef) {
	data, _ := json.Marshal(t)
	w.Put(catalogKey(t.Name), data)
}

func (s *Session) createTable(ctx context.Context, w Writer, x *CreateTable) (*Result, error) {
	if _, ok, err := w.Get(ctx, catalogKey(x.Name)); err != nil {
		return nil, err
	} else if ok {
		if x.IfNotExists {
			return &Result{Tag: "CREATE TABLE"}, nil
		}
		return nil, fmt.Errorf("relation %q already exists", x.Name)
	}
	t := &TableDef{Name: x.Name, Columns: x.Columns, PK: x.PK}
	if t.PK == "" {
		return nil, errors.New("tables require a PRIMARY KEY")
	}
	pk := t.pkIndex()
	if pk < 0 {
		return nil, fmt.Errorf("primary key column %q does not exist", t.PK)
	}
	t.Columns[pk].NotNull, t.Columns[pk].PK = true, true
	seen := map[string]bool{}
	for _, c := range t.Columns {
		if seen[c.Name] {
			return nil, fmt.Errorf("column %q specified more than once", c.Name)
		}
		seen[c.Name] = true
	}
	saveTable(w, t)
	return &Result{Tag: "CREATE TABLE"}, nil
}

func (s *Session) dropTable(ctx context.Context, w Writer, x *DropTable) (*Result, error) {
	t, err := loadTable(ctx, w, x.Name)
	if err != nil {
		if x.IfExists {
			return &Result{Tag: "DROP TABLE"}, nil
		}
		return nil, err
	}
	for _, p := range [][]byte{rowPrefix(t.Name), indexTablePrefix(t.Name)} {
		kvs, err := w.Scan(ctx, p, prefixEnd(p), 0)
		if err != nil {
			return nil, err
		}
		for _, e := range kvs {
			w.Delete(e.Key)
		}
	}
	w.Delete(catalogKey(t.Name))
	return &Result{Tag: "DROP TABLE"}, nil
}

func (s *Session) createIndex(ctx context.Context, w Writer, x *CreateIndex) (*Result, error) {
	t, err := loadTable(ctx, w, x.Table)
	if err != nil {
		return nil, err
	}
	ci := t.colIndex(x.Column)
	if ci < 0 {
		return nil, fmt.Errorf("column %q does not exist", x.Column)
	}
	for _, idx := range t.Indexes {
		if idx.Name == x.Name {
			if x.IfNotExists {
				return &Result{Tag: "CREATE INDEX"}, nil
			}
			return nil, fmt.Errorf("index %q already exists", x.Name)
		}
	}
	t.Indexes = append(t.Indexes, IndexDef{Name: x.Name, Column: x.Column})
	idx := &t.Indexes[len(t.Indexes)-1]
	rows, err := fetch(ctx, w, t, accessPath{kind: "scan"})
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		w.Put(indexKey(t, idx, row[ci], row[t.pkIndex()]), rowKey(t, row[t.pkIndex()]))
	}
	saveTable(w, t)
	return &Result{Tag: "CREATE INDEX"}, nil
}

func (s *Session) execShow(ctx context.Context, r Reader, x *Show) (*Result, error) {
	switch x.What {
	case "TABLES":
		kvs, err := r.Scan(ctx, catalogPrefix, prefixEnd(catalogPrefix), 0)
		if err != nil {
			return nil, err
		}
		res := &Result{Columns: []string{"table_name"}, Types: []Type{TypeText}, Tag: "SHOW"}
		for _, e := range kvs {
			res.Rows = append(res.Rows, []Value{strings.TrimPrefix(string(e.Key), string(catalogPrefix))})
		}
		return res, nil
	case "COLUMNS":
		t, err := loadTable(ctx, r, x.Table)
		if err != nil {
			return nil, err
		}
		res := &Result{Columns: []string{"column_name", "data_type", "is_nullable", "primary_key", "indexed"},
			Types: []Type{TypeText, TypeText, TypeBool, TypeBool, TypeBool}, Tag: "SHOW"}
		for _, c := range t.Columns {
			res.Rows = append(res.Rows, []Value{c.Name, c.Type.String(), !c.NotNull, c.PK, t.index(c.Name) != nil})
		}
		return res, nil
	}
	return nil, fmt.Errorf("unsupported SHOW %s (try TABLES, COLUMNS FROM t, CLUSTER, CONSISTENCY)", x.What)
}

func (s *Session) showCluster() *Result {
	res := &Result{
		Columns: []string{"node", "region", "shard", "role", "term", "commit_index", "applied_index", "leader"},
		Types:   []Type{TypeText, TypeText, TypeInt, TypeText, TypeInt, TypeInt, TypeInt, TypeText},
		Tag:     "SHOW",
	}
	for _, n := range s.node.ClusterStatus() {
		if len(n.Raft) == 0 {
			res.Rows = append(res.Rows, []Value{n.Node, n.Region, nil, "unreachable", nil, nil, nil, nil})
		}
		for _, st := range n.Raft {
			res.Rows = append(res.Rows, []Value{n.Node, n.Region, int64(st.Group), st.State, int64(st.Term),
				int64(st.CommitIndex), int64(st.AppliedIndex), st.Leader})
		}
	}
	return res
}

// ---------------------------------------------------------------------------
// Planning

type accessPath struct {
	kind  string // "pk", "index" or "scan"
	keys  []Value
	index *IndexDef
}

func conjuncts(e Expr) []Expr {
	if b, ok := e.(*Binary); ok && b.Op == "AND" {
		return append(conjuncts(b.L), conjuncts(b.R)...)
	}
	if e == nil {
		return nil
	}
	return []Expr{e}
}

func constValue(e Expr) (Value, bool) {
	if hasColumnRef(e) || hasAggregate(e) {
		return nil, false
	}
	v, err := eval(e, &evalCtx{})
	return v, err == nil && v != nil
}

// choosePath picks the cheapest access path for table t given the WHERE
// clause: point lookups on the primary key (one shard each), equality on an
// indexed column (index scan), or a full scan of every shard. owns reports
// whether a column reference belongs to t.
func choosePath(t *TableDef, where Expr, owns func(*ColRef) bool) accessPath {
	colOf := func(e Expr) (string, bool) {
		c, ok := e.(*ColRef)
		if !ok || !owns(c) {
			return "", false
		}
		return c.Name, true
	}
	var best accessPath
	best.kind = "scan"
	for _, c := range conjuncts(where) {
		switch x := c.(type) {
		case *Binary:
			if x.Op != "=" {
				continue
			}
			col, ok := colOf(x.L)
			val, okv := constValue(x.R)
			if !ok || !okv {
				col, ok = colOf(x.R)
				val, okv = constValue(x.L)
			}
			if !ok || !okv {
				continue
			}
			if col == t.PK {
				return accessPath{kind: "pk", keys: []Value{val}}
			}
			if idx := t.index(col); idx != nil && best.kind == "scan" {
				best = accessPath{kind: "index", index: idx, keys: []Value{val}}
			}
		case *InList:
			col, ok := colOf(x.X)
			if !ok || x.Not || col != t.PK {
				continue
			}
			var keys []Value
			for _, item := range x.List {
				v, ok := constValue(item)
				if !ok {
					keys = nil
					break
				}
				keys = append(keys, v)
			}
			if keys != nil {
				best = accessPath{kind: "pk", keys: keys}
			}
		}
	}
	return best
}

func (p accessPath) describe(t *TableDef, r *cluster.Router) string {
	switch p.kind {
	case "pk":
		var parts []string
		for _, k := range p.keys {
			ck, err := coerce(k, t.Columns[t.pkIndex()].Type)
			if err != nil {
				ck = k
			}
			parts = append(parts, fmt.Sprintf("%s=%s → shard %d", t.PK, FormatValue(k), r.ShardFor(rowKey(t, ck))))
		}
		return fmt.Sprintf("PointLookup %s [%s]", t.Name, strings.Join(parts, "; "))
	case "index":
		return fmt.Sprintf("IndexScan %s using %s (%s = %s) across %d shards", t.Name, p.index.Name, p.index.Column, FormatValue(p.keys[0]), r.NumShards())
	}
	return fmt.Sprintf("FullScan %s across %d shards", t.Name, r.NumShards())
}

// fetch reads the rows selected by an access path. Callers still apply the
// full WHERE clause; the path only narrows what is read.
func fetch(ctx context.Context, r Reader, t *TableDef, p accessPath) ([][]Value, error) {
	var out [][]Value
	switch p.kind {
	case "pk":
		pkType := t.Columns[t.pkIndex()].Type
		seen := map[string]bool{}
		for _, k := range p.keys {
			ck, err := coerce(k, pkType)
			if err != nil {
				continue // cannot match any row
			}
			key := rowKey(t, ck)
			if seen[string(key)] {
				continue
			}
			seen[string(key)] = true
			data, ok, err := r.Get(ctx, key)
			if err != nil {
				return nil, err
			}
			if ok {
				row, err := decodeRow(t, data)
				if err != nil {
					return nil, err
				}
				out = append(out, row)
			}
		}
	case "index":
		ci := t.colIndex(p.index.Column)
		v, err := coerce(p.keys[0], t.Columns[ci].Type)
		if err != nil {
			return nil, nil
		}
		prefix := indexValuePrefix(t, p.index, v)
		entries, err := r.Scan(ctx, prefix, prefixEnd(prefix), 0)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			data, ok, err := r.Get(ctx, e.Value)
			if err != nil {
				return nil, err
			}
			if ok {
				row, err := decodeRow(t, data)
				if err != nil {
					return nil, err
				}
				out = append(out, row)
			}
		}
	default:
		p := rowPrefix(t.Name)
		kvs, err := r.Scan(ctx, p, prefixEnd(p), 0)
		if err != nil {
			return nil, err
		}
		for _, e := range kvs {
			row, err := decodeRow(t, e.Value)
			if err != nil {
				return nil, err
			}
			out = append(out, row)
		}
	}
	return out, nil
}

func bindings(t *TableDef, ref string) []binding {
	out := make([]binding, len(t.Columns))
	for i, c := range t.Columns {
		out[i] = binding{table: ref, name: c.Name}
	}
	return out
}

// ---------------------------------------------------------------------------
// SELECT

type source struct {
	def  *TableDef
	ref  string
	path accessPath
}

func (s *Session) sources(ctx context.Context, r Reader, st *Select) ([]source, error) {
	if st.From == nil {
		return nil, nil
	}
	refs := append([]TableRef{*st.From}, func() []TableRef {
		var out []TableRef
		for _, j := range st.Joins {
			out = append(out, j.Table)
		}
		return out
	}()...)
	var srcs []source
	for _, tr := range refs {
		def, err := loadTable(ctx, r, tr.Name)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, source{def: def, ref: tr.Ref()})
	}
	for i := range srcs {
		me := srcs[i]
		owns := func(c *ColRef) bool {
			if c.Table != "" {
				return c.Table == me.ref
			}
			if me.def.colIndex(c.Name) < 0 {
				return false
			}
			for j, o := range srcs {
				if j != i && o.def.colIndex(c.Name) >= 0 {
					return false // ambiguous unqualified reference
				}
			}
			return true
		}
		srcs[i].path = choosePath(me.def, st.Where, owns)
	}
	return srcs, nil
}

func (s *Session) execSelect(ctx context.Context, r Reader, st *Select) (*Result, error) {
	srcs, err := s.sources(ctx, r, st)
	if err != nil {
		return nil, err
	}
	var cols []binding
	rows := [][]Value{{}}
	for i, src := range srcs {
		srows, err := fetch(ctx, r, src.def, src.path)
		if err != nil {
			return nil, err
		}
		scols := bindings(src.def, src.ref)
		if i == 0 {
			cols, rows = scols, srows
			continue
		}
		cols, rows, err = join(cols, rows, scols, srows, st.Joins[i-1].On)
		if err != nil {
			return nil, err
		}
	}

	var envs []*rowEnv
	for _, row := range rows {
		env := &rowEnv{cols: cols, vals: row}
		if st.Where != nil {
			v, err := eval(st.Where, &evalCtx{row: env})
			if err != nil {
				return nil, err
			}
			if !truthy(v) {
				continue
			}
		}
		envs = append(envs, env)
	}

	// Expand * into column references.
	var items []SelectItem
	for _, it := range st.Items {
		if !it.Star {
			items = append(items, it)
			continue
		}
		matched := false
		for _, c := range cols {
			if it.StarTable == "" || it.StarTable == c.table {
				items = append(items, SelectItem{Expr: &ColRef{Table: c.table, Name: c.name}, Alias: c.name})
				matched = true
			}
		}
		if !matched && it.StarTable != "" {
			return nil, fmt.Errorf("missing FROM-clause entry for table %q", it.StarTable)
		}
	}
	if len(items) == 0 {
		return nil, errors.New("SELECT list is empty")
	}
	res := &Result{}
	for _, it := range items {
		name := it.Alias
		if name == "" {
			switch e := it.Expr.(type) {
			case *ColRef:
				name = e.Name
			case *Call:
				name = strings.ToLower(e.Name)
			default:
				name = "?column?"
			}
		}
		res.Columns = append(res.Columns, name)
	}

	aggregate := len(st.GroupBy) > 0 || st.Having != nil
	for _, it := range items {
		aggregate = aggregate || hasAggregate(it.Expr)
	}
	for _, o := range st.OrderBy {
		aggregate = aggregate || hasAggregate(o.Expr)
	}

	type outRow struct{ vals, keys []Value }
	var out []outRow
	project := func(c *evalCtx) error {
		vals := make([]Value, len(items))
		c.aliases = nil
		for i, it := range items {
			v, err := eval(it.Expr, c)
			if err != nil {
				return err
			}
			vals[i] = v
		}
		aliases := map[string]Value{}
		for i, it := range items {
			if it.Alias != "" {
				aliases[it.Alias] = vals[i]
			}
		}
		c.aliases = aliases
		if st.Having != nil {
			v, err := eval(st.Having, c)
			if err != nil {
				return err
			}
			if !truthy(v) {
				return nil
			}
		}
		keys := make([]Value, len(st.OrderBy))
		for i, o := range st.OrderBy {
			if lit, ok := o.Expr.(*Literal); ok {
				if n, ok := lit.Val.(int64); ok && n >= 1 && int(n) <= len(vals) {
					keys[i] = vals[n-1] // ORDER BY ordinal
					continue
				}
			}
			v, err := eval(o.Expr, c)
			if err != nil {
				return err
			}
			keys[i] = v
		}
		out = append(out, outRow{vals: vals, keys: keys})
		return nil
	}

	if aggregate {
		var order []string
		groups := map[string][]*rowEnv{}
		for _, env := range envs {
			var kb strings.Builder
			for _, g := range st.GroupBy {
				v, err := eval(g, &evalCtx{row: env})
				if err != nil {
					return nil, err
				}
				kb.WriteString(encodeKey(v))
				kb.WriteByte('|')
			}
			k := kb.String()
			if _, ok := groups[k]; !ok {
				order = append(order, k)
			}
			groups[k] = append(groups[k], env)
		}
		if len(st.GroupBy) == 0 && len(order) == 0 {
			order, groups[""] = []string{""}, []*rowEnv{}
		}
		for _, k := range order {
			g := groups[k]
			c := &evalCtx{group: g}
			if len(g) > 0 {
				c.row = g[0]
			}
			if err := project(c); err != nil {
				return nil, err
			}
		}
	} else {
		for _, env := range envs {
			if err := project(&evalCtx{row: env}); err != nil {
				return nil, err
			}
		}
	}

	if st.Distinct {
		seen := map[string]bool{}
		var dedup []outRow
		for _, o := range out {
			var kb strings.Builder
			for _, v := range o.vals {
				kb.WriteString(encodeKey(v))
				kb.WriteByte('|')
			}
			if !seen[kb.String()] {
				seen[kb.String()] = true
				dedup = append(dedup, o)
			}
		}
		out = dedup
	}

	if len(st.OrderBy) > 0 {
		var sortErr error
		sort.SliceStable(out, func(i, j int) bool {
			for k, o := range st.OrderBy {
				a, b := out[i].keys[k], out[j].keys[k]
				var c int
				switch {
				case a == nil && b == nil:
					continue
				case a == nil:
					c = 1 // NULLS LAST for ASC
				case b == nil:
					c = -1
				default:
					var err error
					if c, err = compare(a, b); err != nil {
						sortErr = err
						return false
					}
				}
				if c == 0 {
					continue
				}
				if o.Desc {
					return c > 0
				}
				return c < 0
			}
			return false
		})
		if sortErr != nil {
			return nil, sortErr
		}
	}

	offset, limit := 0, -1
	if st.Offset != nil {
		v, ok := constValue(st.Offset)
		n, isInt := v.(int64)
		if !ok || !isInt || n < 0 {
			return nil, errors.New("OFFSET must be a non-negative integer")
		}
		offset = int(n)
	}
	if st.Limit != nil {
		v, ok := constValue(st.Limit)
		n, isInt := v.(int64)
		if !ok || !isInt || n < 0 {
			return nil, errors.New("LIMIT must be a non-negative integer")
		}
		limit = int(n)
	}
	offset = min(offset, len(out))
	out = out[offset:]
	if limit >= 0 && limit < len(out) {
		out = out[:limit]
	}

	for _, o := range out {
		res.Rows = append(res.Rows, o.vals)
	}
	res.Types = inferTypes(len(res.Columns), res.Rows)
	res.Tag = fmt.Sprintf("SELECT %d", len(res.Rows))
	return res, nil
}

// join combines two row sets. An equality ON clause between one column from
// each side runs as a hash join; anything else is a nested-loop join.
func join(lcols []binding, lrows [][]Value, rcols []binding, rrows [][]Value, on Expr) ([]binding, [][]Value, error) {
	cols := append(slices.Clone(lcols), rcols...)
	var out [][]Value
	if b, ok := on.(*Binary); ok && b.Op == "=" {
		lref, lok := b.L.(*ColRef)
		rref, rok := b.R.(*ColRef)
		if lok && rok {
			lenv, renv := &rowEnv{cols: lcols}, &rowEnv{cols: rcols}
			li, err1 := lenv.lookup(lref)
			ri, err2 := renv.lookup(rref)
			if err1 != nil || err2 != nil { // maybe written as right = left
				li, err1 = lenv.lookup(rref)
				ri, err2 = renv.lookup(lref)
			}
			if err1 == nil && err2 == nil {
				table := map[string][]int{}
				for i, row := range rrows {
					if row[ri] != nil {
						k := encodeKey(row[ri])
						if f, ok := row[ri].(float64); ok && f == float64(int64(f)) {
							k = encodeKey(int64(f))
						}
						table[k] = append(table[k], i)
					}
				}
				for _, lrow := range lrows {
					if lrow[li] == nil {
						continue
					}
					k := encodeKey(lrow[li])
					if f, ok := lrow[li].(float64); ok && f == float64(int64(f)) {
						k = encodeKey(int64(f))
					}
					for _, i := range table[k] {
						out = append(out, append(slices.Clone(lrow), rrows[i]...))
					}
				}
				return cols, out, nil
			}
		}
	}
	for _, lrow := range lrows {
		for _, rrow := range rrows {
			row := append(slices.Clone(lrow), rrow...)
			if on != nil {
				v, err := eval(on, &evalCtx{row: &rowEnv{cols: cols, vals: row}})
				if err != nil {
					return nil, nil, err
				}
				if !truthy(v) {
					continue
				}
			}
			out = append(out, row)
		}
	}
	return cols, out, nil
}

func inferTypes(n int, rows [][]Value) []Type {
	types := make([]Type, n)
	for i := range types {
		types[i] = TypeText
		for _, r := range rows {
			if r[i] != nil {
				types[i] = typeOf(r[i])
				break
			}
		}
	}
	return types
}

// ---------------------------------------------------------------------------
// DML

func (s *Session) insert(ctx context.Context, w Writer, x *Insert) (*Result, error) {
	t, err := loadTable(ctx, w, x.Table)
	if err != nil {
		return nil, err
	}
	cols := x.Columns
	if len(cols) == 0 {
		for _, c := range t.Columns {
			cols = append(cols, c.Name)
		}
	}
	pos := make([]int, len(cols))
	for i, c := range cols {
		if pos[i] = t.colIndex(c); pos[i] < 0 {
			return nil, fmt.Errorf("column %q of relation %q does not exist", c, t.Name)
		}
	}
	inserted := map[string]bool{}
	for _, exprs := range x.Rows {
		if len(exprs) != len(cols) {
			return nil, fmt.Errorf("INSERT has %d values for %d columns", len(exprs), len(cols))
		}
		row := make([]Value, len(t.Columns))
		for i, e := range exprs {
			v, err := eval(e, &evalCtx{})
			if err != nil {
				return nil, err
			}
			row[pos[i]] = v
		}
		if err := checkRow(t, row); err != nil {
			return nil, err
		}
		key := rowKey(t, row[t.pkIndex()])
		if _, exists, err := w.Get(ctx, key); err != nil {
			return nil, err
		} else if exists || inserted[string(key)] {
			return nil, fmt.Errorf("duplicate key value violates primary key %q: %s", t.PK, FormatValue(row[t.pkIndex()]))
		}
		inserted[string(key)] = true
		writeRow(w, t, nil, row)
	}
	return &Result{Tag: fmt.Sprintf("INSERT 0 %d", len(x.Rows))}, nil
}

func checkRow(t *TableDef, row []Value) error {
	for i, c := range t.Columns {
		v, err := coerce(row[i], c.Type)
		if err != nil {
			return fmt.Errorf("column %q: %w", c.Name, err)
		}
		row[i] = v
		if v == nil && c.NotNull {
			return fmt.Errorf("null value in column %q violates not-null constraint", c.Name)
		}
	}
	return nil
}

// writeRow stores row and maintains secondary indexes. old is the previous
// version of the row (nil for inserts).
func writeRow(w Writer, t *TableDef, old, row []Value) {
	pk := t.pkIndex()
	for i := range t.Indexes {
		idx := &t.Indexes[i]
		ci := t.colIndex(idx.Column)
		if old != nil {
			w.Delete(indexKey(t, idx, old[ci], old[pk]))
		}
		w.Put(indexKey(t, idx, row[ci], row[pk]), rowKey(t, row[pk]))
	}
	if old != nil && encodeKey(old[pk]) != encodeKey(row[pk]) {
		w.Delete(rowKey(t, old[pk]))
	}
	w.Put(rowKey(t, row[pk]), encodeRow(row))
}

func deleteRow(w Writer, t *TableDef, row []Value) {
	pk := t.pkIndex()
	for i := range t.Indexes {
		idx := &t.Indexes[i]
		w.Delete(indexKey(t, idx, row[t.colIndex(idx.Column)], row[pk]))
	}
	w.Delete(rowKey(t, row[pk]))
}

// matching returns the table's rows that satisfy where.
func matching(ctx context.Context, r Reader, t *TableDef, where Expr) ([][]Value, error) {
	owns := func(c *ColRef) bool { return (c.Table == "" || c.Table == t.Name) && t.colIndex(c.Name) >= 0 }
	rows, err := fetch(ctx, r, t, choosePath(t, where, owns))
	if err != nil || where == nil {
		return rows, err
	}
	cols := bindings(t, t.Name)
	var out [][]Value
	for _, row := range rows {
		v, err := eval(where, &evalCtx{row: &rowEnv{cols: cols, vals: row}})
		if err != nil {
			return nil, err
		}
		if truthy(v) {
			out = append(out, row)
		}
	}
	return out, nil
}

func (s *Session) update(ctx context.Context, w Writer, x *Update) (*Result, error) {
	t, err := loadTable(ctx, w, x.Table)
	if err != nil {
		return nil, err
	}
	for _, set := range x.Sets {
		if t.colIndex(set.Column) < 0 {
			return nil, fmt.Errorf("column %q does not exist", set.Column)
		}
	}
	rows, err := matching(ctx, w, t, x.Where)
	if err != nil {
		return nil, err
	}
	cols := bindings(t, t.Name)
	pk := t.pkIndex()
	for _, old := range rows {
		row := slices.Clone(old)
		env := &evalCtx{row: &rowEnv{cols: cols, vals: old}}
		for _, set := range x.Sets {
			v, err := eval(set.Expr, env)
			if err != nil {
				return nil, err
			}
			row[t.colIndex(set.Column)] = v
		}
		if err := checkRow(t, row); err != nil {
			return nil, err
		}
		if encodeKey(old[pk]) != encodeKey(row[pk]) {
			if _, exists, err := w.Get(ctx, rowKey(t, row[pk])); err != nil {
				return nil, err
			} else if exists {
				return nil, fmt.Errorf("duplicate key value violates primary key %q", t.PK)
			}
		}
		writeRow(w, t, old, row)
	}
	return &Result{Tag: fmt.Sprintf("UPDATE %d", len(rows))}, nil
}

func (s *Session) delete(ctx context.Context, w Writer, x *Delete) (*Result, error) {
	t, err := loadTable(ctx, w, x.Table)
	if err != nil {
		return nil, err
	}
	rows, err := matching(ctx, w, t, x.Where)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		deleteRow(w, t, row)
	}
	return &Result{Tag: fmt.Sprintf("DELETE %d", len(rows))}, nil
}

// ---------------------------------------------------------------------------
// EXPLAIN

func (s *Session) explain(ctx context.Context, r Reader, st Statement) (*Result, error) {
	var lines []string
	add := func(depth int, format string, args ...any) {
		lines = append(lines, strings.Repeat("  ", depth)+fmt.Sprintf(format, args...))
	}
	txnMode := "single-shard 1PC or cross-shard 2PC (decided at commit)"
	switch x := st.(type) {
	case *Select:
		srcs, err := s.sources(ctx, r, x)
		if err != nil {
			return nil, err
		}
		d := 0
		add(d, "Project %d column(s)", len(x.Items))
		d++
		if x.Limit != nil || x.Offset != nil {
			add(d, "Limit/Offset")
			d++
		}
		if len(x.OrderBy) > 0 {
			var keys []string
			for _, o := range x.OrderBy {
				k := o.Expr.String()
				if o.Desc {
					k += " DESC"
				}
				keys = append(keys, k)
			}
			add(d, "Sort by %s", strings.Join(keys, ", "))
			d++
		}
		agg := len(x.GroupBy) > 0
		for _, it := range x.Items {
			agg = agg || (it.Expr != nil && hasAggregate(it.Expr))
		}
		if agg {
			var g []string
			for _, e := range x.GroupBy {
				g = append(g, e.String())
			}
			add(d, "HashAggregate group by [%s]", strings.Join(g, ", "))
			d++
		}
		if x.Where != nil {
			add(d, "Filter %s", x.Where)
			d++
		}
		if len(srcs) == 0 {
			add(d, "Values (1 row)")
		}
		for i := len(srcs) - 1; i >= 1; i-- {
			on := x.Joins[i-1].On
			kind := "NestedLoopJoin"
			if b, ok := on.(*Binary); ok && b.Op == "=" {
				_, l := b.L.(*ColRef)
				_, r := b.R.(*ColRef)
				if l && r {
					kind = "HashJoin"
				}
			}
			if on != nil {
				add(d, "%s on %s", kind, on)
			} else {
				add(d, "CrossJoin")
			}
			d++
			add(d, "%s", srcs[i].path.describe(srcs[i].def, s.router))
		}
		if len(srcs) > 0 {
			add(d, "%s", srcs[0].path.describe(srcs[0].def, s.router))
		}
		mode := s.kvSess.Mode.String()
		if s.txn != nil || mode == "strong" {
			mode = "strong (leader reads via ReadIndex, validated at commit)"
		}
		add(0, "-- consistency: %s", mode)
	case *Update, *Delete:
		var table string
		var where Expr
		if u, ok := x.(*Update); ok {
			table, where = u.Table, u.Where
			add(0, "Update %s", table)
		} else {
			d := x.(*Delete)
			table, where = d.Table, d.Where
			add(0, "Delete from %s", table)
		}
		t, err := loadTable(ctx, r, table)
		if err != nil {
			return nil, err
		}
		owns := func(c *ColRef) bool { return t.colIndex(c.Name) >= 0 }
		if where != nil {
			add(1, "Filter %s", where)
		}
		add(2, "%s", choosePath(t, where, owns).describe(t, s.router))
		add(0, "-- commit: %s", txnMode)
	case *Insert:
		add(0, "Insert into %s (%d row(s))", x.Table, len(x.Rows))
		add(0, "-- commit: %s", txnMode)
	default:
		add(0, "%T (no plan)", st)
	}
	res := &Result{Columns: []string{"QUERY PLAN"}, Types: []Type{TypeText}, Tag: "EXPLAIN"}
	for _, l := range lines {
		res.Rows = append(res.Rows, []Value{l})
	}
	return res, nil
}
