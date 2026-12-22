package sql

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"chakredb/internal/cluster"
)

func TestParse(t *testing.T) {
	ok := []string{
		"SELECT 1",
		"select a, b as bee, count(*) from t where a = 1 and (b > 2 or c is not null) group by a, b having count(*) > 1 order by 2 desc limit 10 offset 5",
		"SELECT u.name, o.total FROM users u JOIN orders o ON u.id = o.user_id WHERE o.total BETWEEN 10 AND 20",
		"INSERT INTO t (a, b) VALUES (1, 'x''y'), (-2, NULL)",
		"UPDATE t SET a = a + 1, b = 'z' WHERE id IN (1, 2, 3)",
		"DELETE FROM t WHERE name LIKE 'a%'",
		"CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL, score FLOAT)",
		"CREATE TABLE t (id INT, PRIMARY KEY (id))",
		"CREATE INDEX idx ON t (name)",
		"BEGIN; COMMIT; ROLLBACK",
		"SET consistency = 'eventual'",
		"EXPLAIN SELECT * FROM t WHERE id = 3",
		"SHOW TABLES", "DESCRIBE t", "SELECT DISTINCT a FROM t -- trailing comment",
	}
	for _, q := range ok {
		if _, err := Parse(q); err != nil {
			t.Errorf("Parse(%q): %v", q, err)
		}
	}
	bad := []string{"SELECT", "SELECT * FROM", "INSERT t VALUES (1)", "SELECT 'unterminated", "UPDATE t SET", "SELECT a FROM t WHERE a NOT 3"}
	for _, q := range bad {
		if _, err := Parse(q); err == nil {
			t.Errorf("Parse(%q) should fail", q)
		}
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{"SELECT a FROM t WHERE b = 1", "INSERT INTO t VALUES (1,'a')", "UPDATE t SET x = -1.5e3"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, q string) {
		Parse(q) // must not panic
	})
}

func TestKeyEncodingOrder(t *testing.T) {
	ints := []int64{-1 << 62, -5, -1, 0, 1, 7, 1 << 40}
	for i := 1; i < len(ints); i++ {
		if encodeKey(ints[i-1]) >= encodeKey(ints[i]) {
			t.Fatalf("int encoding not ordered at %d", ints[i])
		}
	}
	floats := []float64{-1e9, -2.5, -0.1, 0, 0.1, 3.14, 1e9}
	for i := 1; i < len(floats); i++ {
		if encodeKey(floats[i-1]) >= encodeKey(floats[i]) {
			t.Fatalf("float encoding not ordered at %g", floats[i])
		}
	}
}

func newSQL(t *testing.T) (*cluster.LocalCluster, *Session) {
	lc, err := cluster.StartLocal(t.TempDir(), cluster.LocalOptions{Nodes: 3, Shards: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lc.Stop)
	return lc, NewSession(lc.Node("n1"))
}

func run(t *testing.T, s *Session, q string) *Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := s.Execute(ctx, q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return res[len(res)-1]
}

func rowsString(r *Result) string {
	var lines []string
	for _, row := range r.Rows {
		var cells []string
		for _, v := range row {
			cells = append(cells, FormatValue(v))
		}
		lines = append(lines, strings.Join(cells, ","))
	}
	return strings.Join(lines, ";")
}

func TestSQLEndToEnd(t *testing.T) {
	lc, s := newSQL(t)
	run(t, s, `CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, city TEXT, age INT)`)
	run(t, s, `CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, total FLOAT)`)
	run(t, s, `INSERT INTO users VALUES (1, 'ada', 'london', 36), (2, 'grace', 'nyc', 45), (3, 'linus', 'portland', 28), (4, 'barbara', 'nyc', 52)`)
	run(t, s, `INSERT INTO orders VALUES (10, 1, 9.5), (11, 1, 20), (12, 2, 5.25), (13, 4, 100)`)

	if got := rowsString(run(t, s, `SELECT name FROM users WHERE id = 3`)); got != "linus" {
		t.Fatalf("point lookup: %s", got)
	}
	if got := rowsString(run(t, s, `SELECT name, age FROM users WHERE age > 30 ORDER BY age DESC`)); got != "barbara,52;grace,45;ada,36" {
		t.Fatalf("filter+sort: %s", got)
	}
	if got := rowsString(run(t, s, `SELECT city, count(*), avg(age) FROM users GROUP BY city ORDER BY city`)); got != "london,1,36;nyc,2,48.5;portland,1,28" {
		t.Fatalf("group by: %s", got)
	}
	if got := rowsString(run(t, s, `SELECT u.name, sum(o.total) AS spent FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.name ORDER BY spent DESC`)); got != "barbara,100;ada,29.5;grace,5.25" {
		t.Fatalf("join: %s", got)
	}
	if got := rowsString(run(t, s, `SELECT count(*) FROM users WHERE name LIKE '%a%' AND city IN ('nyc', 'london')`)); got != "3" {
		t.Fatalf("like/in: %s", got)
	}

	// Secondary index: backfilled, maintained on update, and chosen by the planner.
	run(t, s, `CREATE INDEX users_city ON users (city)`)
	plan := rowsString(run(t, s, `EXPLAIN SELECT * FROM users WHERE city = 'nyc'`))
	if !strings.Contains(plan, "IndexScan users using users_city") {
		t.Fatalf("planner ignored index: %s", plan)
	}
	run(t, s, `UPDATE users SET city = 'boston' WHERE id = 2`)
	if got := rowsString(run(t, s, `SELECT name FROM users WHERE city = 'nyc'`)); got != "barbara" {
		t.Fatalf("index after update: %s", got)
	}
	if got := rowsString(run(t, s, `SELECT name FROM users WHERE city = 'boston'`)); got != "grace" {
		t.Fatalf("index after update: %s", got)
	}

	// Constraints.
	ctx := context.Background()
	if _, err := s.Execute(ctx, `INSERT INTO users VALUES (1, 'dup', 'x', 1)`); err == nil {
		t.Fatal("duplicate primary key accepted")
	}
	if _, err := s.Execute(ctx, `INSERT INTO users (id) VALUES (99)`); err == nil {
		t.Fatal("NOT NULL violated")
	}

	// Explicit transactions: rollback discards, commit applies atomically.
	run(t, s, `BEGIN`)
	run(t, s, `DELETE FROM orders WHERE user_id = 1`)
	if got := rowsString(run(t, s, `SELECT count(*) FROM orders`)); got != "2" {
		t.Fatalf("read-your-writes in txn: %s", got)
	}
	run(t, s, `ROLLBACK`)
	if got := rowsString(run(t, s, `SELECT count(*) FROM orders`)); got != "4" {
		t.Fatalf("rollback leaked writes: %s", got)
	}
	run(t, s, `BEGIN; UPDATE orders SET total = total * 2 WHERE user_id = 1; DELETE FROM users WHERE id = 3; COMMIT`)
	if got := rowsString(run(t, s, `SELECT sum(total) FROM orders WHERE user_id = 1`)); got != "59" {
		t.Fatalf("commit: %s", got)
	}

	// A conflicting concurrent transaction must abort.
	other := NewSession(lc.Node("n2"))
	run(t, s, `BEGIN`)
	run(t, s, `SELECT age FROM users WHERE id = 1`)
	run(t, other, `UPDATE users SET age = 37 WHERE id = 1`)
	// The conflict is detected either when the stale row is re-read by the
	// UPDATE or by validation at COMMIT; either way the update is lost.
	_, updErr := s.Execute(ctx, `UPDATE users SET age = age + 100 WHERE id = 1`)
	res, commitErr := s.Execute(ctx, `COMMIT`)
	if updErr == nil && commitErr == nil {
		t.Fatal("lost update: conflicting transaction committed")
	}
	if updErr != nil && (commitErr != nil || res[0].Tag != "ROLLBACK") {
		t.Fatalf("failed transaction should end with ROLLBACK, got %v %v", res, commitErr)
	}
	if got := rowsString(run(t, s, `SELECT age FROM users WHERE id = 1`)); got != "37" {
		t.Fatalf("after conflict: %s", got)
	}

	// Other nodes see the same data, at any consistency level.
	for _, mode := range []string{"strong", "causal", "eventual"} {
		other := NewSession(lc.Node("n3"))
		run(t, other, fmt.Sprintf("SET consistency = %s", mode))
		deadline := time.Now().Add(3 * time.Second)
		for {
			got := rowsString(run(t, other, `SELECT count(*) FROM users`))
			if got == "3" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s read from n3: %s", mode, got)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	run(t, s, `DROP TABLE orders`)
	if got := rowsString(run(t, s, `SHOW TABLES`)); got != "users" {
		t.Fatalf("show tables: %s", got)
	}
}
