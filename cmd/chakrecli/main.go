// Command chakrecli is an interactive SQL shell for chakreDB over HTTP.
//
//	chakrecli --addr 127.0.0.1:9080
//	chakrecli -e "SELECT * FROM users"
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

type result struct {
	Columns []string `json:"columns"`
	Rows    [][]any  `json:"rows"`
	Tag     string   `json:"tag"`
}

type response struct {
	Results []result `json:"results"`
	Error   string   `json:"error"`
	Session string   `json:"session"`
	InTxn   bool     `json:"in_transaction"`
}

type client struct {
	addr    string
	session string
	inTxn   bool
}

func (c *client) exec(q string) error {
	body, _ := json.Marshal(map[string]string{"query": q, "session": c.session})
	start := time.Now()
	resp, err := http.Post("http://"+c.addr+"/sql", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var r response
	if err := json.Unmarshal(data, &r); err != nil {
		return fmt.Errorf("bad response (%s): %s", resp.Status, data)
	}
	c.session, c.inTxn = r.Session, r.InTxn
	for _, res := range r.Results {
		if len(res.Columns) > 0 {
			printTable(res)
		} else {
			fmt.Println(res.Tag)
		}
	}
	if r.Error != "" {
		return fmt.Errorf("%s", r.Error)
	}
	fmt.Printf("(%v)\n", time.Since(start).Round(time.Microsecond))
	return nil
}

func cell(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case float64:
		if x == float64(int64(x)) && x < 1e15 && x > -1e15 {
			return fmt.Sprintf("%d", int64(x))
		}
		return fmt.Sprintf("%g", x)
	}
	return fmt.Sprint(v)
}

func printTable(r result) {
	widths := make([]int, len(r.Columns))
	for i, c := range r.Columns {
		widths[i] = utf8.RuneCountInString(c)
	}
	cells := make([][]string, len(r.Rows))
	for i, row := range r.Rows {
		cells[i] = make([]string, len(row))
		for j, v := range row {
			cells[i][j] = cell(v)
			widths[j] = max(widths[j], utf8.RuneCountInString(cells[i][j]))
		}
	}
	line := func(vals []string) {
		parts := make([]string, len(vals))
		for i, v := range vals {
			parts[i] = " " + v + strings.Repeat(" ", widths[i]-utf8.RuneCountInString(v)) + " "
		}
		fmt.Println(strings.Join(parts, "|"))
	}
	line(r.Columns)
	seps := make([]string, len(widths))
	for i, w := range widths {
		seps[i] = strings.Repeat("-", w+2)
	}
	fmt.Println(strings.Join(seps, "+"))
	for _, row := range cells {
		line(row)
	}
	fmt.Printf("(%d row%s)\n", len(r.Rows), map[bool]string{true: "", false: "s"}[len(r.Rows) == 1])
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9080", "node HTTP address")
	execute := flag.String("e", "", "execute a statement and exit")
	flag.Parse()
	c := &client{addr: *addr}
	if *execute != "" {
		if err := c.exec(*execute); err != nil {
			fmt.Fprintln(os.Stderr, "ERROR:", err)
			os.Exit(1)
		}
		return
	}
	fmt.Printf("chakreDB shell — connected to %s. End statements with ';'. \\q quits, \\status shows the cluster.\n", *addr)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<20)
	var stmt strings.Builder
	for {
		prompt := "chakredb> "
		if stmt.Len() > 0 {
			prompt = "       -> "
		} else if c.inTxn {
			prompt = "chakredb*> "
		}
		fmt.Print(prompt)
		if !in.Scan() {
			fmt.Println()
			return
		}
		line := strings.TrimSpace(in.Text())
		if stmt.Len() == 0 {
			switch line {
			case "\\q", "quit", "exit":
				return
			case "\\status":
				line = "SHOW CLUSTER;"
			case "":
				continue
			}
		}
		stmt.WriteString(line)
		stmt.WriteString("\n")
		if strings.HasSuffix(line, ";") {
			if err := c.exec(stmt.String()); err != nil {
				fmt.Println("ERROR:", err)
			}
			stmt.Reset()
		}
	}
}
