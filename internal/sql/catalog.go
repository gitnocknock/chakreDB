package sql

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
)

// Key layout in the distributed KV store. Every SQL key starts with 0x01 to
// keep it apart from raw KV API keys.
//
//	\x01c/<table>                              table descriptor (JSON)
//	\x01r/<table>/<enc(pk)>                    row (JSON array, column order)
//	\x01x/<table>/<index>/<enc(val)>/<enc(pk)> secondary index entry -> row key
//
// enc() is order-preserving within a type and contains only [0-9a-f] after a
// one-byte type tag, so "/" separators are unambiguous.

type IndexDef struct {
	Name   string `json:"name"`
	Column string `json:"column"`
}

type TableDef struct {
	Name    string      `json:"name"`
	Columns []ColumnDef `json:"columns"`
	PK      string      `json:"pk"`
	Indexes []IndexDef  `json:"indexes,omitempty"`
}

func (t *TableDef) colIndex(name string) int {
	for i, c := range t.Columns {
		if c.Name == name {
			return i
		}
	}
	return -1
}

func (t *TableDef) pkIndex() int { return t.colIndex(t.PK) }

func (t *TableDef) index(col string) *IndexDef {
	for i := range t.Indexes {
		if t.Indexes[i].Column == col {
			return &t.Indexes[i]
		}
	}
	return nil
}

func catalogKey(table string) []byte { return []byte("\x01c/" + table) }

var catalogPrefix = []byte("\x01c/")

func rowPrefix(table string) []byte { return []byte("\x01r/" + table + "/") }

func rowKey(t *TableDef, pk Value) []byte { return append(rowPrefix(t.Name), encodeKey(pk)...) }

func indexTablePrefix(table string) []byte { return []byte("\x01x/" + table + "/") }

func indexValuePrefix(t *TableDef, idx *IndexDef, v Value) []byte {
	k := append(indexTablePrefix(t.Name), idx.Name+"/"...)
	k = append(k, encodeKey(v)...)
	return append(k, '/')
}

func indexKey(t *TableDef, idx *IndexDef, v, pk Value) []byte {
	return append(indexValuePrefix(t, idx, v), encodeKey(pk)...)
}

// prefixEnd returns the smallest key greater than every key with prefix p.
func prefixEnd(p []byte) []byte {
	end := bytes.Clone(p)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

func encodeKey(v Value) string {
	switch x := v.(type) {
	case nil:
		return "n"
	case bool:
		if x {
			return "b1"
		}
		return "b0"
	case int64:
		return "i" + fmt.Sprintf("%016x", uint64(x)^(1<<63))
	case float64:
		bits := math.Float64bits(x)
		if x >= 0 {
			bits ^= 1 << 63
		} else {
			bits = ^bits
		}
		return "f" + fmt.Sprintf("%016x", bits)
	case string:
		return "s" + hex.EncodeToString([]byte(x))
	}
	return "?"
}

// coerce converts v to the column type, rejecting lossy conversions.
func coerce(v Value, t Type) (Value, error) {
	if v == nil {
		return nil, nil
	}
	switch t {
	case TypeInt:
		switch x := v.(type) {
		case int64:
			return x, nil
		case float64:
			if x == math.Trunc(x) {
				return int64(x), nil
			}
		case string:
			if i, err := strconv.ParseInt(x, 10, 64); err == nil {
				return i, nil
			}
		}
	case TypeFloat:
		switch x := v.(type) {
		case int64:
			return float64(x), nil
		case float64:
			return x, nil
		case string:
			if f, err := strconv.ParseFloat(x, 64); err == nil {
				return f, nil
			}
		}
	case TypeText:
		if s, ok := v.(string); ok {
			return s, nil
		}
		return FormatValue(v), nil
	case TypeBool:
		switch x := v.(type) {
		case bool:
			return x, nil
		case string:
			if b, err := strconv.ParseBool(x); err == nil {
				return b, nil
			}
		}
	}
	return nil, fmt.Errorf("value %s is not a valid %s", FormatValue(v), t)
}

func encodeRow(vals []Value) []byte {
	data, _ := json.Marshal(vals)
	return data
}

func decodeRow(t *TableDef, data []byte) ([]Value, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	out := make([]Value, len(t.Columns))
	for i, c := range t.Columns {
		if i >= len(raw) || string(raw[i]) == "null" {
			continue
		}
		switch c.Type {
		case TypeInt:
			var n int64
			if err := json.Unmarshal(raw[i], &n); err != nil {
				return nil, err
			}
			out[i] = n
		case TypeFloat:
			var f float64
			if err := json.Unmarshal(raw[i], &f); err != nil {
				return nil, err
			}
			out[i] = f
		case TypeBool:
			var b bool
			if err := json.Unmarshal(raw[i], &b); err != nil {
				return nil, err
			}
			out[i] = b
		default:
			var s string
			if err := json.Unmarshal(raw[i], &s); err != nil {
				return nil, err
			}
			out[i] = s
		}
	}
	return out, nil
}
