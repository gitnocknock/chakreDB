// Package sql implements chakreDB's SQL dialect: a hand-written lexer and
// recursive-descent (precedence-climbing) parser, a rule-based planner that
// picks primary-key lookups, secondary-index scans or full scans, and a
// row-at-a-time executor that runs every statement inside a distributed
// transaction.
package sql

import (
	"fmt"
	"strings"
)

type Type int

const (
	TypeNull Type = iota
	TypeInt
	TypeFloat
	TypeText
	TypeBool
)

func (t Type) String() string {
	return [...]string{"NULL", "INT", "FLOAT", "TEXT", "BOOL"}[t]
}

func parseType(s string) (Type, bool) {
	switch strings.ToUpper(s) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "INT8", "INT4", "SERIAL":
		return TypeInt, true
	case "FLOAT", "DOUBLE", "REAL", "NUMERIC", "DECIMAL", "FLOAT8":
		return TypeFloat, true
	case "TEXT", "VARCHAR", "STRING", "CHAR":
		return TypeText, true
	case "BOOL", "BOOLEAN":
		return TypeBool, true
	}
	return TypeNull, false
}

// Value is one of: nil, int64, float64, string, bool.
type Value any

func typeOf(v Value) Type {
	switch v.(type) {
	case int64:
		return TypeInt
	case float64:
		return TypeFloat
	case string:
		return TypeText
	case bool:
		return TypeBool
	}
	return TypeNull
}

func FormatValue(v Value) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "true"
		}
		return "false"
	case float64:
		return fmt.Sprintf("%g", x)
	default:
		return fmt.Sprint(x)
	}
}

type Statement interface{ stmt() }

type ColumnDef struct {
	Name    string
	Type    Type
	NotNull bool
	PK      bool
}

type CreateTable struct {
	Name        string
	Columns     []ColumnDef
	PK          string
	IfNotExists bool
}

type DropTable struct {
	Name     string
	IfExists bool
}

type CreateIndex struct {
	Name, Table, Column string
	IfNotExists         bool
}

type Insert struct {
	Table   string
	Columns []string
	Rows    [][]Expr
}

type SelectItem struct {
	Expr      Expr
	Alias     string
	Star      bool
	StarTable string
}

type TableRef struct{ Name, Alias string }

func (t TableRef) Ref() string {
	if t.Alias != "" {
		return t.Alias
	}
	return t.Name
}

type Join struct {
	Table TableRef
	On    Expr
}

type OrderItem struct {
	Expr Expr
	Desc bool
}

type Select struct {
	Distinct bool
	Items    []SelectItem
	From     *TableRef
	Joins    []Join
	Where    Expr
	GroupBy  []Expr
	Having   Expr
	OrderBy  []OrderItem
	Limit    Expr
	Offset   Expr
}

type SetClause struct {
	Column string
	Expr   Expr
}

type Update struct {
	Table string
	Sets  []SetClause
	Where Expr
}

type Delete struct {
	Table string
	Where Expr
}

type Begin struct{}
type Commit struct{}
type Rollback struct{}

type SetVar struct{ Name, Value string }

type Show struct{ What, Table string }

type Explain struct{ Stmt Statement }

func (*CreateTable) stmt() {}
func (*DropTable) stmt()   {}
func (*CreateIndex) stmt() {}
func (*Insert) stmt()      {}
func (*Select) stmt()      {}
func (*Update) stmt()      {}
func (*Delete) stmt()      {}
func (*Begin) stmt()       {}
func (*Commit) stmt()      {}
func (*Rollback) stmt()    {}
func (*SetVar) stmt()      {}
func (*Show) stmt()        {}
func (*Explain) stmt()     {}

// Expressions

type Expr interface{ String() string }

type Literal struct{ Val Value }

type ColRef struct{ Table, Name string }

type Binary struct {
	Op   string
	L, R Expr
}

type Unary struct {
	Op string
	X  Expr
}

type IsNull struct {
	X   Expr
	Not bool
}

type InList struct {
	X    Expr
	List []Expr
	Not  bool
}

type Between struct {
	X, Lo, Hi Expr
	Not       bool
}

type Like struct {
	X, Pattern Expr
	Not        bool
}

type Call struct {
	Name     string
	Args     []Expr
	Star     bool
	Distinct bool
}

func (e *Literal) String() string {
	if s, ok := e.Val.(string); ok {
		return "'" + strings.ReplaceAll(s, "'", "''") + "'"
	}
	return FormatValue(e.Val)
}

func (e *ColRef) String() string {
	if e.Table != "" {
		return e.Table + "." + e.Name
	}
	return e.Name
}

func (e *Binary) String() string { return "(" + e.L.String() + " " + e.Op + " " + e.R.String() + ")" }
func (e *Unary) String() string {
	if e.Op == "NOT" {
		return "NOT " + e.X.String()
	}
	return e.Op + e.X.String()
}
func (e *IsNull) String() string {
	if e.Not {
		return e.X.String() + " IS NOT NULL"
	}
	return e.X.String() + " IS NULL"
}
func (e *InList) String() string {
	parts := make([]string, len(e.List))
	for i, x := range e.List {
		parts[i] = x.String()
	}
	not := ""
	if e.Not {
		not = "NOT "
	}
	return e.X.String() + " " + not + "IN (" + strings.Join(parts, ", ") + ")"
}
func (e *Between) String() string {
	not := ""
	if e.Not {
		not = "NOT "
	}
	return e.X.String() + " " + not + "BETWEEN " + e.Lo.String() + " AND " + e.Hi.String()
}
func (e *Like) String() string {
	not := ""
	if e.Not {
		not = "NOT "
	}
	return e.X.String() + " " + not + "LIKE " + e.Pattern.String()
}
func (e *Call) String() string {
	if e.Star {
		return strings.ToLower(e.Name) + "(*)"
	}
	parts := make([]string, len(e.Args))
	for i, x := range e.Args {
		parts[i] = x.String()
	}
	d := ""
	if e.Distinct {
		d = "DISTINCT "
	}
	return strings.ToLower(e.Name) + "(" + d + strings.Join(parts, ", ") + ")"
}
