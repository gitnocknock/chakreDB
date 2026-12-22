package sql

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

type tokKind int

const (
	tEOF tokKind = iota
	tIdent
	tQuoted // "quoted identifier"
	tNumber
	tString
	tSym
)

type token struct {
	kind tokKind
	text string
	pos  int
}

func lex(src string) ([]token, error) {
	var toks []token
	i := 0
	for i < len(src) {
		c := rune(src[i])
		switch {
		case unicode.IsSpace(c):
			i++
		case c == '-' && i+1 < len(src) && src[i+1] == '-':
			for i < len(src) && src[i] != '\n' {
				i++
			}
		case unicode.IsLetter(c) || c == '_':
			j := i
			for j < len(src) && (unicode.IsLetter(rune(src[j])) || unicode.IsDigit(rune(src[j])) || src[j] == '_') {
				j++
			}
			toks = append(toks, token{tIdent, src[i:j], i})
			i = j
		case unicode.IsDigit(c) || (c == '.' && i+1 < len(src) && unicode.IsDigit(rune(src[i+1]))):
			j := i
			for j < len(src) && (unicode.IsDigit(rune(src[j])) || src[j] == '.' || src[j] == 'e' || src[j] == 'E' ||
				((src[j] == '+' || src[j] == '-') && (src[j-1] == 'e' || src[j-1] == 'E'))) {
				j++
			}
			toks = append(toks, token{tNumber, src[i:j], i})
			i = j
		case c == '\'' || c == '"':
			q := src[i]
			var sb strings.Builder
			j := i + 1
			for {
				if j >= len(src) {
					return nil, fmt.Errorf("unterminated quoted literal at position %d", i)
				}
				if src[j] == q {
					if j+1 < len(src) && src[j+1] == q {
						sb.WriteByte(q)
						j += 2
						continue
					}
					break
				}
				sb.WriteByte(src[j])
				j++
			}
			kind := tString
			if q == '"' {
				kind = tQuoted
			}
			toks = append(toks, token{kind, sb.String(), i})
			i = j + 1
		default:
			two := ""
			if i+1 < len(src) {
				two = src[i : i+2]
			}
			switch two {
			case "<=", ">=", "<>", "!=", "||":
				toks = append(toks, token{tSym, two, i})
				i += 2
				continue
			}
			if strings.ContainsRune("(),;*+-/%=<>.", c) {
				toks = append(toks, token{tSym, string(c), i})
				i++
				continue
			}
			return nil, fmt.Errorf("unexpected character %q at position %d", c, i)
		}
	}
	return append(toks, token{tEOF, "", len(src)}), nil
}

var reserved = map[string]bool{}

func init() {
	for _, k := range strings.Fields(`SELECT FROM WHERE GROUP BY ORDER LIMIT OFFSET JOIN INNER LEFT ON AS AND OR NOT
		IN IS NULL LIKE BETWEEN HAVING ASC DESC INSERT INTO VALUES UPDATE SET DELETE CREATE TABLE DROP INDEX
		PRIMARY KEY BEGIN COMMIT ROLLBACK EXPLAIN SHOW TRUE FALSE DISTINCT CROSS`) {
		reserved[k] = true
	}
}

type parser struct {
	toks []token
	pos  int
}

// Parse parses one or more semicolon-separated statements.
func Parse(src string) ([]Statement, error) {
	toks, err := lex(src)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	var out []Statement
	for {
		for p.acceptSym(";") {
		}
		if p.peek().kind == tEOF {
			return out, nil
		}
		s, err := p.statement()
		if err != nil {
			return nil, err
		}
		out = append(out, s)
		if !p.acceptSym(";") && p.peek().kind != tEOF {
			return nil, p.errorf("expected ; or end of input")
		}
	}
}

func (p *parser) peek() token { return p.toks[p.pos] }
func (p *parser) peekN(n int) token {
	if p.pos+n < len(p.toks) {
		return p.toks[p.pos+n]
	}
	return p.toks[len(p.toks)-1]
}
func (p *parser) next() token {
	t := p.toks[p.pos]
	if t.kind != tEOF {
		p.pos++
	}
	return t
}

func (p *parser) errorf(format string, args ...any) error {
	t := p.peek()
	near := t.text
	if t.kind == tEOF {
		near = "end of input"
	}
	return fmt.Errorf("syntax error at position %d near %q: %s", t.pos, near, fmt.Sprintf(format, args...))
}

func (p *parser) isKw(kw string) bool {
	t := p.peek()
	return t.kind == tIdent && strings.EqualFold(t.text, kw)
}

func (p *parser) acceptKw(kws ...string) bool {
	for i, kw := range kws {
		t := p.peekN(i)
		if t.kind != tIdent || !strings.EqualFold(t.text, kw) {
			return false
		}
	}
	p.pos += len(kws)
	return true
}

func (p *parser) expectKw(kws ...string) error {
	if !p.acceptKw(kws...) {
		return p.errorf("expected %s", strings.Join(kws, " "))
	}
	return nil
}

func (p *parser) acceptSym(s string) bool {
	if t := p.peek(); t.kind == tSym && t.text == s {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expectSym(s string) error {
	if !p.acceptSym(s) {
		return p.errorf("expected %q", s)
	}
	return nil
}

func (p *parser) ident() (string, error) {
	t := p.peek()
	switch {
	case t.kind == tQuoted:
		p.pos++
		return t.text, nil
	case t.kind == tIdent && !reserved[strings.ToUpper(t.text)]:
		p.pos++
		return strings.ToLower(t.text), nil
	}
	return "", p.errorf("expected identifier")
}

func (p *parser) statement() (Statement, error) {
	switch {
	case p.acceptKw("SELECT"):
		return p.selectStmt()
	case p.acceptKw("INSERT"):
		return p.insert()
	case p.acceptKw("UPDATE"):
		return p.update()
	case p.acceptKw("DELETE"):
		return p.delete()
	case p.acceptKw("CREATE", "TABLE"):
		return p.createTable()
	case p.acceptKw("CREATE", "INDEX"):
		return p.createIndex()
	case p.acceptKw("DROP", "TABLE"):
		s := &DropTable{}
		s.IfExists = p.acceptKw("IF", "EXISTS")
		var err error
		s.Name, err = p.ident()
		return s, err
	case p.acceptKw("BEGIN"), p.acceptKw("START", "TRANSACTION"):
		p.acceptKw("TRANSACTION")
		return &Begin{}, nil
	case p.acceptKw("COMMIT"), p.acceptKw("END"):
		return &Commit{}, nil
	case p.acceptKw("ROLLBACK"), p.acceptKw("ABORT"):
		return &Rollback{}, nil
	case p.acceptKw("EXPLAIN"):
		s, err := p.statement()
		if err != nil {
			return nil, err
		}
		return &Explain{Stmt: s}, nil
	case p.acceptKw("SET"):
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if !p.acceptSym("=") && !p.acceptKw("TO") {
			return nil, p.errorf("expected = or TO")
		}
		t := p.next()
		if t.kind == tEOF {
			return nil, p.errorf("expected value")
		}
		return &SetVar{Name: name, Value: strings.ToLower(t.text)}, nil
	case p.acceptKw("SHOW"):
		t := p.next()
		what := strings.ToUpper(t.text)
		s := &Show{What: what}
		if what == "COLUMNS" {
			if !p.acceptKw("FROM") {
				return nil, p.errorf("expected FROM")
			}
			var err error
			s.Table, err = p.ident()
			return s, err
		}
		return s, nil
	case p.acceptKw("DESCRIBE"):
		name, err := p.ident()
		return &Show{What: "COLUMNS", Table: name}, err
	}
	return nil, p.errorf("unsupported statement")
}

func (p *parser) createTable() (Statement, error) {
	s := &CreateTable{}
	s.IfNotExists = p.acceptKw("IF", "NOT", "EXISTS")
	var err error
	if s.Name, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	for {
		if p.acceptKw("PRIMARY", "KEY") {
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			if s.PK, err = p.ident(); err != nil {
				return nil, err
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
		} else {
			var c ColumnDef
			if c.Name, err = p.ident(); err != nil {
				return nil, err
			}
			tt := p.next()
			typ, ok := parseType(tt.text)
			if tt.kind != tIdent || !ok {
				return nil, fmt.Errorf("unknown column type %q", tt.text)
			}
			c.Type = typ
			if p.acceptSym("(") { // VARCHAR(255) etc.
				for !p.acceptSym(")") {
					if p.next().kind == tEOF {
						return nil, p.errorf("unterminated type modifier")
					}
				}
			}
			for {
				switch {
				case p.acceptKw("PRIMARY", "KEY"):
					c.PK, c.NotNull = true, true
					continue
				case p.acceptKw("NOT", "NULL"):
					c.NotNull = true
					continue
				case p.acceptKw("NULL"):
					continue
				}
				break
			}
			if c.PK {
				if s.PK != "" {
					return nil, fmt.Errorf("multiple primary keys")
				}
				s.PK = c.Name
			}
			s.Columns = append(s.Columns, c)
		}
		if p.acceptSym(")") {
			break
		}
		if err := p.expectSym(","); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (p *parser) createIndex() (Statement, error) {
	s := &CreateIndex{}
	s.IfNotExists = p.acceptKw("IF", "NOT", "EXISTS")
	var err error
	if s.Name, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectKw("ON"); err != nil {
		return nil, err
	}
	if s.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	if s.Column, err = p.ident(); err != nil {
		return nil, err
	}
	return s, p.expectSym(")")
}

func (p *parser) insert() (Statement, error) {
	if err := p.expectKw("INTO"); err != nil {
		return nil, err
	}
	s := &Insert{}
	var err error
	if s.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if p.acceptSym("(") {
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			s.Columns = append(s.Columns, c)
			if p.acceptSym(")") {
				break
			}
			if err := p.expectSym(","); err != nil {
				return nil, err
			}
		}
	}
	if err := p.expectKw("VALUES"); err != nil {
		return nil, err
	}
	for {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		row, err := p.exprList()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		s.Rows = append(s.Rows, row)
		if !p.acceptSym(",") {
			return s, nil
		}
	}
}

func (p *parser) exprList() ([]Expr, error) {
	var out []Expr
	for {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		out = append(out, e)
		if !p.acceptSym(",") {
			return out, nil
		}
	}
}

func (p *parser) tableRef() (TableRef, error) {
	var t TableRef
	var err error
	if t.Name, err = p.ident(); err != nil {
		return t, err
	}
	if p.acceptKw("AS") {
		t.Alias, err = p.ident()
	} else if tk := p.peek(); (tk.kind == tIdent && !reserved[strings.ToUpper(tk.text)]) || tk.kind == tQuoted {
		t.Alias, err = p.ident()
	}
	return t, err
}

func (p *parser) selectStmt() (Statement, error) {
	s := &Select{}
	s.Distinct = p.acceptKw("DISTINCT")
	for {
		var item SelectItem
		switch {
		case p.acceptSym("*"):
			item.Star = true
		case p.peek().kind == tIdent && p.peekN(1).text == "." && p.peekN(2).text == "*":
			item.Star, item.StarTable = true, strings.ToLower(p.next().text)
			p.pos += 2
		default:
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			item.Expr = e
			if p.acceptKw("AS") {
				if item.Alias, err = p.ident(); err != nil {
					return nil, err
				}
			} else if tk := p.peek(); (tk.kind == tIdent && !reserved[strings.ToUpper(tk.text)]) || tk.kind == tQuoted {
				item.Alias, _ = p.ident()
			}
		}
		s.Items = append(s.Items, item)
		if !p.acceptSym(",") {
			break
		}
	}
	if p.acceptKw("FROM") {
		t, err := p.tableRef()
		if err != nil {
			return nil, err
		}
		s.From = &t
		for {
			if p.acceptSym(",") || p.acceptKw("CROSS", "JOIN") {
				jt, err := p.tableRef()
				if err != nil {
					return nil, err
				}
				s.Joins = append(s.Joins, Join{Table: jt})
				continue
			}
			if !(p.acceptKw("JOIN") || p.acceptKw("INNER", "JOIN")) {
				break
			}
			jt, err := p.tableRef()
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("ON"); err != nil {
				return nil, err
			}
			on, err := p.expr()
			if err != nil {
				return nil, err
			}
			s.Joins = append(s.Joins, Join{Table: jt, On: on})
		}
	}
	var err error
	if p.acceptKw("WHERE") {
		if s.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("GROUP", "BY") {
		if s.GroupBy, err = p.exprList(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("HAVING") {
		if s.Having, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("ORDER", "BY") {
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			item := OrderItem{Expr: e}
			if p.acceptKw("DESC") {
				item.Desc = true
			} else {
				p.acceptKw("ASC")
			}
			s.OrderBy = append(s.OrderBy, item)
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if p.acceptKw("LIMIT") {
		if s.Limit, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("OFFSET") {
		if s.Offset, err = p.expr(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (p *parser) update() (Statement, error) {
	s := &Update{}
	var err error
	if s.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectKw("SET"); err != nil {
		return nil, err
	}
	for {
		var sc SetClause
		if sc.Column, err = p.ident(); err != nil {
			return nil, err
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		if sc.Expr, err = p.expr(); err != nil {
			return nil, err
		}
		s.Sets = append(s.Sets, sc)
		if !p.acceptSym(",") {
			break
		}
	}
	if p.acceptKw("WHERE") {
		s.Where, err = p.expr()
	}
	return s, err
}

func (p *parser) delete() (Statement, error) {
	if err := p.expectKw("FROM"); err != nil {
		return nil, err
	}
	s := &Delete{}
	var err error
	if s.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if p.acceptKw("WHERE") {
		s.Where, err = p.expr()
	}
	return s, err
}

// Expression grammar, lowest precedence first:
//
//	or      := and { OR and }
//	and     := not { AND not }
//	not     := NOT not | cmp
//	cmp     := add [ (=|<>|!=|<|<=|>|>=) add | IS [NOT] NULL | [NOT] IN (...) | [NOT] BETWEEN | [NOT] LIKE ]
//	add     := mul { (+|-|'||') mul }
//	mul     := unary { (*|/|%) unary }
//	unary   := - unary | primary
func (p *parser) expr() (Expr, error) { return p.orExpr() }

func (p *parser) orExpr() (Expr, error) {
	l, err := p.andExpr()
	for err == nil && p.acceptKw("OR") {
		var r Expr
		if r, err = p.andExpr(); err == nil {
			l = &Binary{Op: "OR", L: l, R: r}
		}
	}
	return l, err
}

func (p *parser) andExpr() (Expr, error) {
	l, err := p.notExpr()
	for err == nil && p.acceptKw("AND") {
		var r Expr
		if r, err = p.notExpr(); err == nil {
			l = &Binary{Op: "AND", L: l, R: r}
		}
	}
	return l, err
}

func (p *parser) notExpr() (Expr, error) {
	if p.acceptKw("NOT") {
		x, err := p.notExpr()
		return &Unary{Op: "NOT", X: x}, err
	}
	return p.cmpExpr()
}

func (p *parser) cmpExpr() (Expr, error) {
	l, err := p.addExpr()
	if err != nil {
		return nil, err
	}
	if t := p.peek(); t.kind == tSym {
		switch t.text {
		case "=", "<>", "!=", "<", "<=", ">", ">=":
			p.pos++
			r, err := p.addExpr()
			op := t.text
			if op == "!=" {
				op = "<>"
			}
			return &Binary{Op: op, L: l, R: r}, err
		}
	}
	if p.acceptKw("IS") {
		not := p.acceptKw("NOT")
		if err := p.expectKw("NULL"); err != nil {
			return nil, err
		}
		return &IsNull{X: l, Not: not}, nil
	}
	not := p.acceptKw("NOT")
	switch {
	case p.acceptKw("IN"):
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		list, err := p.exprList()
		if err != nil {
			return nil, err
		}
		return &InList{X: l, List: list, Not: not}, p.expectSym(")")
	case p.acceptKw("BETWEEN"):
		lo, err := p.addExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("AND"); err != nil {
			return nil, err
		}
		hi, err := p.addExpr()
		return &Between{X: l, Lo: lo, Hi: hi, Not: not}, err
	case p.acceptKw("LIKE"):
		pat, err := p.addExpr()
		return &Like{X: l, Pattern: pat, Not: not}, err
	}
	if not {
		return nil, p.errorf("expected IN, BETWEEN or LIKE after NOT")
	}
	return l, nil
}

func (p *parser) addExpr() (Expr, error) {
	l, err := p.mulExpr()
	for err == nil {
		t := p.peek()
		if t.kind != tSym || (t.text != "+" && t.text != "-" && t.text != "||") {
			break
		}
		p.pos++
		var r Expr
		if r, err = p.mulExpr(); err == nil {
			l = &Binary{Op: t.text, L: l, R: r}
		}
	}
	return l, err
}

func (p *parser) mulExpr() (Expr, error) {
	l, err := p.unaryExpr()
	for err == nil {
		t := p.peek()
		if t.kind != tSym || (t.text != "*" && t.text != "/" && t.text != "%") {
			break
		}
		p.pos++
		var r Expr
		if r, err = p.unaryExpr(); err == nil {
			l = &Binary{Op: t.text, L: l, R: r}
		}
	}
	return l, err
}

func (p *parser) unaryExpr() (Expr, error) {
	if p.acceptSym("-") {
		x, err := p.unaryExpr()
		if err != nil {
			return nil, err
		}
		if lit, ok := x.(*Literal); ok {
			switch v := lit.Val.(type) {
			case int64:
				return &Literal{Val: -v}, nil
			case float64:
				return &Literal{Val: -v}, nil
			}
		}
		return &Unary{Op: "-", X: x}, nil
	}
	p.acceptSym("+")
	return p.primary()
}

func (p *parser) primary() (Expr, error) {
	t := p.peek()
	switch t.kind {
	case tNumber:
		p.pos++
		if i, err := strconv.ParseInt(t.text, 10, 64); err == nil {
			return &Literal{Val: i}, nil
		}
		f, err := strconv.ParseFloat(t.text, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid number %q", t.text)
		}
		return &Literal{Val: f}, nil
	case tString:
		p.pos++
		return &Literal{Val: t.text}, nil
	case tSym:
		if p.acceptSym("(") {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			return e, p.expectSym(")")
		}
	case tIdent, tQuoted:
		switch {
		case p.acceptKw("NULL"):
			return &Literal{Val: nil}, nil
		case p.acceptKw("TRUE"):
			return &Literal{Val: true}, nil
		case p.acceptKw("FALSE"):
			return &Literal{Val: false}, nil
		}
		if t.kind == tIdent && p.peekN(1).kind == tSym && p.peekN(1).text == "(" {
			p.pos += 2
			c := &Call{Name: strings.ToUpper(t.text)}
			if p.acceptSym("*") {
				c.Star = true
				return c, p.expectSym(")")
			}
			if p.acceptSym(")") {
				return c, nil
			}
			c.Distinct = p.acceptKw("DISTINCT")
			args, err := p.exprList()
			if err != nil {
				return nil, err
			}
			c.Args = args
			return c, p.expectSym(")")
		}
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if p.acceptSym(".") {
			col, err := p.ident()
			return &ColRef{Table: name, Name: col}, err
		}
		return &ColRef{Name: name}, nil
	}
	return nil, p.errorf("expected expression")
}
