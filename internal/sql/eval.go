package sql

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

type binding struct{ table, name string }

type rowEnv struct {
	cols []binding
	vals []Value
}

func (e *rowEnv) lookup(ref *ColRef) (int, error) {
	idx := -1
	for i, c := range e.cols {
		if c.name == ref.Name && (ref.Table == "" || c.table == ref.Table) {
			if idx >= 0 {
				return -1, fmt.Errorf("column reference %q is ambiguous", ref.String())
			}
			idx = i
		}
	}
	if idx < 0 {
		return -1, fmt.Errorf("column %q does not exist", ref.String())
	}
	return idx, nil
}

type evalCtx struct {
	row     *rowEnv
	group   []*rowEnv // set while evaluating aggregate queries
	aliases map[string]Value
}

var aggregates = map[string]bool{"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true}

func hasAggregate(e Expr) bool {
	found := false
	walk(e, func(x Expr) {
		if c, ok := x.(*Call); ok && aggregates[c.Name] {
			found = true
		}
	})
	return found
}

func hasColumnRef(e Expr) bool {
	found := false
	walk(e, func(x Expr) {
		if _, ok := x.(*ColRef); ok {
			found = true
		}
	})
	return found
}

func walk(e Expr, fn func(Expr)) {
	if e == nil {
		return
	}
	fn(e)
	switch x := e.(type) {
	case *Binary:
		walk(x.L, fn)
		walk(x.R, fn)
	case *Unary:
		walk(x.X, fn)
	case *IsNull:
		walk(x.X, fn)
	case *InList:
		walk(x.X, fn)
		for _, y := range x.List {
			walk(y, fn)
		}
	case *Between:
		walk(x.X, fn)
		walk(x.Lo, fn)
		walk(x.Hi, fn)
	case *Like:
		walk(x.X, fn)
		walk(x.Pattern, fn)
	case *Call:
		for _, y := range x.Args {
			walk(y, fn)
		}
	}
}

func truthy(v Value) bool { b, ok := v.(bool); return ok && b }

func eval(e Expr, c *evalCtx) (Value, error) {
	switch x := e.(type) {
	case *Literal:
		return x.Val, nil
	case *ColRef:
		if x.Table == "" && c.aliases != nil {
			if v, ok := c.aliases[x.Name]; ok {
				return v, nil
			}
		}
		if c.row == nil {
			return nil, fmt.Errorf("column %q is not available here", x.String())
		}
		i, err := c.row.lookup(x)
		if err != nil {
			return nil, err
		}
		return c.row.vals[i], nil
	case *Unary:
		v, err := eval(x.X, c)
		if err != nil || v == nil {
			return nil, err
		}
		if x.Op == "NOT" {
			b, ok := v.(bool)
			if !ok {
				return nil, fmt.Errorf("argument of NOT must be boolean")
			}
			return !b, nil
		}
		switch n := v.(type) {
		case int64:
			return -n, nil
		case float64:
			return -n, nil
		}
		return nil, fmt.Errorf("cannot negate %s", typeOf(v))
	case *Binary:
		return evalBinary(x, c)
	case *IsNull:
		v, err := eval(x.X, c)
		if err != nil {
			return nil, err
		}
		return (v == nil) != x.Not, nil
	case *InList:
		v, err := eval(x.X, c)
		if err != nil || v == nil {
			return nil, err
		}
		sawNull := false
		for _, item := range x.List {
			iv, err := eval(item, c)
			if err != nil {
				return nil, err
			}
			if iv == nil {
				sawNull = true
				continue
			}
			if cmp, err := compare(v, iv); err != nil {
				return nil, err
			} else if cmp == 0 {
				return !x.Not, nil
			}
		}
		if sawNull {
			return nil, nil
		}
		return x.Not, nil
	case *Between:
		v, err := eval(x.X, c)
		if err != nil {
			return nil, err
		}
		lo, err := eval(x.Lo, c)
		if err != nil {
			return nil, err
		}
		hi, err := eval(x.Hi, c)
		if err != nil {
			return nil, err
		}
		if v == nil || lo == nil || hi == nil {
			return nil, nil
		}
		a, err := compare(v, lo)
		if err != nil {
			return nil, err
		}
		b, err := compare(v, hi)
		if err != nil {
			return nil, err
		}
		return (a >= 0 && b <= 0) != x.Not, nil
	case *Like:
		v, err := eval(x.X, c)
		if err != nil {
			return nil, err
		}
		p, err := eval(x.Pattern, c)
		if err != nil || v == nil || p == nil {
			return nil, err
		}
		re, err := likeRegexp(FormatValue(p))
		if err != nil {
			return nil, err
		}
		return re.MatchString(FormatValue(v)) != x.Not, nil
	case *Call:
		if aggregates[x.Name] {
			return evalAggregate(x, c)
		}
		return evalScalar(x, c)
	}
	return nil, fmt.Errorf("unsupported expression %T", e)
}

func evalBinary(x *Binary, c *evalCtx) (Value, error) {
	l, err := eval(x.L, c)
	if err != nil {
		return nil, err
	}
	switch x.Op {
	case "AND":
		if lb, ok := l.(bool); ok && !lb {
			return false, nil
		}
		r, err := eval(x.R, c)
		if err != nil {
			return nil, err
		}
		if rb, ok := r.(bool); ok && !rb {
			return false, nil
		}
		if l == nil || r == nil {
			return nil, nil
		}
		return truthy(l) && truthy(r), nil
	case "OR":
		if truthy(l) {
			return true, nil
		}
		r, err := eval(x.R, c)
		if err != nil {
			return nil, err
		}
		if truthy(r) {
			return true, nil
		}
		if l == nil || r == nil {
			return nil, nil
		}
		return false, nil
	}
	r, err := eval(x.R, c)
	if err != nil {
		return nil, err
	}
	if l == nil || r == nil {
		return nil, nil
	}
	switch x.Op {
	case "=", "<>", "<", "<=", ">", ">=":
		cmp, err := compare(l, r)
		if err != nil {
			return nil, err
		}
		switch x.Op {
		case "=":
			return cmp == 0, nil
		case "<>":
			return cmp != 0, nil
		case "<":
			return cmp < 0, nil
		case "<=":
			return cmp <= 0, nil
		case ">":
			return cmp > 0, nil
		default:
			return cmp >= 0, nil
		}
	case "||":
		return FormatValue(l) + FormatValue(r), nil
	}
	return arith(x.Op, l, r)
}

func arith(op string, l, r Value) (Value, error) {
	li, lInt := l.(int64)
	ri, rInt := r.(int64)
	if lInt && rInt {
		switch op {
		case "+":
			return li + ri, nil
		case "-":
			return li - ri, nil
		case "*":
			return li * ri, nil
		case "/", "%":
			if ri == 0 {
				return nil, fmt.Errorf("division by zero")
			}
			if op == "/" {
				return li / ri, nil
			}
			return li % ri, nil
		}
	}
	lf, ok1 := toFloat(l)
	rf, ok2 := toFloat(r)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("operator %s not defined for %s and %s", op, typeOf(l), typeOf(r))
	}
	switch op {
	case "+":
		return lf + rf, nil
	case "-":
		return lf - rf, nil
	case "*":
		return lf * rf, nil
	case "/":
		if rf == 0 {
			return nil, fmt.Errorf("division by zero")
		}
		return lf / rf, nil
	case "%":
		if rf == 0 {
			return nil, fmt.Errorf("division by zero")
		}
		return math.Mod(lf, rf), nil
	}
	return nil, fmt.Errorf("unknown operator %s", op)
}

func toFloat(v Value) (float64, bool) {
	switch n := v.(type) {
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case string:
		f, err := strconv.ParseFloat(n, 64)
		return f, err == nil
	}
	return 0, false
}

// compare orders two non-null values, coercing between numeric types and
// numeric strings.
func compare(a, b Value) (int, error) {
	switch x := a.(type) {
	case string:
		if y, ok := b.(string); ok {
			return strings.Compare(x, y), nil
		}
	case bool:
		if y, ok := b.(bool); ok {
			switch {
			case x == y:
				return 0, nil
			case !x:
				return -1, nil
			}
			return 1, nil
		}
		return 0, fmt.Errorf("cannot compare BOOL with %s", typeOf(b))
	case int64:
		if y, ok := b.(int64); ok {
			switch {
			case x < y:
				return -1, nil
			case x > y:
				return 1, nil
			}
			return 0, nil
		}
	}
	af, ok1 := toFloat(a)
	bf, ok2 := toFloat(b)
	if !ok1 || !ok2 {
		return 0, fmt.Errorf("cannot compare %s with %s", typeOf(a), typeOf(b))
	}
	switch {
	case af < bf:
		return -1, nil
	case af > bf:
		return 1, nil
	}
	return 0, nil
}

var likeCache sync.Map

func likeRegexp(pattern string) (*regexp.Regexp, error) {
	if re, ok := likeCache.Load(pattern); ok {
		return re.(*regexp.Regexp), nil
	}
	var sb strings.Builder
	sb.WriteString("(?s)^")
	for _, r := range pattern {
		switch r {
		case '%':
			sb.WriteString(".*")
		case '_':
			sb.WriteString(".")
		default:
			sb.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	sb.WriteString("$")
	re, err := regexp.Compile(sb.String())
	if err == nil {
		likeCache.Store(pattern, re)
	}
	return re, err
}

func evalAggregate(x *Call, c *evalCtx) (Value, error) {
	if c.group == nil {
		return nil, fmt.Errorf("aggregate %s is not allowed here", x.Name)
	}
	if x.Star {
		if x.Name != "COUNT" {
			return nil, fmt.Errorf("%s(*) is not supported", x.Name)
		}
		return int64(len(c.group)), nil
	}
	if len(x.Args) != 1 {
		return nil, fmt.Errorf("%s takes exactly one argument", x.Name)
	}
	var vals []Value
	seen := map[string]bool{}
	for _, r := range c.group {
		v, err := eval(x.Args[0], &evalCtx{row: r})
		if err != nil {
			return nil, err
		}
		if v == nil {
			continue
		}
		if x.Distinct {
			k := fmt.Sprintf("%T:%v", v, v)
			if seen[k] {
				continue
			}
			seen[k] = true
		}
		vals = append(vals, v)
	}
	switch x.Name {
	case "COUNT":
		return int64(len(vals)), nil
	case "MIN", "MAX":
		var best Value
		for _, v := range vals {
			if best == nil {
				best = v
				continue
			}
			cmp, err := compare(v, best)
			if err != nil {
				return nil, err
			}
			if (x.Name == "MIN" && cmp < 0) || (x.Name == "MAX" && cmp > 0) {
				best = v
			}
		}
		return best, nil
	case "SUM", "AVG":
		if len(vals) == 0 {
			return nil, nil
		}
		var isum int64
		var fsum float64
		allInt := true
		for _, v := range vals {
			switch n := v.(type) {
			case int64:
				isum += n
				fsum += float64(n)
			case float64:
				allInt = false
				fsum += n
			default:
				return nil, fmt.Errorf("%s requires numeric input, got %s", x.Name, typeOf(v))
			}
		}
		if x.Name == "AVG" {
			return fsum / float64(len(vals)), nil
		}
		if allInt {
			return isum, nil
		}
		return fsum, nil
	}
	return nil, fmt.Errorf("unknown aggregate %s", x.Name)
}

func evalScalar(x *Call, c *evalCtx) (Value, error) {
	args := make([]Value, len(x.Args))
	for i, a := range x.Args {
		v, err := eval(a, c)
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	need := func(n int) error {
		if len(args) != n {
			return fmt.Errorf("%s expects %d argument(s)", x.Name, n)
		}
		return nil
	}
	switch x.Name {
	case "COALESCE":
		for _, a := range args {
			if a != nil {
				return a, nil
			}
		}
		return nil, nil
	case "UPPER", "LOWER", "LENGTH", "ABS":
		if err := need(1); err != nil {
			return nil, err
		}
		if args[0] == nil {
			return nil, nil
		}
		switch x.Name {
		case "UPPER":
			return strings.ToUpper(FormatValue(args[0])), nil
		case "LOWER":
			return strings.ToLower(FormatValue(args[0])), nil
		case "LENGTH":
			return int64(len([]rune(FormatValue(args[0])))), nil
		case "ABS":
			switch n := args[0].(type) {
			case int64:
				if n < 0 {
					return -n, nil
				}
				return n, nil
			case float64:
				return math.Abs(n), nil
			}
			return nil, fmt.Errorf("ABS requires a number")
		}
	}
	return nil, fmt.Errorf("function %s does not exist", strings.ToLower(x.Name))
}
