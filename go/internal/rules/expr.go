// Package rules compiles a small, typed alert language. A program can only
// request named inputs from its resolver. No strings reach executable code.
package rules

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

var intervals = map[string]int64{"1m": 60000, "5m": 300000, "15m": 900000, "1H": 3600000, "4H": 14400000, "1D": 86400000}

const MaxPeriod = 1000
const maxVWAPPeriod = 300

// Input is also the cache key shared by rules in the same snapshot.
type Input struct {
	Name, TF, Bench string
	N               int
	Mult            float64
}

func (i Input) String() string {
	if i.TF == "" {
		return i.Name
	}
	args := strconv.Quote(i.TF)
	if i.Bench != "" {
		args = strconv.Quote(i.Bench) + ", " + args
	}
	if i.N > 0 {
		args += ", " + strconv.Itoa(i.N)
	}
	if i.Mult > 0 {
		args += ", " + strconv.FormatFloat(i.Mult, 'g', -1, 64)
	}
	return i.Name + "(" + args + ")"
}

var signatures = func() map[string]string {
	m := make(map[string]string)
	for sig, names := range map[string]string{
		"var": "last mark index basis_pct spread_bps vwap vwap_dev_pct chg1m_pct chg5m_pct chg15m_pct chg24h_pct vol24h_usd funding_rate bid5_usd ask5_usd bid20_usd ask20_usd book_imbalance oi cvd_1m cvd_5m liq_usd_5m ls_ratio top_ls_pos top_ls_acc ls_divergence top_size_bias buzz_mentions buzz_rank buzz_delta_pct buzz_sentiment hn_hits_6h",
		"t":   "open high low close vol prev_close prev_high prev_low wick_down_pct wick_up_pct oi_chg_pct",
		"tn":  "vol_ratio ema sma rsi atr atr_pct boll_mid high_n low_n vwap_n",
		"tnm": "boll_ub boll_lb boll_bw", "bt": "rel_chg",
	} {
		for _, name := range strings.Fields(names) {
			m[name] = sig
		}
	}
	return m
}()
var token = regexp.MustCompile(`^(?:[a-zA-Z_][a-zA-Z_0-9]*|(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|"[A-Za-z0-9-]+"|&&|\|\||==|!=|<=|>=|[()+*/!,<>-])`)
var benchmark = regexp.MustCompile(`^[A-Z][A-Z0-9]{0,14}(-USDT-SWAP)?$`)
var precedence = map[string]int{"||": 1, "&&": 2, "==": 3, "!=": 3, "<": 4, ">": 4, "<=": 4, ">=": 4, "+": 5, "-": 5, "*": 6, "/": 6}

type node struct {
	op          string
	boolean     bool
	value       float64
	input       Input
	left, right *node
}
type Program struct{ root *node }
type parser struct {
	tokens []string
	at     int
}

func (p *parser) peek() string {
	if p.at >= len(p.tokens) {
		return ""
	}
	return p.tokens[p.at]
}
func (p *parser) take(s string) bool {
	if p.peek() != s {
		return false
	}
	p.at++
	return true
}
func (p *parser) problem(msg string) error {
	return fmt.Errorf("token %d (%q): %s", p.at+1, p.peek(), msg)
}
func finite(x float64) bool { return !math.IsInf(x, 0) && !math.IsNaN(x) }
func Compile(expr string) (*Program, error) {
	if len(expr) > 4096 {
		return nil, fmt.Errorf("expression exceeds 4096 bytes")
	}
	var p parser
	for rest := strings.TrimSpace(expr); rest != ""; {
		t := token.FindString(rest)
		if t == "" {
			return nil, fmt.Errorf("invalid token at byte %d", len(expr)-len(rest))
		}
		if len(p.tokens) >= 512 {
			return nil, fmt.Errorf("too many tokens")
		}
		p.tokens = append(p.tokens, t)
		rest = strings.TrimSpace(rest[len(t):])
	}
	root, err := p.expression(1, 0)
	if err != nil {
		return nil, err
	}
	if p.peek() != "" {
		return nil, p.problem("unexpected token")
	}
	if !root.boolean {
		return nil, p.problem("rule must produce a boolean")
	}
	return &Program{root}, nil
}
func (p *parser) expression(level, depth int) (*node, error) {
	if depth > 64 {
		return nil, p.problem("nesting limit")
	}
	left, err := p.atom(depth + 1)
	if err != nil {
		return nil, err
	}
	for precedence[p.peek()] >= level {
		op := p.peek()
		prec := precedence[op]
		p.at++
		right, err := p.expression(prec+1, depth+1)
		if err != nil {
			return nil, err
		}
		if left.boolean != right.boolean || prec <= 2 && !left.boolean || prec >= 4 && left.boolean {
			return nil, p.problem("invalid operands for " + op)
		}
		left = &node{op: op, left: left, right: right, boolean: prec <= 4}
	}
	return left, nil
}
func (p *parser) atom(depth int) (*node, error) {
	t := p.peek()
	if t == "" {
		return nil, p.problem("expected expression")
	}
	if p.take("(") {
		n, err := p.expression(1, depth)
		if err != nil {
			return nil, err
		}
		if !p.take(")") {
			return nil, p.problem("expected )")
		}
		return n, nil
	}
	if p.take("!") || p.take("-") || p.take("+") {
		n, err := p.expression(7, depth)
		if err != nil {
			return nil, err
		}
		if n.boolean != (t == "!") {
			return nil, p.problem("invalid unary operand")
		}
		return &node{op: "u" + t, left: n, boolean: n.boolean}, nil
	}
	if p.take("true") || p.take("false") {
		return &node{boolean: true, value: truth(t == "true")}, nil
	}
	if t[0] == '.' || t[0] >= '0' && t[0] <= '9' {
		x, err := strconv.ParseFloat(t, 64)
		if err != nil || !finite(x) {
			return nil, p.problem("invalid number")
		}
		p.at++
		return &node{value: x}, nil
	}
	if t == "abs" || t == "min" || t == "max" {
		p.at++
		if !p.take("(") {
			return nil, p.problem("expected (")
		}
		a, err := p.expression(1, depth)
		if err != nil {
			return nil, err
		}
		var b *node
		if t != "abs" {
			if !p.take(",") {
				return nil, p.problem("expected ,")
			}
			b, err = p.expression(1, depth)
			if err != nil {
				return nil, err
			}
		}
		if a.boolean || b != nil && b.boolean || !p.take(")") {
			return nil, p.problem("expected numeric arguments and )")
		}
		return &node{op: t, left: a, right: b}, nil
	}
	sig, ok := signatures[t]
	if !ok {
		return nil, p.problem("unknown input or function")
	}
	p.at++
	i := Input{Name: t}
	if sig != "var" {
		if !p.take("(") {
			return nil, p.problem("expected (")
		}
		for j, kind := range sig {
			if j > 0 && !p.take(",") {
				return nil, p.problem("expected ,")
			}
			arg := p.peek()
			switch kind {
			case 't', 'b':
				if !strings.HasPrefix(arg, `"`) {
					return nil, p.problem("expected quoted string")
				}
				text := strings.Trim(arg, `"`)
				if kind == 't' {
					if intervals[text] == 0 {
						return nil, p.problem("unsupported timeframe")
					}
					i.TF = text
				} else {
					i.Bench = strings.ToUpper(text)
					if !benchmark.MatchString(i.Bench) {
						return nil, p.problem("invalid benchmark")
					}
				}
			case 'n':
				n, err := strconv.Atoi(arg)
				limit := MaxPeriod
				if t == "vwap_n" {
					limit = maxVWAPPeriod
				}
				if err != nil || n < 1 || n > limit {
					return nil, p.problem(fmt.Sprintf("period must be 1..%d", limit))
				}
				i.N = n
			case 'm':
				x, err := strconv.ParseFloat(arg, 64)
				if err != nil || !finite(x) || x <= 0 {
					return nil, p.problem("expected positive multiplier")
				}
				i.Mult = x
			}
			p.at++
		}
		if !p.take(")") {
			return nil, p.problem("expected )")
		}
	}
	return &node{op: "input", input: i}, nil
}

type Result struct {
	Result  bool               `json:"result"`
	Values  map[string]float64 `json:"values"`
	Missing []string           `json:"missing"`
}
type Resolve func(Input) (float64, bool)

func truth(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// Visit both branches for diagnostics. Any missing operand invalidates the
// sample, including under NOT and OR. It must never manufacture an edge.
func (p *Program) Eval(resolve Resolve) Result {
	r := Result{Values: map[string]float64{}, Missing: []string{}}
	seen := map[string]bool{}
	var eval func(*node) float64
	eval = func(n *node) float64 {
		if n == nil {
			return 0
		}
		switch n.op {
		case "":
			return n.value
		case "input":
			k := n.input.String()
			if !seen[k] {
				seen[k] = true
				if v, ok := resolve(n.input); ok && finite(v) {
					r.Values[k] = v
				} else {
					r.Missing = append(r.Missing, k)
				}
			}
			return r.Values[k]
		}
		a, b := eval(n.left), eval(n.right)
		var v float64
		switch n.op {
		case "u+":
			return a
		case "u-":
			return -a
		case "u!":
			return truth(a == 0)
		case "abs":
			return math.Abs(a)
		case "min":
			return min(a, b)
		case "max":
			return max(a, b)
		case "+":
			v = a + b
		case "-":
			v = a - b
		case "*":
			v = a * b
		case "/":
			v = a / b
		case "==":
			return truth(a == b)
		case "!=":
			return truth(a != b)
		case "<":
			return truth(a < b)
		case ">":
			return truth(a > b)
		case "<=":
			return truth(a <= b)
		case ">=":
			return truth(a >= b)
		case "&&":
			return truth(a != 0 && b != 0)
		case "||":
			return truth(a != 0 || b != 0)
		}
		if !finite(v) {
			r.Missing = append(r.Missing, "invalid arithmetic")
			return 0
		}
		return v
	}
	r.Result = eval(p.root) != 0 && len(r.Missing) == 0
	return r
}
