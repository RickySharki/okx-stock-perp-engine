package rules

import (
	"math"
	"strings"
	"testing"

	"trade/shadow/internal/bars"
)

func mustProgram(t *testing.T, expr string) *Program {
	t.Helper()
	p, err := Compile(expr)
	if err != nil {
		t.Fatalf("%s: %v", expr, err)
	}
	return p
}
func TestLanguage(t *testing.T) {
	for expr, want := range map[string]bool{
		`1 + 2 * 3 == 7 && 18 / 3 / 2 == 3`: true,
		`!false || false && false`:          true, `!(true || false) && true`: false,
		`max(abs(-last), min(20, 1.5e1)) >= 15 && last != 10`: true,
		`(last + 3) * 2 <= 30 && +last > .5 && last < 13`:     true,
		`last == 12 && false || 2-1-1 != 0`:                   false,
	} {
		calls := 0
		r := mustProgram(t, expr).Eval(func(i Input) (float64, bool) { calls++; return 12, i.Name == "last" })
		if r.Result != want || len(r.Missing) != 0 || calls > 1 {
			t.Errorf("%s: %+v calls=%d", expr, r, calls)
		}
	}
	for _, expr := range []string{"", `last`, `last >`, `last > 0; exit`, `system("a")`, `shell() > 0`, `oi = 12`, `last > 1 > 2`, `!last`, `false + 1 == 0`, `min(1) > 2`, `abs(false) > 0`, `1e999 > 2`, `unknown > 0`, `ema("2m",7)>0`, `ema("15m",0)>0`, `ema("15m",7.1)>0`, `ema("15m",1001)>0`, `boll_bw("1H",20,-1)>0`, `rel_chg("QQQ;ls","5m")>0`, `last > 0 || true)`, `((true)`, strings.Repeat("!", 100) + "true", strings.Repeat("true||", 300) + "false", strings.Repeat(" ", 4097)} {
		if _, err := Compile(expr); err == nil {
			t.Errorf("accepted %q", expr)
		}
	}
}
func TestMissingNeverFires(t *testing.T) {
	for _, expr := range []string{`!(last>10)`, `true || last == 0`, `1 / 0 > 0`, `1e300 * 1e300 != 0`, `ema("1D", 2) <= 0`} {
		for _, bad := range []float64{0, math.NaN(), math.Inf(1)} {
			r := mustProgram(t, expr).Eval(func(Input) (float64, bool) { return bad, bad != 0 })
			if r.Result || len(r.Missing) == 0 {
				t.Errorf("%s: %+v", expr, r)
			}
		}
	}
}
func TestDynamicIndicators(t *testing.T) {
	h := make([]bars.Bar, 20)
	for j := range h {
		x := float64(20 - j)
		h[j] = bars.Bar{Open: x, Close: x, High: x + .5, Low: x - .5, Volume: x, Closed: j != 0}
	}
	want := map[string]float64{
		`open("15m")`: 20, `close("15m")`: 20, `high("15m")`: 20.5, `low("15m")`: 19.5, `vol("15m")`: 20,
		`prev_close("15m")`: 19, `prev_high("15m")`: 19.5, `prev_low("15m")`: 18.5,
		`ema("15m", 7)`: 17 + 3*math.Pow(.75, 19), `sma("15m", 3)`: 19, `rsi("15m", 7)`: 100,
		`atr("15m", 1)`: 1.5, `atr_pct("15m", 1)`: 7.5, `boll_mid("15m", 20)`: 10.5,
		`boll_ub("15m", 20, 1.5)`: 10.5 + 1.5*math.Sqrt(33.25), `boll_lb("15m", 20, 2)`: 10.5 - 2*math.Sqrt(33.25),
		`boll_bw("15m", 20, 2)`: 400 * math.Sqrt(33.25) / 10.5, `high_n("15m", 4)`: 19.5, `low_n("15m", 4)`: 15.5,
		`vol_ratio("15m", 3)`: 20. / 18, `wick_up_pct("15m")`: 50, `wick_down_pct("15m")`: 50,
	}
	for name, v := range want {
		r := mustProgram(t, name+" > -100").Eval(func(i Input) (float64, bool) { return indicator(i, h) })
		if !r.Result || math.Abs(r.Values[name]-v) > 1e-9 {
			t.Errorf("%s want %g, got %+v", name, v, r)
		}
	}
	for _, expr := range []string{`ema("15m", 21)`, `rsi("15m", 20)`, `high_n("15m", 20)`, `vol_ratio("15m", 20)`} {
		if len(mustProgram(t, expr+" > 0").Eval(func(i Input) (float64, bool) { return indicator(i, h) }).Missing) == 0 {
			t.Error(expr)
		}
	}
}
func TestStrictEdges(t *testing.T) {
	var e Edge
	for _, tc := range []struct {
		now                       int64
		hit, reset, missing, want bool
	}{
		{1, true, false, false, false}, {2, false, false, false, false}, {3, true, false, false, true},
		{4, false, true, true, false}, {5, false, false, false, false}, {2000, true, false, false, false},
		{2001, false, true, false, false}, {2002, true, false, false, true},
		{2003, false, true, false, false}, {2004, true, false, false, false}, {4000, true, false, false, false},
		{4001, false, false, true, false}, {4002, true, false, false, false}, {4003, false, false, false, false}, {4004, true, false, false, true},
	} {
		current := Result{Result: tc.hit}
		if tc.missing {
			current.Missing = []string{"last"}
		}
		got := e.Advance(tc.now, 1, current, &Result{Result: tc.reset})
		if got != tc.want {
			t.Fatalf("%+v got %v edge=%+v", tc, got, e)
		}
	}
}
func FuzzCompile(f *testing.F) {
	for _, s := range []string{`last > ema("1D", 3)`, `true`, `!`, `1e+`, `rel_chg("QQQ", "5m")>0`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if p, err := Compile(s); err == nil {
			p.Eval(func(Input) (float64, bool) { return 0, false })
		}
	})
}
