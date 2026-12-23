package rules

import (
	"encoding/json"
	"time"

	"trade/shadow/internal/bars"
	"trade/shadow/internal/contextfeed"
)

type candleWindow struct {
	all, asOf []bars.Bar
}

func (s *instrument) candles(tf string, need int) candleWindow {
	if cached, ok := s.history[tf]; ok && (len(cached.all) >= need || len(cached.all) < cap(cached.all)) {
		return cached
	}
	step := intervals[tf]
	if step <= 0 || need < 1 || need > 7*24*60 {
		return candleWindow{}
	}
	limit := max(need, 2)
	series := make([]bars.Bar, 0, limit)
	known := 0
	rows, err := s.tx.Query(`SELECT ts,received,body FROM candles WHERE symbol=? AND bar=? AND ts<=? ORDER BY ts DESC LIMIT ?`, s.symbol, tf, s.now, limit)
	if err != nil {
		return candleWindow{}
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		var ts, received int64
		var b bars.Bar
		if rows.Scan(&ts, &received, &raw) != nil || json.Unmarshal([]byte(raw), &b) != nil || b.TS != ts || ts <= 0 || received > s.now+1000 || b.Low <= 0 || b.High < max(b.Open, b.Close) || b.Low > min(b.Open, b.Close) || b.Volume < 0 {
			break
		}
		if b.Closed && ts+step > s.now {
			break
		}
		if len(series) == 0 {
			if b.Closed && s.now-ts-step >= step || !b.Closed && (s.now-ts >= step || s.now-received > 30000) {
				break
			}
		} else if !b.Closed || series[len(series)-1].TS-ts != step {
			break
		}
		if known == len(series) && received <= s.now {
			known++
		}
		series = append(series, b)
	}
	if rows.Err() != nil {
		return candleWindow{}
	}
	window := candleWindow{all: series, asOf: series[:known]}
	s.history[tf] = window
	return window
}

func (s *instrument) anchoredVWAP() (float64, bool) {
	open := contextfeed.LatestRegularOpen(time.UnixMilli(s.now)).UnixMilli()
	for _, tf := range []string{"5m", "1m", "15m"} {
		step := intervals[tf]
		need := int((s.now-open)/step) + 1
		history := s.candles(tf, need).asOf
		if len(history) == 0 || history[0].TS+step < s.now {
			continue
		}
		if history[0].Closed {
			need--
		}
		if need > 0 && len(history) >= need && history[need-1].TS == open {
			return vwap(history[:need])
		}
	}
	return 0, false
}

// Evaluate collects current candles only for periods used by this condition.
// The market cache is shared across rules, including their rearm expressions.
func (m *Market) Evaluate(symbol string, program *Program) (Result, map[string]bars.Bar) {
	s := m.instrument(symbol)
	out := map[string]bars.Bar{}
	result := program.Eval(func(i Input) (float64, bool) {
		value, ok := s.resolve(i)
		if i.TF != "" && ok {
			if window := s.candles(i.TF, 1); len(window.asOf) > 0 {
				out[i.TF] = window.asOf[0]
			}
		}
		return value, ok
	})
	return result, out
}
