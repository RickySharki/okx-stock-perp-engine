package rules

import (
	"database/sql"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	"trade/shadow/internal/sentiment"
)

// Market lives for exactly one read snapshot. No values survive a poll.
type Market struct {
	tx      *sql.Tx
	now     int64
	symbols map[string]*instrument
}
type instrument struct {
	*Market
	symbol      string
	cache       map[Input]sample
	history     map[string]candleWindow
	scalars     map[string]float64
	lastAsOf    int64
	oiTS        int64
	depthLoaded bool
	buzz        *sentiment.Snapshot
}
type sample struct {
	value float64
	ok    bool
}

func NewMarket(tx *sql.Tx, now int64, _ func(string, string) (float64, bool)) *Market {
	return &Market{tx: tx, now: now, symbols: map[string]*instrument{}}
}
func (m *Market) instrument(symbol string) *instrument {
	s := m.symbols[symbol]
	if s == nil {
		s = &instrument{Market: m, symbol: symbol, cache: map[Input]sample{}, history: map[string]candleWindow{}}
		m.symbols[symbol] = s
	}
	return s
}
func (m *Market) Resolver(symbol string) Resolve { return m.instrument(symbol).resolve }
func (s *instrument) resolve(i Input) (float64, bool) {
	v, ok := s.cache[i]
	if !ok {
		v.value, v.ok = s.read(i)
		v.ok = v.ok && finite(v.value)
		s.cache[i] = v
	}
	return v.value, v.ok
}
func (s *instrument) read(i Input) (float64, bool) {
	switch i.Name {
	case "vwap":
		return s.anchoredVWAP()
	case "vwap_dev_pct":
		average, ok := s.resolve(Input{Name: "vwap"})
		if !ok || average <= 0 {
			return 0, false
		}
		last, ok := s.resolve(Input{Name: "last"})
		if !ok || s.lastAsOf > s.now {
			return 0, false
		}
		return (last - average) / average * 100, true
	case "vwap_n":
		if i.N < 1 || i.N > maxVWAPPeriod {
			return 0, false
		}
		return indicator(i, s.candles(i.TF, i.N).asOf)
	case "cvd_1m", "cvd_5m":
		span := int64(60000)
		if i.Name == "cvd_5m" {
			span = 300000
		}
		var sum float64
		err := s.tx.QueryRow(`SELECT sum(CASE WHEN ts>? THEN qty ELSE 0 END) FROM flow WHERE symbol=? AND ts BETWEEN ? AND ? HAVING min(ts)<=? AND max(ts)>=?`, s.now-span, s.symbol, s.now-span-60000, s.now, s.now-span, s.now-30000).Scan(&sum)
		return sum, err == nil
	case "liq_usd_5m":
		return s.liquidations()
	case "buzz_mentions", "buzz_rank", "buzz_delta_pct", "buzz_sentiment", "hn_hits_6h":
		if s.buzz == nil {
			s.buzz = &sentiment.Snapshot{}
			if rows, err := sentiment.Latest(s.tx, time.UnixMilli(s.now), s.symbol); err == nil && len(rows) == 1 {
				s.buzz = &rows[0]
			}
		}
		return s.buzz.Value(i.Name)
	case "ls_divergence", "top_size_bias":
		numerator := "ls_ratio"
		if i.Name == "top_size_bias" {
			numerator = "top_ls_pos"
		}
		ratio, ok := s.resolve(Input{Name: numerator})
		top, valid := s.resolve(Input{Name: "top_ls_acc"})
		if !ok || !valid || ratio <= 0 || top <= 0 {
			return 0, false
		}
		return math.Log(ratio) - math.Log(top), true
	case "ls_ratio", "top_ls_pos", "top_ls_acc":
		name := "long-short-account-ratio-contract"
		if i.Name == "top_ls_pos" {
			name = "long-short-position-ratio-contract-top-trader"
		} else if i.Name == "top_ls_acc" {
			name = "long-short-account-ratio-contract-top-trader"
		}
		return s.stat(name, s.now, 900000)
	case "oi_chg_pct":
		oi, ok := s.resolve(Input{Name: "oi"})
		if !ok {
			return 0, false
		}
		target := s.oiTS - intervals[i.TF]
		var prev float64
		err := s.tx.QueryRow(`SELECT oi FROM oi_history WHERE symbol=? AND bucket BETWEEN ? AND ? AND abs(ts-?)<=12000 ORDER BY abs(ts-?) LIMIT 1`, s.symbol, (target-12000)/10000, (target+12000)/10000, target, target).Scan(&prev)
		if err != nil && intervals[i.TF] >= 300000 {
			prev, ok = s.stat("open-interest-history", target, 150000)
			if !ok {
				return 0, false
			}
		}
		return change(oi, prev)
	case "chg1m_pct", "chg5m_pct", "chg15m_pct":
		return s.priceChange(strings.TrimSuffix(strings.TrimPrefix(i.Name, "chg"), "_pct"), nil)
	case "rel_chg":
		bench := strings.TrimSuffix(i.Bench, "-USDT-SWAP") + "-USDT-SWAP"
		return s.priceChange(i.TF, s.instrument(bench))
	}
	if i.TF != "" {
		need := i.N + 1
		switch i.Name {
		case "ema", "atr", "atr_pct", "rsi":
			need = max(300, need)
		case "prev_close", "prev_high", "prev_low":
			need = 2
		}
		return indicator(i, s.candles(i.TF, need).all)
	}
	if s.scalars == nil {
		s.loadQuotes()
	}
	switch i.Name {
	case "bid5_usd", "ask5_usd", "bid20_usd", "ask20_usd", "book_imbalance":
		if !s.depthLoaded {
			s.loadDepth()
			s.depthLoaded = true
		}
	}
	v, ok := s.scalars[i.Name]
	return v, ok
}
func change(now, prev float64) (float64, bool) {
	if now <= 0 || prev <= 0 {
		return 0, false
	}
	return 100 * (now/prev - 1), true
}

// Relative returns must use the same pair of endpoints. Never subtract a
// closed-candle return from a rolling quote return during warm-up.
func (s *instrument) priceChange(tf string, bench *instrument) (float64, bool) {
	span := intervals[tf]
	for _, bar := range []string{"", "1m", "5m", "15m"} {
		if bar == "" && span > 900000 || intervals[bar] > span {
			continue
		}
		a, ok := s.windowChange(bar, span)
		if !ok {
			continue
		}
		if bench == nil {
			return a, true
		}
		if b, ok := bench.windowChange(bar, span); ok {
			return a - b, true
		}
	}
	return 0, false
}
func (s *instrument) windowChange(bar string, span int64) (float64, bool) {
	last, ok := s.resolve(Input{Name: "last"})
	if !ok {
		return 0, false
	}
	var prev float64
	if bar == "" {
		target := s.now - span
		if s.tx.QueryRow(`SELECT price FROM broad_history WHERE symbol=? AND ts BETWEEN ? AND ? ORDER BY abs(ts-?) LIMIT 1`, s.symbol, target-5000, target+5000, target).Scan(&prev) != nil {
			return 0, false
		}
	} else {
		step := intervals[bar]
		end := s.now / step * step
		if s.tx.QueryRow(`SELECT json_extract(a.body,'$.Close'),json_extract(b.body,'$.Close') FROM candles a JOIN candles b USING(symbol,bar) WHERE a.symbol=? AND a.bar=? AND a.ts=? AND b.ts=? AND json_extract(a.body,'$.Closed')=1 AND json_extract(b.body,'$.Closed')=1`, s.symbol, bar, end-step-span, end-step).Scan(&prev, &last) != nil {
			return 0, false
		}
	}
	return change(last, prev)
}
func parse(text string) (float64, bool) {
	x, err := strconv.ParseFloat(text, 64)
	return x, err == nil && finite(x)
}
func (s *instrument) loadQuotes() {
	v := map[string]float64{}
	s.scalars = v
	var bid, ask float64
	var change24 sql.NullFloat64
	var last, turnover float64
	var ts, received int64
	if s.tx.QueryRow(`SELECT last,change,bid,ask,turnover,ts,received FROM broad WHERE symbol=? AND ts BETWEEN ? AND ? AND received BETWEEN ? AND ?`, s.symbol, s.now-30000, s.now+1000, s.now-30000, s.now+1000).Scan(&last, &change24, &bid, &ask, &turnover, &ts, &received) == nil && last > 0 {
		v["last"] = last
		s.lastAsOf = max(ts, received)
		if change24.Valid {
			v["chg24h_pct"] = change24.Float64
		}
		if turnover >= 0 {
			v["vol24h_usd"] = turnover
		}
		if bid > 0 && ask >= bid {
			v["spread_bps"] = 20000 * (ask - bid) / (ask + bid)
		}
	}
	rows, err := s.tx.Query(`SELECT channel,ts,body FROM live WHERE id=? AND channel IN ('tickers','mark-price','index-tickers','funding-rate','open-interest','books5') AND ts BETWEEN ? AND ?`, s.symbol, s.now-180000, s.now+1000)
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var ch, raw string
		var stamp int64
		var r struct {
			Last, Open24h, VolCcy24h, IdxPx, MarkPx, FundingRate, Oi string
			Bids, Asks                                               [][]string
		}
		if rows.Scan(&ch, &stamp, &raw) != nil || ch != "funding-rate" && s.now-stamp > 30000 || json.Unmarshal([]byte(raw), &r) != nil {
			continue
		}
		switch ch {
		case "tickers":
			if x, ok := parse(r.Last); ok && x > 0 && stamp >= ts {
				v["last"] = x
				s.lastAsOf = stamp
				if open, ok := parse(r.Open24h); ok && open > 0 {
					v["chg24h_pct"] = 100 * (x/open - 1)
				}
				if vol, ok := parse(r.VolCcy24h); ok && vol >= 0 {
					v["vol24h_usd"] = vol * x
				}
			}
		case "index-tickers":
			if x, ok := parse(r.IdxPx); ok && x > 0 {
				v["index"] = x
			}
		case "mark-price":
			if x, ok := parse(r.MarkPx); ok && x > 0 {
				v["mark"] = x
			}
		case "funding-rate":
			if x, ok := parse(r.FundingRate); ok {
				v["funding_rate"] = x
			}
		case "open-interest":
			if x, ok := parse(r.Oi); ok && x > 0 {
				v["oi"] = x
				s.oiTS = stamp
			}
		case "books5":
			if len(r.Bids) > 0 && len(r.Asks) > 0 && len(r.Bids[0]) > 0 && len(r.Asks[0]) > 0 && s.now-stamp <= 15000 {
				b, ok := parse(r.Bids[0][0])
				a, valid := parse(r.Asks[0][0])
				if ok && valid && b > 0 && a >= b {
					v["spread_bps"] = 20000 * (a - b) / (a + b)
				}
			}
		}
	}
	if x, ok := change(v["mark"], v["index"]); ok {
		v["basis_pct"] = x
	}
}
func (s *instrument) unit() float64 {
	var raw string
	var spec struct{ CtVal, CtMult string }
	if s.tx.QueryRow(`SELECT body FROM stock_specs WHERE symbol=? AND received BETWEEN ? AND ?`, s.symbol, s.now-900000, s.now+1000).Scan(&raw) != nil || json.Unmarshal([]byte(raw), &spec) != nil {
		return 0
	}
	x, ok := parse(spec.CtVal)
	if !ok || x <= 0 {
		return 0
	}
	if spec.CtMult != "" {
		mult, ok := parse(spec.CtMult)
		if !ok || mult <= 0 {
			return 0
		}
		x *= mult
	}
	return x
}
func (s *instrument) loadDepth() {
	unit := s.unit()
	if unit <= 0 {
		return
	}
	var bids, asks string
	if s.tx.QueryRow(`SELECT bids,asks FROM depth WHERE symbol=? AND ts BETWEEN ? AND ? AND received BETWEEN ? AND ?`, s.symbol, s.now-15000, s.now+1000, s.now-15000, s.now+1000).Scan(&bids, &asks) != nil {
		return
	}
	for side, raw := range map[string]string{"bid": bids, "ask": asks} {
		var levels [][]string
		if json.Unmarshal([]byte(raw), &levels) != nil {
			return
		}
		var total float64
		for k, l := range levels[:min(20, len(levels))] {
			if len(l) < 2 {
				return
			}
			price, ok := parse(l[0])
			qty, valid := parse(l[1])
			if !ok || !valid || price <= 0 || qty <= 0 {
				return
			}
			total += price * qty * unit
			if k == 4 || k == 19 {
				s.scalars[side+strconv.Itoa(k+1)+"_usd"] = total
			}
		}
	}
	b, a := s.scalars["bid20_usd"], s.scalars["ask20_usd"]
	if b > 0 && a > 0 {
		s.scalars["book_imbalance"] = b / (b + a)
	}
}
func (s *instrument) liquidations() (float64, bool) {
	var ready bool
	if s.tx.QueryRow(`SELECT status='ready' AND ts BETWEEN ? AND ? FROM feed WHERE name='liquidations'`, s.now-30000, s.now+1000).Scan(&ready) != nil || !ready {
		return 0, false
	}
	unit := s.unit()
	if unit <= 0 {
		return 0, false
	}
	rows, err := s.tx.Query(`SELECT DISTINCT body FROM journal WHERE channel='liquidation-orders' AND symbol=? AND ts>? AND ts<=?`, s.symbol, s.now-300000, s.now)
	if err != nil {
		return 0, false
	}
	defer rows.Close()
	var total float64
	for rows.Next() {
		var raw string
		var r struct{ BkPx, Sz string }
		if rows.Scan(&raw) != nil || json.Unmarshal([]byte(raw), &r) != nil {
			return 0, false
		}
		p, ok := parse(r.BkPx)
		q, valid := parse(r.Sz)
		if !ok || !valid || p <= 0 || q <= 0 {
			return 0, false
		}
		total += p * q * unit
	}
	return total, rows.Err() == nil
}
func (s *instrument) stat(name string, target, tolerance int64) (float64, bool) {
	var raw string
	var data [][]string
	if s.tx.QueryRow(`SELECT body FROM samples WHERE resource=? AND symbol=? AND received BETWEEN ? AND ?`, "rubik/stat/contracts/"+name, s.symbol, s.now-900000, s.now+1000).Scan(&raw) != nil || json.Unmarshal([]byte(raw), &data) != nil {
		return 0, false
	}
	best := float64(tolerance) + 1
	var value float64
	for _, row := range data {
		if len(row) < 2 {
			continue
		}
		ts, err := strconv.ParseInt(row[0], 10, 64)
		diff := math.Abs(float64(ts) - float64(target))
		if err == nil && ts > 0 && ts <= s.now+1000 && diff < best {
			if x, ok := parse(row[1]); ok && x >= 0 {
				value = x
				best = diff
			}
		}
	}
	return value, best <= float64(tolerance)
}
