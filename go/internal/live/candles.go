package live

import (
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"time"
)

var Symbols = []string{}
var Bars = map[string]int64{"1m": 1, "5m": 5, "15m": 15, "1H": 60, "4H": 240, "1D": 1440}

type Candle struct {
	TS                                                     int64
	Open, High, Low, Close, Volume, Quote                  float64
	Closed                                                 bool
	EMA5, EMA10, EMA20, Upper, Mid, Lower, Width, RSI, ATR float64
	Count                                                  int
}

type rolling struct {
	last       Candle
	window     [20]float64
	gain, loss float64
}

func (state rolling) next(bar Candle) rolling {
	prev := state.last
	bar.Count = prev.Count + 1
	ema := func(old, period float64) float64 {
		if prev.Count == 0 {
			return bar.Close
		}
		return old + 2*(bar.Close-old)/(period+1)
	}
	bar.EMA5, bar.EMA10, bar.EMA20 = ema(prev.EMA5, 5), ema(prev.EMA10, 10), ema(prev.EMA20, 20)
	state.window[prev.Count%20] = bar.Close
	if bar.Count >= 20 {
		for _, price := range state.window {
			bar.Mid += price / 20
		}
		var variance float64
		for _, price := range state.window {
			variance += (price - bar.Mid) * (price - bar.Mid) / 20
		}
		offset := 2 * math.Sqrt(variance)
		bar.Upper, bar.Lower = bar.Mid+offset, bar.Mid-offset
		bar.Width = 2 * offset / bar.Mid
	}
	tr := bar.High - bar.Low
	if prev.Count > 0 {
		tr = max(tr, math.Abs(bar.High-prev.Close), math.Abs(bar.Low-prev.Close))
		change := bar.Close - prev.Close
		divisor := float64(min(prev.Count, 14))
		state.gain += (max(change, 0) - state.gain) / divisor
		state.loss += (max(-change, 0) - state.loss) / divisor
		bar.RSI = 50
		if state.gain+state.loss > 0 {
			bar.RSI = 100 * state.gain / (state.gain + state.loss)
		}
	}
	bar.ATR = prev.ATR + (tr-prev.ATR)/float64(min(bar.Count, 14))
	state.last = bar
	return state
}

func parseBar(raw json.RawMessage) (Candle, error) {
	var row []string
	var bar Candle
	if json.Unmarshal(raw, &row) != nil || len(row) < 9 {
		return bar, errors.New("invalid candle")
	}
	stamp, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil || row[8] != "0" && row[8] != "1" {
		return bar, errors.New("invalid candle timestamp or confirmation")
	}
	bar.TS = stamp
	for index, target := range []*float64{&bar.Open, &bar.High, &bar.Low, &bar.Close, &bar.Volume, nil, &bar.Quote} {
		if target == nil {
			continue
		}
		value, err := strconv.ParseFloat(row[index+1], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return bar, errors.New("invalid OHLCV")
		}
		*target = value
	}
	bar.Closed = row[8] == "1"
	if bar.TS <= 0 || bar.Volume < 0 || bar.Quote < 0 || bar.Low <= 0 || bar.Low > min(bar.Open, bar.Close) || bar.High < max(bar.Open, bar.Close) {
		return bar, errors.New("invalid range")
	}
	return bar, nil
}

type series struct{ base, current rolling }

var errGap = errors.New("candle gap")

func (history *series) save(db *sql.DB, symbol, interval string, rows []json.RawMessage) error {
	return history.saveAt(db, symbol, interval, rows, 0)
}

func (history *series) saveAt(db *sql.DB, symbol, interval string, rows []json.RawMessage, received int64) error {
	realtime := received == 0
	if realtime {
		received = time.Now().UnixMilli()
	}
	next := *history
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT INTO candles VALUES(?,?,?,?,?)
		ON CONFLICT(symbol,bar,ts) DO UPDATE SET received=excluded.received,body=excluded.body
		WHERE (candles.received<excluded.received OR (? AND candles.received=excluded.received))
		AND json_extract(candles.body,'$.Closed')=0
		AND (json_extract(excluded.body,'$.Closed')=1 OR
		     json_extract(excluded.body,'$.Volume')>=json_extract(candles.body,'$.Volume'))`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for index := len(rows) - 1; index >= 0; index-- {
		bar, err := parseBar(rows[index])
		if err != nil {
			return err
		}
		last := next.current.last
		if bar.TS < last.TS || bar.TS == last.TS && last.Closed {
			continue
		}
		if bar.TS > last.TS {
			if last.TS > 0 && (bar.TS-last.TS != Bars[interval]*60000 || !last.Closed) {
				return errGap
			}
			next.base = next.current
		}
		next.current = next.base.next(bar)
		body, err := json.Marshal(next.current.last)
		if err != nil {
			return err
		}
		if _, err = stmt.Exec(symbol, interval, bar.TS, received, string(body), realtime); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err == nil {
		*history = next
	}
	return err
}
