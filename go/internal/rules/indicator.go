package rules

import (
	"math"
	"trade/shadow/internal/bars"
)

func vwap(window []bars.Bar) (float64, bool) {
	var weighted, volume float64
	for _, bar := range window {
		if bar.Volume > 0 {
			typical := (bar.High + bar.Low + bar.Close) / 3
			weighted += typical * bar.Volume
			volume += bar.Volume
		}
	}
	if volume <= 0 || !finite(volume) || !finite(weighted) {
		return 0, false
	}
	return weighted / volume, true
}

// History is newest first. The head may still be forming. Every predecessor
// must be closed and contiguous (checked by the SQLite reader).
func indicator(i Input, history []bars.Bar) (float64, bool) {
	n := i.N
	if len(history) == 0 || n < 0 || n > len(history) {
		return 0, false
	}
	cur := history[0]
	switch i.Name {
	case "open":
		return cur.Open, true
	case "high":
		return cur.High, true
	case "low":
		return cur.Low, true
	case "close":
		return cur.Close, true
	case "vol":
		return cur.Volume, true
	case "wick_down_pct", "wick_up_pct":
		width := cur.High - cur.Low
		if width <= 0 {
			return 0, false
		}
		wick := min(cur.Open, cur.Close) - cur.Low
		if i.Name == "wick_up_pct" {
			wick = cur.High - max(cur.Open, cur.Close)
		}
		return 100 * wick / width, true
	case "prev_close", "prev_low", "prev_high", "vol_ratio", "high_n", "low_n":
		if len(history) <= max(n, 1) {
			return 0, false
		}
		prev := history[1]
		switch i.Name {
		case "prev_close":
			return prev.Close, true
		case "prev_high":
			return prev.High, true
		case "prev_low":
			return prev.Low, true
		}
		hi, lo, vol := prev.High, prev.Low, 0.
		for _, b := range history[1 : n+1] {
			hi = max(hi, b.High)
			lo = min(lo, b.Low)
			vol += b.Volume
		}
		if i.Name == "high_n" {
			return hi, true
		}
		if i.Name == "low_n" {
			return lo, true
		}
		if vol <= 0 {
			return 0, false
		}
		return cur.Volume * float64(n) / vol, true
	}
	if n == 0 {
		return 0, false
	}
	period := float64(n)
	switch i.Name {
	case "vwap_n":
		if n > maxVWAPPeriod {
			return 0, false
		}
		return vwap(history[:n])
	case "sma", "boll_mid", "boll_lb", "boll_ub", "boll_bw":
		var mean, variance float64
		for _, b := range history[:n] {
			mean += b.Close / period
		}
		if i.Name == "sma" || i.Name == "boll_mid" {
			return mean, true
		}
		for _, b := range history[:n] {
			d := b.Close - mean
			variance += d * d / period
		}
		offset := i.Mult * math.Sqrt(variance)
		if i.Name == "boll_lb" {
			return mean - offset, true
		}
		if i.Name == "boll_ub" {
			return mean + offset, true
		}
		return 200 * offset / mean, mean > 0
	case "ema", "atr", "atr_pct", "rsi":
		if i.Name == "rsi" && len(history) <= n {
			return 0, false
		}
		// Keep the seed window independent of the other indicators in this poll.
		size := min(len(history), max(300, n+1))
		first := history[size-1]
		ema, atr := first.Close, first.High-first.Low
		var gain, loss float64
		for k := size - 2; k >= 0; k-- {
			b, prev := history[k], history[k+1].Close
			ema += 2 * (b.Close - ema) / (period + 1)
			tr := max(b.High-b.Low, math.Abs(b.High-prev), math.Abs(b.Low-prev))
			atr += (tr - atr) / float64(min(n, size-k))
			divisor := float64(min(n, size-k-1))
			gain += (max(b.Close-prev, 0) - gain) / divisor
			loss += (max(prev-b.Close, 0) - loss) / divisor
		}
		switch i.Name {
		case "ema":
			return ema, true
		case "atr":
			return atr, true
		case "atr_pct":
			return 100 * atr / cur.Close, cur.Close > 0
		}
		if gain+loss == 0 {
			return 50, true
		}
		return 100 * gain / (gain + loss), true
	}
	return 0, false
}
