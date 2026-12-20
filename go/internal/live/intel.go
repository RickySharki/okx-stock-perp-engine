package live

import (
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"trade/shadow/internal/rules"
)

const (
	intelQuoteMaxAge int64 = 30_000
	intelBookMaxAge  int64 = 15_000
	intelStatMaxAge  int64 = 900_000
)

type intelMissing struct {
	items []string
	seen  map[string]bool
}

func newIntelMissing() *intelMissing {
	return &intelMissing{seen: map[string]bool{}}
}

func (missing *intelMissing) add(reason string) {
	if reason == "" || missing.seen[reason] {
		return
	}
	missing.seen[reason] = true
	missing.items = append(missing.items, reason)
}

func Intel(tx *sql.Tx, symbol string) error {
	snapshot, err := intelSnapshot(tx, symbol, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(snapshot)
}

func intelSnapshot(tx *sql.Tx, symbol string, now int64) (map[string]any, error) {
	missing := newIntelMissing()
	result := map[string]any{
		"ok":          true,
		"command":     "intel",
		"symbol":      symbol,
		"asOfUtc":     time.UnixMilli(now).UTC().Format(time.RFC3339Nano),
		"last":        nil,
		"mark":        nil,
		"index":       nil,
		"basisPct":    nil,
		"fundingRate": nil,
		"priceLimit":  map[string]any{"buyLmt": nil, "sellLmt": nil},
		"vwap":        nil,
		"vwapDevPct":  nil,
	}

	ticker, tickerOK, err := intelLiveRecord(tx, "tickers", symbol, now, intelQuoteMaxAge)
	if err != nil {
		return nil, err
	}
	last, lastOK := intelPositive(ticker.Last)
	if !tickerOK || !lastOK {
		last, lastOK = intelBroadLast(tx, symbol, now)
	}
	if lastOK {
		result["last"] = last
	} else {
		missing.add("last_unavailable_or_stale")
	}

	mark, markOK, err := intelLiveNumber(tx, "mark-price", symbol, now, intelQuoteMaxAge, func(record Record) string {
		return record.MarkPx
	})
	if err != nil {
		return nil, err
	}
	if markOK {
		result["mark"] = mark
	} else {
		missing.add("mark_unavailable_or_stale")
	}

	index, indexOK, err := intelLiveNumber(tx, "index-tickers", symbol, now, intelQuoteMaxAge, func(record Record) string {
		return record.IdxPx
	})
	if err != nil {
		return nil, err
	}
	if indexOK {
		result["index"] = index
	} else {
		missing.add("index_unavailable_or_stale")
	}
	if markOK && indexOK && index > 0 {
		result["basisPct"] = 100 * (mark/index - 1)
	} else {
		missing.add("basis_pct_requires_mark_and_index")
	}

	funding, fundingOK, err := intelLiveNumber(tx, "funding-rate", symbol, now, intelStatMaxAge, func(record Record) string {
		return record.FundingRate
	})
	if err != nil {
		return nil, err
	}
	if fundingOK {
		result["fundingRate"] = funding
	} else {
		missing.add("funding_rate_unavailable_or_stale")
	}

	for _, field := range []struct {
		channel string
		key     string
		value   func(Record) string
	}{
		{"price-limit", "buyLmt", func(record Record) string { return record.BuyLmt }},
		{"price-limit", "sellLmt", func(record Record) string { return record.SellLmt }},
	} {
		value, ok, err := intelLiveNumber(tx, field.channel, symbol, now, intelStatMaxAge, field.value)
		if err != nil {
			return nil, err
		}
		result["priceLimit"].(map[string]any)[field.key] = nil
		if ok {
			result["priceLimit"].(map[string]any)[field.key] = value
		} else {
			missing.add(field.key + "_unavailable_or_stale")
		}
	}

	vwap := marketValueAt(tx, symbol, "vwap", now)
	vwapDev := marketValueAt(tx, symbol, "vwap_dev_pct", now)
	if vwap != nil {
		result["vwap"] = vwap
	} else {
		missing.add("vwap_unavailable_or_insufficient_history")
	}
	if vwapDev != nil {
		result["vwapDevPct"] = vwapDev
	} else {
		missing.add("vwap_dev_pct_unavailable_or_insufficient_history")
	}

	crossSection, err := intelCrossSection(tx, symbol, now, missing)
	if err != nil {
		return nil, err
	}
	result["crossSection"] = crossSection

	flowMatrix, err := intelFlowMatrix(tx, symbol, now, last, lastOK, missing)
	if err != nil {
		return nil, err
	}
	result["flowMatrix"] = flowMatrix

	bookDynamics, err := intelBookDynamics(tx, symbol, now, missing)
	if err != nil {
		return nil, err
	}
	result["bookDynamics"] = bookDynamics

	positioning, err := intelPositioning(tx, symbol, now, missing)
	if err != nil {
		return nil, err
	}
	result["positioning"] = positioning

	catalysts, err := intelCatalysts(tx, symbol, missing)
	if err != nil {
		return nil, err
	}
	result["catalysts"] = catalysts
	result["missing"] = missing.items
	return result, nil
}

func intelLiveRecord(tx *sql.Tx, channel, symbol string, now, maxAge int64) (Record, bool, error) {
	var stamp int64
	var body string
	err := tx.QueryRow(`SELECT ts,body FROM live WHERE channel=? AND id=?`, channel, symbol).Scan(&stamp, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, false, nil
	}
	if err != nil {
		return Record{}, false, err
	}
	if stamp > now+1000 || now-stamp > maxAge {
		return Record{}, false, nil
	}
	var record Record
	if err := json.Unmarshal([]byte(body), &record); err != nil {
		return Record{}, false, nil
	}
	return record, true, nil
}

func intelLiveNumber(tx *sql.Tx, channel, symbol string, now, maxAge int64, value func(Record) string) (float64, bool, error) {
	record, fresh, err := intelLiveRecord(tx, channel, symbol, now, maxAge)
	if err != nil || !fresh {
		return 0, false, err
	}
	number, ok := intelPositive(value(record))
	return number, ok, nil
}

func intelPositive(text string) (float64, bool) {
	value, err := strconv.ParseFloat(text, 64)
	return value, err == nil && value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}

func intelBroadLast(tx *sql.Tx, symbol string, now int64) (float64, bool) {
	var last, stamp, received float64
	err := tx.QueryRow(`SELECT last,ts,received FROM broad WHERE symbol=?`, symbol).Scan(&last, &stamp, &received)
	if err != nil || last <= 0 || stamp > float64(now+1000) || received > float64(now+1000) ||
		float64(now)-stamp > float64(intelQuoteMaxAge) || float64(now)-received > float64(intelQuoteMaxAge) {
		return 0, false
	}
	return last, true
}

func marketValueAt(tx *sql.Tx, symbol, name string, now int64) any {
	value, ok := rules.NewMarket(tx, now, nil).Resolver(symbol)(rules.Input{Name: name})
	if !ok || math.IsNaN(value) || math.IsInf(value, 0) {
		return nil
	}
	return value
}

func intelCandleAt(tx *sql.Tx, symbol, bar string, stamp int64) (Candle, bool, error) {
	var body string
	err := tx.QueryRow(`SELECT body FROM candles
		WHERE symbol=? AND bar=? AND ts=? AND json_extract(body,'$.Closed')=1`,
		symbol, bar, stamp).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return Candle{}, false, nil
	}
	if err != nil {
		return Candle{}, false, err
	}
	var candle Candle
	if err := json.Unmarshal([]byte(body), &candle); err != nil {
		return Candle{}, false, nil
	}
	return candle, candle.Close > 0, nil
}

func intelLatestCandleStamp(tx *sql.Tx, symbol, bar string, now int64) (int64, bool, error) {
	var stamp int64
	err := tx.QueryRow(`SELECT ts FROM candles
		WHERE symbol=? AND bar=? AND ts<=? AND json_extract(body,'$.Closed')=1
		ORDER BY ts DESC LIMIT 1`, symbol, bar, now).Scan(&stamp)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return stamp, err == nil, err
}

func intelCrossSection(tx *sql.Tx, symbol string, now int64, missing *intelMissing) (map[string]any, error) {
	result := map[string]any{}
	for _, bar := range []string{"5m", "15m", "1H", "4H"} {
		end, ok, err := intelLatestCandleStamp(tx, symbol, bar, now)
		if err != nil {
			return nil, err
		}
		item := map[string]any{
			"returnPct": nil, "relQqqPct": nil, "rank": nil, "total": nil,
			"breadthUpPct": nil, "dispersionPct": nil,
		}
		if !ok {
			missing.add("cross_section_" + bar + "_target_candle")
			missing.add("cross_section_" + bar + "_pool_returns")
			result[bar] = item
			continue
		}
		returns, err := intelPoolReturns(tx, bar, end)
		if err != nil {
			return nil, err
		}
		target, targetOK := returns[symbol]
		if targetOK {
			item["returnPct"] = target
		} else {
			missing.add("cross_section_" + bar + "_target_return")
		}
		qqq, qqqOK := returns["QQQ-USDT-SWAP"]
		if targetOK && qqqOK {
			item["relQqqPct"] = target - qqq
		} else {
			missing.add("cross_section_" + bar + "_qqq_return")
		}
		values := make([]float64, 0, len(returns))
		for _, value := range returns {
			values = append(values, value)
		}
		slices.Sort(values)
		if len(values) > 0 {
			rank := 1
			for _, value := range values {
				if value > target {
					rank++
				}
			}
			if targetOK {
				item["rank"] = rank
			} else {
				item["rank"] = nil
			}
			item["total"] = len(values)
			up := 0
			for _, value := range values {
				if value > 0 {
					up++
				}
			}
			item["breadthUpPct"] = 100 * float64(up) / float64(len(values))
			mean := 0.0
			for _, value := range values {
				mean += value
			}
			mean /= float64(len(values))
			variance := 0.0
			for _, value := range values {
				variance += (value - mean) * (value - mean)
			}
			item["dispersionPct"] = math.Sqrt(variance / float64(len(values)))
		} else {
			missing.add("cross_section_" + bar + "_pool_returns")
		}
		result[bar] = item
	}
	return result, nil
}

func intelPoolReturns(tx *sql.Tx, bar string, end int64) (map[string]float64, error) {
	width := Bars[bar] * 60000
	rows, err := tx.Query(`SELECT u.symbol, start.body, finish.body
		FROM universe u
		JOIN candles start ON start.symbol=u.symbol AND start.bar=? AND start.ts=? AND json_extract(start.body,'$.Closed')=1
		JOIN candles finish ON finish.symbol=u.symbol AND finish.bar=? AND finish.ts=? AND json_extract(finish.body,'$.Closed')=1`,
		bar, end-width, bar, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string]float64{}
	for rows.Next() {
		var symbol, startRaw, finishRaw string
		if err := rows.Scan(&symbol, &startRaw, &finishRaw); err != nil {
			return nil, err
		}
		var start, finish Candle
		if json.Unmarshal([]byte(startRaw), &start) != nil || json.Unmarshal([]byte(finishRaw), &finish) != nil ||
			start.Close <= 0 || finish.Close <= 0 {
			continue
		}
		result[symbol] = 100 * (finish.Close/start.Close - 1)
	}
	return result, rows.Err()
}

func intelFlowMatrix(tx *sql.Tx, symbol string, now int64, last float64, lastOK bool, missing *intelMissing) (map[string]any, error) {
	result := map[string]any{}
	for _, bar := range []string{"1m", "5m", "15m", "1H"} {
		window := Bars[bar] * 60000
		end, ok, err := intelLatestCandleStamp(tx, symbol, bar, now)
		if err != nil {
			return nil, err
		}
		price, priceOK := last, lastOK
		if !ok {
			missing.add("flow_" + bar + "_price_window")
		}
		if !priceOK && ok {
			candle, found, err := intelCandleAt(tx, symbol, bar, end)
			if err != nil {
				return nil, err
			}
			price, priceOK = candle.Close, found
		}
		start, startOK := Candle{}, false
		if ok {
			start, startOK, err = intelCandleAt(tx, symbol, bar, end-window)
			if err != nil {
				return nil, err
			}
		}
		item := map[string]any{
			"dPricePct": nil, "dOiPct": nil, "cvdUsd": nil, "volumeUsd": nil,
			"liqUsd": nil, "efficiency": nil, "quadrant": "missing",
		}
		if priceOK && startOK && start.Close > 0 {
			item["dPricePct"] = 100 * (price/start.Close - 1)
		} else {
			missing.add("flow_" + bar + "_price_change")
		}

		unit, unitOK := intelContractUnit(tx, symbol, now)
		oiEnd, oiEndOK := intelLatestOI(tx, symbol, now, intelStatMaxAge)
		oiStart, oiStartOK := intelHistoricalOI(tx, symbol, end-window)
		if oiEndOK && oiStartOK && oiStart > 0 {
			item["dOiPct"] = 100 * (oiEnd/oiStart - 1)
		} else {
			missing.add("flow_" + bar + "_oi_change")
		}

		if unitOK && lastOK {
			cvd, cvdOK, err := intelCVD(tx, symbol, now, window)
			if err != nil {
				return nil, err
			}
			if cvdOK {
				item["cvdUsd"] = cvd * last * unit
			} else {
				missing.add("flow_" + bar + "_cvd")
			}
		} else {
			missing.add("flow_" + bar + "_cvd_contract_unit")
		}

		volume, path, volumeOK, err := intelCandleTotals(tx, symbol, bar, end, window)
		if err != nil {
			return nil, err
		}
		if volumeOK {
			item["volumeUsd"] = volume
			if priceOK && startOK {
				displacement := math.Abs(price - start.Close)
				if path > 0 {
					item["efficiency"] = displacement / path
				} else {
					missing.add("flow_" + bar + "_zero_path_amplitude")
				}
			}
		} else {
			missing.add("flow_" + bar + "_volume")
		}

		liq, liqOK, err := intelLiquidations(tx, symbol, now, window, unit, unitOK)
		if err != nil {
			return nil, err
		}
		if liqOK {
			item["liqUsd"] = liq
		} else {
			missing.add("flow_" + bar + "_liquidations")
		}
		if priceChange, ok := item["dPricePct"].(float64); ok {
			if oiChange, ok := item["dOiPct"].(float64); ok {
				if priceChange >= 0 && oiChange >= 0 {
					item["quadrant"] = "price_up_oi_up"
				} else if priceChange >= 0 {
					item["quadrant"] = "price_up_oi_down"
				} else if oiChange >= 0 {
					item["quadrant"] = "price_down_oi_up"
				} else {
					item["quadrant"] = "price_down_oi_down"
				}
			}
		}
		result[bar] = item
	}
	return result, nil
}

func intelContractUnit(tx *sql.Tx, symbol string, now int64) (float64, bool) {
	var body string
	if tx.QueryRow(`SELECT body FROM stock_specs WHERE symbol=? AND received BETWEEN ? AND ?`,
		symbol, now-intelStatMaxAge, now+1000).Scan(&body) != nil {
		return 0, false
	}
	var spec struct {
		CtVal  string
		CtMult string
	}
	if json.Unmarshal([]byte(body), &spec) != nil {
		return 0, false
	}
	value, ok := intelPositive(spec.CtVal)
	if !ok {
		return 0, false
	}
	if spec.CtMult != "" {
		mult, valid := intelPositive(spec.CtMult)
		if !valid {
			return 0, false
		}
		value *= mult
	}
	return value, value > 0
}

func intelLatestOI(tx *sql.Tx, symbol string, now, maxAge int64) (float64, bool) {
	var stamp int64
	var body string
	if tx.QueryRow(`SELECT ts,body FROM live WHERE channel='open-interest' AND id=?`, symbol).Scan(&stamp, &body) != nil ||
		stamp > now+1000 || now-stamp > maxAge {
		return 0, false
	}
	var record Record
	if json.Unmarshal([]byte(body), &record) != nil {
		return 0, false
	}
	return intelPositive(record.Oi)
}

func intelHistoricalOI(tx *sql.Tx, symbol string, target int64) (float64, bool) {
	var oi float64
	err := tx.QueryRow(`SELECT oi FROM oi_history
		WHERE symbol=? AND abs(ts-?)<=12000 ORDER BY abs(ts-?) LIMIT 1`, symbol, target, target).Scan(&oi)
	return oi, err == nil && oi > 0
}

func intelCVD(tx *sql.Tx, symbol string, now, window int64) (float64, bool, error) {
	var sum sql.NullFloat64
	var earliest, latest int64
	err := tx.QueryRow(`SELECT sum(qty),min(ts),max(ts) FROM flow
		WHERE symbol=? AND ts>? AND ts<=?`, symbol, now-window, now).Scan(&sum, &earliest, &latest)
	if err != nil {
		return 0, false, err
	}
	if !sum.Valid || earliest > now-window || latest < now-30000 {
		return 0, false, nil
	}
	return sum.Float64, true, nil
}

func intelCandleTotals(tx *sql.Tx, symbol, bar string, end, window int64) (float64, float64, bool, error) {
	if end == 0 {
		return 0, 0, false, nil
	}
	rows, err := tx.Query(`SELECT body FROM candles
		WHERE symbol=? AND bar=? AND ts>? AND ts<=? AND json_extract(body,'$.Closed')=1 ORDER BY ts`,
		symbol, bar, end-window, end)
	if err != nil {
		return 0, 0, false, err
	}
	defer rows.Close()
	var volume, path float64
	count := 0
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			return 0, 0, false, err
		}
		var candle Candle
		if json.Unmarshal([]byte(body), &candle) != nil || candle.Close <= 0 {
			continue
		}
		volume += candle.Quote
		path += candle.High - candle.Low
		count++
	}
	return volume, path, count > 0 && volume >= 0, rows.Err()
}

func intelLiquidations(tx *sql.Tx, symbol string, now, window int64, unit float64, unitOK bool) (float64, bool, error) {
	if !unitOK {
		return 0, false, nil
	}
	var ready bool
	if err := tx.QueryRow(`SELECT status='ready' AND ts BETWEEN ? AND ? FROM feed WHERE name='liquidations'`,
		now-window, now+1000).Scan(&ready); err != nil || !ready {
		return 0, false, nil
	}
	rows, err := tx.Query(`SELECT body FROM journal
		WHERE channel='liquidation-orders' AND symbol=? AND ts>? AND ts<=?`, symbol, now-window, now)
	if err != nil {
		return 0, false, err
	}
	defer rows.Close()
	var total float64
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			return 0, false, err
		}
		var record struct {
			BkPx string
			Sz   string
		}
		if json.Unmarshal([]byte(body), &record) != nil {
			return 0, false, nil
		}
		price, priceOK := intelPositive(record.BkPx)
		size, sizeOK := intelPositive(record.Sz)
		if !priceOK || !sizeOK {
			return 0, false, nil
		}
		total += price * size * unit
	}
	return total, rows.Err() == nil, rows.Err()
}

func intelBookDynamics(tx *sql.Tx, symbol string, now int64, missing *intelMissing) (map[string]any, error) {
	result := map[string]any{
		"spreadBps": nil, "microprice": nil, "micropriceDevBps": nil,
		"bid20Usd": nil, "ask20Usd": nil, "imbalance": nil,
		"impactBuyBps":  map[string]any{"1000": nil, "5000": nil},
		"impactSellBps": map[string]any{"1000": nil, "5000": nil},
	}
	var stamp, received int64
	var bidsRaw, asksRaw string
	err := tx.QueryRow(`SELECT ts,received,bids,asks FROM depth WHERE symbol=?`, symbol).Scan(&stamp, &received, &bidsRaw, &asksRaw)
	if errors.Is(err, sql.ErrNoRows) || stamp > now+1000 || received > now+1000 ||
		now-stamp > intelBookMaxAge || now-received > intelBookMaxAge {
		missing.add("book_dynamics_depth_unavailable_or_stale")
		missing.add("book_dynamics_history_unavailable")
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	var bids, asks [][]string
	if json.Unmarshal([]byte(bidsRaw), &bids) != nil || json.Unmarshal([]byte(asksRaw), &asks) != nil || len(bids) < 20 || len(asks) < 20 {
		missing.add("book_dynamics_depth_incomplete")
		missing.add("book_dynamics_history_unavailable")
		return result, nil
	}
	bidPrice, bidQty, bidOK := intelLevel(bids[0])
	askPrice, askQty, askOK := intelLevel(asks[0])
	if bidOK && askOK && askPrice >= bidPrice {
		mid := (bidPrice + askPrice) / 2
		result["spreadBps"] = 10000 * (askPrice - bidPrice) / mid
		if bidQty+askQty > 0 {
			micro := (askPrice*bidQty + bidPrice*askQty) / (bidQty + askQty)
			result["microprice"] = micro
			result["micropriceDevBps"] = 10000 * (micro - mid) / mid
		}
	} else {
		missing.add("book_dynamics_best_levels_invalid")
	}
	unit, unitOK := intelContractUnit(tx, symbol, now)
	if !unitOK {
		missing.add("book_dynamics_contract_unit")
	} else {
		bidTotal, bidOK := intelBookNotional(bids, unit)
		askTotal, askOK := intelBookNotional(asks, unit)
		if bidOK {
			result["bid20Usd"] = bidTotal
		} else {
			missing.add("book_dynamics_bid20_invalid")
		}
		if askOK {
			result["ask20Usd"] = askTotal
		} else {
			missing.add("book_dynamics_ask20_invalid")
		}
		if bidOK && askOK && bidTotal+askTotal > 0 {
			result["imbalance"] = bidTotal / (bidTotal + askTotal)
		}
		for _, notional := range []float64{1000, 5000} {
			if impact, ok := intelImpact(asks, unit, notional, true); ok {
				result["impactBuyBps"].(map[string]any)[strconv.Itoa(int(notional))] = impact
			} else {
				missing.add("book_dynamics_impact_buy_" + strconv.Itoa(int(notional)))
			}
			if impact, ok := intelImpact(bids, unit, notional, false); ok {
				result["impactSellBps"].(map[string]any)[strconv.Itoa(int(notional))] = impact
			} else {
				missing.add("book_dynamics_impact_sell_" + strconv.Itoa(int(notional)))
			}
		}
	}
	missing.add("book_dynamics_history_unavailable")
	return result, nil
}

func intelLevel(level []string) (float64, float64, bool) {
	if len(level) < 2 {
		return 0, 0, false
	}
	price, priceOK := intelPositive(level[0])
	qty, qtyOK := intelPositive(level[1])
	return price, qty, priceOK && qtyOK
}

func intelBookNotional(levels [][]string, unit float64) (float64, bool) {
	var total float64
	for _, level := range levels[:min(20, len(levels))] {
		price, qty, ok := intelLevel(level)
		if !ok {
			return 0, false
		}
		total += price * qty * unit
	}
	return total, true
}

func intelImpact(levels [][]string, unit, notional float64, buy bool) (float64, bool) {
	if len(levels) == 0 {
		return 0, false
	}
	var remaining, quote, quantity float64
	best, _, ok := intelLevel(levels[0])
	if !ok {
		return 0, false
	}
	remaining = notional
	for _, level := range levels[:min(20, len(levels))] {
		price, contracts, valid := intelLevel(level)
		if !valid {
			return 0, false
		}
		available := price * contracts * unit
		take := min(remaining, available)
		quote += take / unit
		quantity += take / (price * unit)
		remaining -= take
		if remaining <= 1e-9 {
			break
		}
	}
	if remaining > 1e-9 || quantity <= 0 {
		return 0, false
	}
	average := quote / quantity
	if buy {
		return 10000 * (average/best - 1), true
	}
	return 10000 * (best/average - 1), true
}

func intelPositioning(tx *sql.Tx, symbol string, now int64, missing *intelMissing) (map[string]any, error) {
	result := map[string]any{
		"ls_ratio": nil, "top_ls_acc": nil, "top_ls_pos": nil,
		"ls_divergence": nil, "top_size_bias": nil,
	}
	values := map[string]float64{}
	for name, key := range map[string]string{
		"long-short-account-ratio-contract":             "ls_ratio",
		"long-short-account-ratio-contract-top-trader":  "top_ls_acc",
		"long-short-position-ratio-contract-top-trader": "top_ls_pos",
	} {
		value, ok, err := intelStat(tx, symbol, name, now)
		if err != nil {
			return nil, err
		}
		if ok {
			values[key] = value
			result[key] = value
		} else {
			missing.add("positioning_" + key + "_unavailable_or_stale")
		}
	}
	if ratio, ok := values["ls_ratio"]; ok {
		if top, valid := values["top_ls_acc"]; valid && ratio > 0 && top > 0 {
			result["ls_divergence"] = math.Log(ratio) - math.Log(top)
		} else {
			missing.add("positioning_ls_divergence_requires_ls_ratio_and_top_ls_acc")
		}
	} else {
		missing.add("positioning_ls_divergence_requires_ls_ratio_and_top_ls_acc")
	}
	if position, ok := values["top_ls_pos"]; ok {
		if top, valid := values["top_ls_acc"]; valid && position > 0 && top > 0 {
			result["top_size_bias"] = math.Log(position) - math.Log(top)
		} else {
			missing.add("positioning_top_size_bias_requires_top_ls_pos_and_top_ls_acc")
		}
	} else {
		missing.add("positioning_top_size_bias_requires_top_ls_pos_and_top_ls_acc")
	}
	return result, nil
}

func intelStat(tx *sql.Tx, symbol, name string, now int64) (float64, bool, error) {
	var raw string
	var received int64
	resource := "rubik/stat/contracts/" + name
	err := tx.QueryRow(`SELECT received,body FROM samples WHERE resource=? AND symbol=?`, resource, symbol).Scan(&received, &raw)
	if errors.Is(err, sql.ErrNoRows) || received > now+1000 || now-received > intelStatMaxAge {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	var rows [][]string
	if json.Unmarshal([]byte(raw), &rows) != nil {
		return 0, false, nil
	}
	best := float64(intelStatMaxAge + 1_000)
	value := 0.0
	found := false
	for _, row := range rows {
		if len(row) < 2 {
			continue
		}
		stamp, stampErr := strconv.ParseInt(row[0], 10, 64)
		number, numberOK := intelPositive(row[1])
		diff := math.Abs(float64(stamp - now))
		if stampErr == nil && numberOK && stamp <= now+1000 && diff < best {
			best, value, found = diff, number, true
		}
	}
	return value, found, nil
}

func intelCatalysts(tx *sql.Tx, symbol string, missing *intelMissing) ([]any, error) {
	rows, err := tx.Query(`SELECT publish_ts_ms,source_ts_ms,received_ts_ms,source,title,
		prepriced,impulse,exhaustion,status FROM catalyst_events
		WHERE symbol=? ORDER BY publish_ts_ms DESC,received_ts_ms DESC LIMIT 3`, symbol)
	if err != nil {
		if strings.Contains(err.Error(), "no such table") {
			missing.add("catalysts_table_unavailable")
			return []any{}, nil
		}
		return nil, err
	}
	defer rows.Close()
	items := []any{}
	for rows.Next() {
		var publish, received int64
		var source, title, status string
		var sourceTS, pre, impulse, exhaustion sql.NullInt64
		if err := rows.Scan(&publish, &sourceTS, &received, &source, &title, &pre, &impulse, &exhaustion, &status); err != nil {
			return nil, err
		}
		items = append(items, map[string]any{
			"publishTsMs": publish, "sourceTsMs": intelNullableInt(sourceTS),
			"receivedTsMs": received, "source": source, "title": title,
			"prepriced": intelNullableInt(pre), "impulse": intelNullableInt(impulse),
			"exhaustion": intelNullableInt(exhaustion), "status": status,
		})
	}
	return items, rows.Err()
}

func intelNullableInt(value sql.NullInt64) any {
	if !value.Valid {
		return nil
	}
	return value.Int64
}
