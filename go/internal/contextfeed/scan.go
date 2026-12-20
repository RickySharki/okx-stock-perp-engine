package contextfeed

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

func spotView(tx *sql.Tx, ticker string, now time.Time) (quote, string, error) {
	var item quote
	item.ticker = ticker
	if !session(now) {
		return quote{}, "休市，现货不可用", nil
	}
	var source string
	err := tx.QueryRow(`SELECT source,ts,price,previous FROM context_spot WHERE ticker=?`, ticker).Scan(&source, &item.ts, &item.price, &item.previous)
	if err == sql.ErrNoRows {
		return quote{}, "现货不可用", nil
	}
	if err != nil {
		return quote{}, "", err
	}
	age := now.Unix() - item.ts
	if !validQuote(item, now) {
		return quote{}, fmt.Sprintf("现货不可用，报价时间差 %ds", age), nil
	}
	change := "昨收未知"
	if item.previous > 0 {
		change = fmt.Sprintf("较昨收 %+.2f%%", 100*(item.price/item.previous-1))
	}
	return item, fmt.Sprintf("%.4f USD  %s  %s  %ds", item.price, change, source, age), nil
}

func showMarket(tx *sql.Tx, command string, now time.Time) error {
	var ready bool
	if err := tx.QueryRow(`SELECT count(*)=2 FROM sqlite_master WHERE type='table' AND name IN ('context_spot','context_health')`).Scan(&ready); err != nil {
		return err
	}
	list := tickers
	if command == "scan" {
		list = nil
		rows, err := tx.Query(`SELECT symbol FROM active ORDER BY symbol`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			name := strings.TrimSuffix(id, "-USDT-SWAP")
			if name == "ANTHROPIC" {
				name = "ANT"
			}
			list = append(list, name)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(list) == 0 {
			return fmt.Errorf("实时池未就绪")
		}
	}
	for _, ticker := range list {
		var item quote
		var err error
		view := "现货缓存未就绪"
		if ready {
			item, view, err = spotView(tx, ticker, now)
			if err != nil {
				return err
			}
		}
		if command == "spot" {
			fmt.Println(ticker, view)
			continue
		}
		symbol := ticker + "-USDT-SWAP"
		if ticker == "ANT" {
			symbol = "ANTHROPIC-USDT-SWAP"
		}
		var stamp int64
		var raw string
		err = tx.QueryRow(`SELECT ts,body FROM live WHERE channel='tickers' AND symbol=? ORDER BY ts DESC LIMIT 1`, symbol).Scan(&stamp, &raw)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		var record struct{ Last, Open24h string }
		swap := "永续不可用"
		age := now.UnixMilli() - stamp
		if err == nil && age >= -2000 && age <= 30000 && json.Unmarshal([]byte(raw), &record) == nil && positive(record.Last) > 0 {
			price := positive(record.Last)
			swap = fmt.Sprintf("永续 %.4f (%ds)", price, age/1000)
			if open := positive(record.Open24h); open > 0 {
				swap += fmt.Sprintf("  24h %+.2f%%", 100*(price/open-1))
			}
			if item.price > 0 {
				swap += fmt.Sprintf("  基差 %+.3f%%", 100*(price/item.price-1))
			}
		}
		fmt.Println(symbol, swap, view)
		var trends []string
		for _, bar := range []string{"1m", "5m", "15m", "1H", "4H"} {
			text, err := trend(tx, symbol, bar, now)
			if err != nil {
				return err
			}
			trends = append(trends, bar+" "+text)
		}
		fmt.Println(strings.Join(trends, "  |  "))
	}
	if ready {
		return health(tx, true, now)
	}
	return nil
}

func trend(tx *sql.Tx, symbol, bar string, now time.Time) (string, error) {
	var stamp, received int64
	var raw string
	err := tx.QueryRow(`SELECT ts,received,body FROM candles WHERE symbol=? AND bar=? ORDER BY ts DESC LIMIT 1`, symbol, bar).Scan(&stamp, &received, &raw)
	if err == sql.ErrNoRows {
		return "暂无", nil
	}
	if err != nil {
		return "", err
	}
	var candle struct {
		Open, Close, EMA5, EMA10, EMA20, RSI float64
		Closed                               bool
		Count                                int
	}
	if json.Unmarshal([]byte(raw), &candle) != nil || candle.Open <= 0 || candle.Close <= 0 {
		return "数据异常", nil
	}
	width, _ := time.ParseDuration(strings.ToLower(bar))
	end := time.UnixMilli(stamp).Add(width)
	if stamp > now.UnixMilli()+2000 || now.After(end.Add(30*time.Second)) || !candle.Closed && (received < now.UnixMilli()-75000 || received > now.UnixMilli()+2000) {
		return "过期", nil
	}
	state := "未收线"
	if candle.Closed {
		state = "已收线"
	}
	direction := "样本不足"
	if candle.Count >= 20 && candle.EMA20 > 0 && candle.EMA10 > 0 && candle.EMA5 > 0 {
		direction = "交错"
		if candle.EMA5 > candle.EMA10 && candle.EMA10 > candle.EMA20 {
			direction = "多头排列"
		}
		if candle.EMA5 < candle.EMA10 && candle.EMA10 < candle.EMA20 {
			direction = "空头排列"
		}
		direction += fmt.Sprintf(" RSI %.1f", candle.RSI)
	}
	return fmt.Sprintf("%s %+.2f%% %s", state, 100*(candle.Close/candle.Open-1), direction), nil
}
