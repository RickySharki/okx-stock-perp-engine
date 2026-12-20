package contextfeed

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"
)

func AgentShow(tx *sql.Tx, command string, limit int) error {
	now := time.Now()
	switch command {
	case "spot", "scan":
		return agentMarket(tx, command, now)
	case "news":
		rows, err := tx.Query(`SELECT source,ts,title,url FROM context_news ORDER BY ts DESC LIMIT ?`, min(limit, 500))
		if err != nil {
			return err
		}
		defer rows.Close()
		items := []any{}
		for rows.Next() {
			var source, title, link string
			var stamp int64
			if err := rows.Scan(&source, &stamp, &title, &link); err != nil {
				return err
			}
			items = append(items, map[string]any{"source": source, "ts": stamp, "title": title, "url": link})
		}
		if err := rows.Err(); err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "news", "items": items, "health": agentHealth(tx, false, now)})
	default:
		return errors.New("unknown contextfeed command")
	}
}

func agentMarket(tx *sql.Tx, command string, now time.Time) error {
	ready := false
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
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			name := strings.TrimSuffix(id, "-USDT-SWAP")
			if name == "ANTHROPIC" {
				name = "ANT"
			}
			list = append(list, name)
		}
		if len(list) == 0 {
			return errors.New("pool unavailable")
		}
	}
	items := []any{}
	for _, ticker := range list {
		item := map[string]any{"ticker": ticker}
		if ready {
			quote, status, err := spotView(tx, ticker, now)
			if err != nil {
				return err
			}
			item["spot"] = map[string]any{"price": quote.price, "ts": quote.ts, "previous": quote.previous, "status": status}
		} else {
			item["spot"] = map[string]any{"status": "cache_unavailable"}
		}
		symbol := ticker + "-USDT-SWAP"
		if ticker == "ANT" {
			symbol = "ANTHROPIC-USDT-SWAP"
		}
		var stamp int64
		var raw string
		err := tx.QueryRow(`SELECT ts,body FROM live WHERE channel='tickers' AND symbol=? ORDER BY ts DESC LIMIT 1`, symbol).Scan(&stamp, &raw)
		swap := map[string]any{"status": "unavailable"}
		if err == nil {
			var record struct {
				Last, Open24h string
			}
			if json.Unmarshal([]byte(raw), &record) == nil && positive(record.Last) > 0 {
				swap["last"] = positive(record.Last)
				swap["ageMs"] = now.UnixMilli() - stamp
				swap["open24h"] = positive(record.Open24h)
			}
		} else if err != sql.ErrNoRows {
			return err
		}
		item["swap"] = swap
		trends := map[string]any{}
		for _, bar := range []string{"1m", "5m", "15m", "1H", "4H"} {
			value, err := trend(tx, symbol, bar, now)
			if err != nil {
				return err
			}
			trends[bar] = value
		}
		item["trend"] = trends
		items = append(items, item)
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": command, "items": items, "health": agentHealth(tx, true, now)})
}

func agentHealth(tx *sql.Tx, spot bool, now time.Time) []map[string]any {
	rows, err := tx.Query(`SELECT source,checked,status FROM context_health ORDER BY source`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	result := []map[string]any{}
	for rows.Next() {
		var source, status string
		var stamp int64
		if rows.Scan(&source, &stamp, &status) != nil || strings.HasPrefix(source, "spot/") != spot {
			continue
		}
		age := now.Unix() - stamp
		if spot && !session(now) {
			continue
		}
		result = append(result, map[string]any{"source": source, "checked": stamp, "ageSec": age, "status": status, "fresh": status == "ok" && age >= 0 && age <= 600})
	}
	return result
}
