package live

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"time"

	"trade/shadow/internal/rules"
	"trade/shadow/internal/sentiment"
)

func AgentRead(tx *sql.Tx, command, symbol, bar string, limit int) error {
	switch command {
	case "market":
		return agentMarket(tx, symbol, bar, limit)
	case "depth":
		return agentDepth(tx, symbol)
	case "top":
		return agentTop(tx, limit)
	case "movers":
		return agentRows(tx, command, `SELECT symbol,last,m1,m5,ts FROM (`+moversQuery+`) WHERE m1 IS NOT NULL ORDER BY abs(m1) DESC LIMIT ?`, limit)
	case "connections":
		return agentRows(tx, command, `SELECT name,status,ts,prior,previous FROM (SELECT name,status,ts,seq,lag(status) OVER w AS prior,lag(ts) OVER w AS previous FROM feed_history WINDOW w AS (PARTITION BY name ORDER BY seq)) ORDER BY seq DESC LIMIT ?`, limit)
	case "journal":
		return agentJournal(tx, limit)
	case "samples":
		return agentSamples(tx, symbol, limit)
	case "buzz":
		return agentBuzz(tx, symbol, limit)
	case "doctor":
		return agentDoctor(tx)
	case "intel":
		return Intel(tx, symbol)
	default:
		return errors.New("unsupported public command")
	}
}

func agentMarket(tx *sql.Tx, symbol, bar string, limit int) error {
	rows, err := tx.Query(`SELECT ts,body FROM candles WHERE symbol=? AND bar=? ORDER BY ts DESC LIMIT ?`, symbol, bar, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	candles := []any{}
	for rows.Next() {
		var stamp int64
		var body string
		if err := rows.Scan(&stamp, &body); err != nil {
			return err
		}
		var value map[string]any
		if json.Unmarshal([]byte(body), &value) == nil {
			value["ts"] = stamp
			candles = append(candles, value)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(candles) == 0 {
		return errors.New("no cached candles")
	}
	result := map[string]any{"ok": true, "command": "market", "symbol": symbol, "bar": bar, "candles": candles}
	for _, channel := range []string{"tickers", "mark-price", "index-tickers", "funding-rate", "open-interest", "price-limit"} {
		var body string
		if err := tx.QueryRow(`SELECT body FROM live WHERE channel=? AND id=?`, channel, symbol).Scan(&body); err == nil {
			var value any
			if json.Unmarshal([]byte(body), &value) == nil {
				result[channel] = value
			}
		}
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func agentDepth(tx *sql.Tx, symbol string) error {
	var stamp, received, sequence int64
	var bids, asks string
	if err := tx.QueryRow(`SELECT ts,received,seq,bids,asks FROM depth WHERE symbol=?`, symbol).Scan(&stamp, &received, &sequence, &bids, &asks); err != nil {
		return errors.New("depth unavailable")
	}
	var bidLevels, askLevels [][]string
	if json.Unmarshal([]byte(bids), &bidLevels) != nil || json.Unmarshal([]byte(asks), &askLevels) != nil {
		return errors.New("invalid depth")
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "depth", "symbol": symbol, "exchangeTs": stamp, "receivedTs": received, "sequence": sequence, "bids": bidLevels, "asks": askLevels})
}

func agentTop(tx *sql.Tx, limit int) error {
	rows, err := tx.Query(`SELECT symbol,last,turnover,ts FROM universe WHERE turnover>0 ORDER BY turnover DESC,symbol LIMIT ?`, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	items := []any{}
	for rows.Next() {
		var symbol string
		var last, turnover float64
		var stamp int64
		if err := rows.Scan(&symbol, &last, &turnover, &stamp); err != nil {
			return err
		}
		items = append(items, map[string]any{"symbol": symbol, "last": last, "turnover24h": turnover, "ts": stamp})
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "top", "items": items})
}

func agentRows(tx *sql.Tx, command, query string, limit int) error {
	rows, err := tx.Query(query, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	items := []map[string]any{}
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range values {
			pointers[index] = &values[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			return err
		}
		item := map[string]any{}
		for index, name := range columns {
			item[name] = values[index]
		}
		items = append(items, item)
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": command, "items": items})
}

func agentJournal(tx *sql.Tx, limit int) error {
	rows, err := tx.Query(`SELECT seq,channel,symbol,ts,received,body FROM journal ORDER BY seq DESC LIMIT ?`, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	items := []any{}
	for rows.Next() {
		var sequence, stamp, received int64
		var channel, symbol, body string
		if err := rows.Scan(&sequence, &channel, &symbol, &stamp, &received, &body); err != nil {
			return err
		}
		var value any
		if json.Unmarshal([]byte(body), &value) == nil {
			items = append(items, map[string]any{"seq": sequence, "channel": channel, "symbol": symbol, "ts": stamp, "received": received, "body": value})
		}
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "journal", "items": items})
}

func agentSamples(tx *sql.Tx, symbol string, limit int) error {
	rows, err := tx.Query(`SELECT resource,symbol,received,body FROM samples
		WHERE symbol=? OR symbol='' ORDER BY resource`, symbol)
	if err != nil {
		return err
	}
	defer rows.Close()
	items := []any{}
	for rows.Next() {
		var name, id, body string
		var received int64
		if err := rows.Scan(&name, &id, &received, &body); err != nil {
			return err
		}
		var values []json.RawMessage
		if json.Unmarshal([]byte(body), &values) != nil {
			continue
		}
		if len(values) > limit {
			values = values[:limit]
		}
		items = append(items, map[string]any{"resource": name, "symbol": id, "received": received, "rows": values})
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "samples", "items": items})
}

func agentBuzz(tx *sql.Tx, symbol string, limit int) error {
	items, err := sentiment.Latest(tx, time.Now(), symbol)
	if err != nil {
		return err
	}
	if len(items) > limit {
		items = items[:limit]
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "buzz", "items": items})
}

func agentDoctor(tx *sql.Tx) error {
	rows, err := tx.Query(`SELECT name,status,ts FROM feed ORDER BY name`)
	if err != nil {
		return err
	}
	defer rows.Close()
	items := []any{}
	for rows.Next() {
		var name, status string
		var stamp int64
		if err := rows.Scan(&name, &status, &stamp); err != nil {
			return err
		}
		items = append(items, map[string]any{"name": name, "status": status, "ts": stamp})
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "doctor", "feeds": items})
}

func marketValue(tx *sql.Tx, symbol, name string) any {
	value, ok := rules.NewMarket(tx, time.Now().UnixMilli(), nil).Resolver(symbol)(rules.Input{Name: name})
	if !ok {
		return nil
	}
	return value
}
