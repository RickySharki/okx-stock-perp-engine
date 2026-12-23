package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/url"
	"os"
	"strings"
	"time"
)

var getResources = map[string]struct{}{
	"public/time": {}, "public/instruments": {}, "public/mark-price": {}, "public/open-interest": {},
	"public/price-limit": {}, "public/position-tiers": {}, "public/corporate-actions": {},
	"public/funding-rate": {}, "public/funding-rate-history": {}, "public/premium-history": {},
	"market/tickers": {}, "market/ticker": {}, "market/books": {}, "market/trades": {},
	"market/index-tickers": {}, "market/index-components": {}, "market/candles": {},
	"market/history-candles": {}, "market/mark-price-candles": {}, "market/index-candles": {},
	"rubik/stat/trading-data/support-coin": {}, "rubik/stat/taker-volume-contract": {},
	"rubik/stat/contracts/long-short-account-ratio": {}, "rubik/stat/contracts/open-interest-volume": {},
	"rubik/stat/contracts/open-interest-history": {}, "rubik/stat/contracts/long-short-account-ratio-contract": {},
	"rubik/stat/contracts/long-short-account-ratio-contract-top-trader":  {},
	"rubik/stat/contracts/long-short-position-ratio-contract-top-trader": {},
}

func parameters(resource, symbol string) url.Values {
	base := strings.TrimSuffix(symbol, "-USDT-SWAP")
	swap := url.Values{"instType": {"SWAP"}}
	inst := url.Values{"instId": {symbol}}
	switch resource {
	case "public/time", "rubik/stat/trading-data/support-coin":
		return nil
	case "public/instruments", "market/tickers":
		return swap
	case "market/index-tickers", "market/index-candles":
		inst.Set("instId", base+"-USD")
	case "market/index-components":
		return url.Values{"index": {base + "-USD"}}
	case "market/books":
		inst.Set("sz", "20")
	case "public/position-tiers":
		swap.Set("instFamily", base+"-USDT")
	case "public/open-interest", "public/mark-price":
		inst.Set("instType", "SWAP")
	case "rubik/stat/contracts/long-short-account-ratio", "rubik/stat/contracts/open-interest-volume":
		inst = url.Values{"ccy": {base}}
	}
	if strings.HasPrefix(resource, "rubik/") {
		inst.Set("period", "5m")
	}
	if strings.HasSuffix(resource, "candles") {
		inst.Set("bar", "5m")
		inst.Set("limit", "100")
	}
	if len(inst) > 0 && inst.Has("instId") && inst.Get("instId") == "" {
		return swap
	}
	return inst
}

const sampleSchema = `
CREATE TABLE IF NOT EXISTS active(symbol TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS samples(resource TEXT,symbol TEXT,received INTEGER,body TEXT,PRIMARY KEY(resource,symbol));
CREATE TABLE IF NOT EXISTS checkpoints(channel TEXT PRIMARY KEY,cursor TEXT,received INTEGER);
CREATE INDEX IF NOT EXISTS journal_channel ON journal(channel,seq);`

func (api *client) sample(ctx context.Context, resource, symbol string) error {
	rows, err := api.get(ctx, resource, parameters(resource, symbol))
	if err != nil {
		return err
	}
	body, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	_, err = api.db.ExecContext(ctx, "INSERT OR REPLACE INTO samples VALUES(?,?,?,?)", resource, symbol, time.Now().UnixMilli(), string(body))
	return err
}

func (api *client) enrich(ctx context.Context, symbols []string) {
	for _, resource := range []string{"market/books", "rubik/stat/contracts/open-interest-history", "rubik/stat/taker-volume-contract", "market/index-candles", "market/mark-price-candles", "rubik/stat/contracts/long-short-account-ratio-contract", "rubik/stat/contracts/long-short-account-ratio-contract-top-trader", "rubik/stat/contracts/long-short-position-ratio-contract-top-trader", "public/funding-rate-history", "public/premium-history", "public/corporate-actions"} {
		delay := 150 * time.Millisecond
		if resource == "public/corporate-actions" {
			delay = 2100 * time.Millisecond
		}
		failures := 0
		for _, symbol := range symbols {
			if !pause(ctx, delay) {
				return
			}
			if err := api.sample(ctx, resource, symbol); err != nil && ctx.Err() == nil {
				failures++
			}
		}
		if failures > 0 {
			log.Printf("%s: %d sample requests failed", resource, failures)
		}
	}
}

func Samples(tx *sql.Tx, symbol, resource string, limit int) error {
	if _, allowed := getResources[resource]; resource != "" && !allowed {
		return errors.New("unsupported public resource")
	}
	rows, err := tx.Query(`SELECT resource,symbol,received,body FROM samples
		WHERE (symbol=? OR symbol='') AND (?='' OR resource=?) ORDER BY resource`, symbol, resource, resource)
	if err != nil {
		return err
	}
	defer rows.Close()
	items := []map[string]any{}
	for rows.Next() {
		var name, id, body string
		var received int64
		if err := rows.Scan(&name, &id, &received, &body); err != nil {
			return err
		}
		var values []json.RawMessage
		if err := json.Unmarshal([]byte(body), &values); err != nil {
			return err
		}
		items = append(items, map[string]any{"symbol": id, "resource": name, "received": received, "rows": len(values), "data": values[:min(limit, len(values))]})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "samples", "items": items})
}
