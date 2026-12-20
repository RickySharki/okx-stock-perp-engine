package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

var getResources = map[string]bool{
	"public/time":                                            false,
	"public/instruments":                                     false,
	"public/mark-price":                                      false,
	"public/open-interest":                                   false,
	"public/price-limit":                                     false,
	"public/position-tiers":                                  false,
	"public/corporate-actions":                               false,
	"public/funding-rate":                                    false,
	"public/funding-rate-history":                            false,
	"public/premium-history":                                 false,
	"public/economic-calendar":                               false,
	"market/tickers":                                         false,
	"market/ticker":                                          false,
	"market/books":                                           false,
	"market/trades":                                          false,
	"market/index-tickers":                                   false,
	"market/index-components":                                false,
	"market/candles":                                         false,
	"market/history-candles":                                 false,
	"market/mark-price-candles":                              false,
	"market/index-candles":                                   false,
	"rubik/stat/trading-data/support-coin":                   false,
	"rubik/stat/taker-volume-contract":                       false,
	"rubik/stat/contracts/long-short-account-ratio":          false,
	"rubik/stat/contracts/open-interest-volume":              false,
	"rubik/stat/contracts/open-interest-history":             false,
	"rubik/stat/contracts/long-short-account-ratio-contract": false,
	"rubik/stat/contracts/long-short-account-ratio-contract-top-trader":  false,
	"rubik/stat/contracts/long-short-position-ratio-contract-top-trader": false,
}

func parameters(resource, symbol string) url.Values {
	base := strings.TrimSuffix(symbol, "-USDT-SWAP")
	swap := url.Values{"instType": {"SWAP"}}
	inst := url.Values{"instId": {symbol}}
	switch resource {
	case "public/time", "public/instruments", "public/economic-calendar", "rubik/stat/trading-data/support-coin":
		return swap
	case "market/tickers":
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
	case "rubik/stat/contracts/long-short-account-ratio", "rubik/stat/contracts/open-interest-volume", "rubik/stat/taker-volume-contract":
		inst = url.Values{"ccy": {base}}
	}
	if strings.HasPrefix(resource, "rubik/") {
		inst.Set("period", "5m")
	}
	if strings.HasSuffix(resource, "candles") {
		inst.Set("bar", "5m")
		inst.Set("limit", "100")
	}
	if len(inst) > 0 && inst.Get("instId") == "" {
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
	for _, resource := range []string{"public/economic-calendar", "public/corporate-actions"} {
		if err := api.sample(ctx, resource, ""); err != nil && ctx.Err() == nil {
			continue
		}
	}
	for _, resource := range []string{"market/books", "rubik/stat/contracts/open-interest-history", "rubik/stat/taker-volume-contract", "market/index-candles", "market/mark-price-candles", "rubik/stat/contracts/long-short-account-ratio-contract", "rubik/stat/contracts/long-short-account-ratio-contract-top-trader", "rubik/stat/contracts/long-short-position-ratio-contract-top-trader", "public/funding-rate-history", "public/premium-history", "public/corporate-actions"} {
		for _, symbol := range symbols {
			if !pause(ctx, 150*time.Millisecond) {
				return
			}
			_ = api.sample(ctx, resource, symbol)
		}
	}
}

func Samples(tx *sql.Tx, symbol, resource string, limit int) error {
	if resource != "" && !getResources[resource] {
		return errors.New("unsupported public resource")
	}
	rows, err := tx.Query(`SELECT resource,symbol,received,body FROM samples
		WHERE (symbol=? OR symbol='') AND (?='' OR resource=?) ORDER BY resource`, symbol, resource, resource)
	if err != nil {
		return err
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var name, id, body string
		var received int64
		if err := rows.Scan(&name, &id, &received, &body); err != nil {
			return err
		}
		found = true
		var values []json.RawMessage
		if err := json.Unmarshal([]byte(body), &values); err != nil {
			return err
		}
		fmt.Printf("%s %s received=%s rows=%d\n", id, name, clock(received), len(values))
		if resource != "" {
			for _, value := range values[:min(limit, len(values))] {
				fmt.Println(string(value))
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !found {
		return errors.New("no cached sample")
	}
	return nil
}
