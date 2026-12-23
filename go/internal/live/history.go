package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"
)

var historyPace = time.NewTicker(110 * time.Millisecond)

type histories map[string]*series

func (api *client) warm(ctx context.Context, history histories, symbols []string) error {
	for _, symbol := range symbols {
		for interval := range Bars {
			rows, err := api.get(ctx, "market/candles", url.Values{
				"instId": {symbol},
				"bar":    {interval},
				"limit":  {"300"},
			})
			if err != nil {
				return err
			}
			if len(rows) == 0 {
				return errors.New("empty candle history")
			}
			window := &series{}
			if err := window.save(api.db, symbol, interval, rows); err != nil {
				return err
			}
			history[symbol+interval] = window
		}
	}
	return nil
}

func (api *client) historyAnchor(ctx context.Context, symbol, interval string, step int64) (int64, error) {
	var first, last, count int64
	err := api.db.QueryRowContext(ctx, `SELECT coalesce(min(ts),0),coalesce(max(ts),0),count(*)
		FROM candles WHERE symbol=? AND bar=?`, symbol, interval).Scan(&first, &last, &count)
	if err != nil || count == 0 {
		return 0, err
	}
	if last-first != (count-1)*step {
		var anchor int64
		err := api.db.QueryRowContext(ctx, `SELECT older.ts - CASE WHEN json_extract(older.body,'$.Closed') THEN 0 ELSE ? END FROM candles older
			WHERE symbol=? AND bar=? AND ts<? AND NOT EXISTS (
				SELECT 1 FROM candles newer WHERE newer.symbol=older.symbol
				AND newer.bar=older.bar AND newer.ts=older.ts+?)
			ORDER BY ts LIMIT 1`, step, symbol, interval, last, step).Scan(&anchor)
		if err == nil {
			return anchor, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return 0, err
		}
	}
	var closed bool
	err = api.db.QueryRowContext(ctx, `SELECT json_extract(body,'$.Closed') FROM candles
		WHERE symbol=? AND bar=? AND ts=?`, symbol, interval, last).Scan(&closed)
	if !closed {
		last -= step
	}
	return last, err
}

func (api *client) historyRows(ctx context.Context, symbol, interval string, limit int) ([]json.RawMessage, error) {
	step := Bars[interval] * 60000
	if step == 0 || limit <= 0 {
		return nil, errors.New("invalid candle interval or limit")
	}
	anchor, err := api.historyAnchor(ctx, symbol, interval, step)
	if err != nil {
		return nil, err
	}
	query := url.Values{"instId": {symbol}, "bar": {interval}}
	var result []json.RawMessage
	var cursor int64
	for {
		resource := "market/candles"
		need := limit - len(result)
		if cursor > 0 {
			resource = "market/history-candles"
			query.Set("after", strconv.FormatInt(cursor, 10))
			if anchor > 0 && cursor > anchor {
				need = max(need, int((cursor-anchor)/step)-1)
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-historyPace.C:
			}
		}
		query.Set("limit", strconv.Itoa(min(need, 300)))
		page, err := api.get(ctx, resource, query)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			if cursor == 0 {
				return nil, errors.New("empty candle history")
			}
			if anchor > 0 && cursor-anchor > step {
				return nil, fmt.Errorf("%w between local %d and remote %d", errGap, anchor, cursor)
			}
			return result, nil
		}
		start := cursor
		for _, raw := range page {
			bar, err := parseBar(raw)
			if err != nil {
				return nil, err
			}
			if cursor != 0 && bar.TS == cursor {
				continue
			}
			if cursor != 0 && (cursor-bar.TS != step || !bar.Closed) {
				if cursor != start {
					break
				}
				return nil, fmt.Errorf("%w before %d, got %d closed=%t", errGap, cursor, bar.TS, bar.Closed)
			}
			result = append(result, raw)
			cursor = bar.TS
			if len(result) >= limit && (anchor == 0 || cursor-anchor <= step) {
				return result, nil
			}
		}
		if cursor == start {
			return nil, fmt.Errorf("%w: stalled cursor %d", errGap, cursor)
		}
	}
}

func Sync(ctx context.Context, db *sql.DB, path, symbol, bar string, limit int) error {
	if limit <= 0 || bar != "all" && Bars[bar] == 0 {
		return errors.New("invalid candle interval or limit")
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS candles(
		symbol TEXT,bar TEXT,ts INTEGER,received INTEGER,body TEXT,
		PRIMARY KEY(symbol,bar,ts))`); err != nil {
		return err
	}
	api, err := newClient(db, path)
	if err != nil {
		return err
	}
	defer api.http.CloseIdleConnections()
	return api.syncHistory(ctx, symbol, bar, limit)
}

func (api *client) syncHistory(ctx context.Context, symbol, bar string, limit int) error {
	symbols, err := api.stockSwaps(ctx)
	if err != nil {
		return err
	}
	if !symbols[symbol] {
		return fmt.Errorf("%s 不在 OKX 当前股票类 USDT 永续名单内", symbol)
	}
	intervals := []string{bar}
	if bar == "all" {
		intervals = []string{"1m", "5m", "15m", "1H", "4H", "1D"}
	}
	result := []map[string]any{}
	for _, interval := range intervals {
		started := time.Now().UnixMilli()
		rows, err := api.historyRows(ctx, symbol, interval, limit)
		if err != nil {
			return fmt.Errorf("%s %s: %w", symbol, interval, err)
		}
		var window series
		if err := window.saveAt(api.db, symbol, interval, rows, started); err != nil {
			return fmt.Errorf("%s %s: %w", symbol, interval, err)
		}
		last := window.current.last
		closed := len(rows)
		if !last.Closed {
			closed--
		}
		result = append(result, map[string]any{"symbol": symbol, "bar": interval, "rows": len(rows), "closed": closed, "open": len(rows) - closed, "lastTs": last.TS, "continuous": true})
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "sync", "items": result})
}
