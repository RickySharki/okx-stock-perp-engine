package live

import (
	"context"
	"database/sql"
	"log"
	"math"
	"strconv"
	"time"
)

const broadSchema = `
CREATE TABLE IF NOT EXISTS broad(
 symbol TEXT PRIMARY KEY,last REAL,change REAL,bid REAL,ask REAL,turnover REAL,ts INTEGER,received INTEGER);
CREATE TABLE IF NOT EXISTS broad_history(symbol TEXT,ts INTEGER,price REAL,PRIMARY KEY(symbol,ts)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS broad_window ON broad_history(ts);
`

const broadQuery = `
WITH clock AS (SELECT CAST(unixepoch('subsec')*1000 AS INTEGER) AS now)
SELECT u.symbol,coalesce(b.last,u.last) AS last,coalesce(b.turnover,u.turnover) AS turnover,
 coalesce(b.ts,u.ts) AS ts,coalesce(b.received,u.received) AS received,
 exists(SELECT 1 FROM active a WHERE a.symbol=u.symbol) AS active,
 b.change,b.bid,b.ask,
 CASE WHEN b.ts>=now-30000 AND b.received>=now-30000 AND EXISTS(
   SELECT 1 FROM feed WHERE name='broad' AND status='ready' AND ts BETWEEN now-30000 AND now+1000) THEN 1 ELSE 0 END AS realtime
FROM universe u CROSS JOIN clock LEFT JOIN broad b ON b.symbol=u.symbol
 AND b.ts>=coalesce(u.ts,0) AND b.ts<=now+1000 AND b.received<=now+1000
ORDER BY realtime DESC,turnover DESC,u.symbol`

// Compare two observed prices. Missing endpoints stay NULL, including warm-up.
const moversQuery = `SELECT q.*,
 (SELECT 100*(q.last/h.price-1) FROM broad_history h WHERE h.symbol=q.symbol AND h.ts BETWEEN q.ts-64000 AND q.ts-56000 AND q.realtime=1 ORDER BY h.ts DESC LIMIT 1) AS m1,
 (SELECT 100*(q.last/h.price-1) FROM broad_history h WHERE h.symbol=q.symbol AND h.ts BETWEEN q.ts-304000 AND q.ts-296000 AND q.realtime=1 ORDER BY h.ts DESC LIMIT 1) AS m5
 FROM (` + broadQuery + `) q ORDER BY q.realtime DESC,q.turnover DESC,q.symbol`

type broadTick struct {
	InstId, Last, Open24h, BidPx, AskPx, VolCcy24h, Ts string
}

type broadQuote struct {
	stockQuote
	change   sql.NullFloat64
	bid, ask float64
	received int64
}

func broadPrice(text string) float64 {
	value := number(text)
	if value > 0 && !math.IsInf(value, 0) {
		return value
	}
	return 0
}

func (tick broadTick) quote(received int64) (broadQuote, bool) {
	last, stamp := broadPrice(tick.Last), millis(tick.Ts)
	volume, err := strconv.ParseFloat(tick.VolCcy24h, 64)
	turnover := last * volume
	if last == 0 || stamp <= 0 || stamp > received+1000 || err != nil ||
		turnover < 0 || math.IsNaN(turnover) || math.IsInf(turnover, 0) {
		return broadQuote{}, false
	}
	quote := broadQuote{
		stockQuote: stockQuote{last, turnover, stamp},
		bid:        broadPrice(tick.BidPx), ask: broadPrice(tick.AskPx), received: received,
	}
	if open := broadPrice(tick.Open24h); open > 0 {
		change := (last/open - 1) * 100
		quote.change = sql.NullFloat64{Float64: change, Valid: !math.IsInf(change, 0)}
	}
	return quote, true
}

func (api *client) broadSymbols(ctx context.Context) (map[string]bool, error) {
	rows, err := api.db.QueryContext(ctx, `SELECT symbol FROM universe WHERE symbol LIKE '%-USDT-SWAP' AND length(symbol)<=128`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	symbols := make(map[string]bool)
	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			return nil, err
		}
		symbols[symbol] = true
	}
	return symbols, rows.Err()
}

func (api *client) flushBroad(ctx context.Context, pending map[string]broadQuote, status string, prune bool) error {
	tx, err := api.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT OR REPLACE INTO feed VALUES('broad',?,?)`, status, time.Now().UnixMilli()); err != nil {
		return err
	}
	if prune {
		if _, err := tx.Exec(`DELETE FROM broad WHERE symbol NOT IN (SELECT symbol FROM universe)`); err != nil {
			return err
		}
	}
	if len(pending) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO broad SELECT ?,?,?,NULLIF(?,0),NULLIF(?,0),?,?,?
			WHERE EXISTS(SELECT 1 FROM universe WHERE symbol=?)
			ON CONFLICT(symbol) DO UPDATE SET last=excluded.last,change=excluded.change,
			bid=excluded.bid,ask=excluded.ask,turnover=excluded.turnover,ts=excluded.ts,received=excluded.received
			WHERE excluded.ts>=broad.ts`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for symbol, quote := range pending {
			if _, err := stmt.Exec(symbol, quote.last, quote.change, quote.bid, quote.ask,
				quote.turnover, quote.ts, quote.received, symbol); err != nil {
				return err
			}
		}
	}
	if status == "ready" {
		now := time.Now().UnixMilli()
		var last int64
		if err = tx.QueryRow(`SELECT coalesce(max(ts),0) FROM broad_history`).Scan(&last); err != nil {
			return err
		}
		if now-last >= 4800 || last > now+1000 {
			if _, err = tx.Exec(`DELETE FROM broad_history WHERE ts<? OR ts>?`, now-960000, now+1000); err != nil {
				return err
			}
			if _, err = tx.Exec(`INSERT OR IGNORE INTO broad_history SELECT symbol,ts,last FROM broad WHERE ts BETWEEN ? AND ? AND last>0`, now-3000, now+1000); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (api *client) broadLoop(ctx context.Context) {
	if !pause(ctx, 3500*time.Millisecond) {
		return
	}
	delay := 2 * time.Second
	for ctx.Err() == nil {
		symbols, err := api.broadSymbols(ctx)
		if err == nil && len(symbols) == 0 {
			err = api.flushBroad(ctx, nil, "waiting", true)
			if err == nil {
				if !pause(ctx, 3*time.Second) {
					return
				}
				continue
			}
		}
		start := time.Now()
		if err == nil {
			err = api.broadConnect(ctx, symbols)
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("broad retry: %v", err)
		if err := api.status("broad", "offline"); err != nil {
			log.Print(err)
		}
		if time.Since(start) > time.Minute {
			delay = 2 * time.Second
		}
		if !pause(ctx, delay) {
			return
		}
		delay = min(delay*2, 30*time.Second)
	}
}
