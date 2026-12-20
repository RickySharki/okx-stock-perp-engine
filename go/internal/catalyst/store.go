package catalyst

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"time"

	"trade/shadow/internal/contextfeed"
)

const schema = `
CREATE TABLE IF NOT EXISTS catalyst_events(
 event_key TEXT NOT NULL,symbol TEXT NOT NULL,source TEXT NOT NULL,title TEXT NOT NULL,url TEXT,
 source_ts_ms INTEGER,publish_ts_ms INTEGER NOT NULL,received_ts_ms INTEGER NOT NULL,eqn_no INTEGER,
 prepriced INTEGER,impulse INTEGER,exhaustion INTEGER,status TEXT NOT NULL,
 checkpoint INTEGER NOT NULL DEFAULT 0,baseline TEXT,s3 TEXT,s8 TEXT,s15 TEXT,
 PRIMARY KEY(event_key,symbol));
CREATE UNIQUE INDEX IF NOT EXISTS catalyst_eqn ON catalyst_events(eqn_no,symbol) WHERE eqn_no IS NOT NULL;
CREATE INDEX IF NOT EXISTS catalyst_recent ON catalyst_events(publish_ts_ms DESC,received_ts_ms DESC);
CREATE INDEX IF NOT EXISTS catalyst_symbol ON catalyst_events(symbol,publish_ts_ms DESC,received_ts_ms DESC);
UPDATE catalyst_events SET status='UNCERTAIN',impulse=NULL,exhaustion=NULL
 WHERE checkpoint<15 AND status NOT IN ('STALE','UNCERTAIN');`

func (engine *Engine) load(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT symbol,json_extract(body,'$.CtVal')*json_extract(body,'$.CtMult')
		FROM stock_specs WHERE json_extract(body,'$.InstCategory')='3'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	specs := map[string]float64{}
	for rows.Next() {
		var symbol string
		var multiplier float64
		if err = rows.Scan(&symbol, &multiplier); err != nil {
			return err
		}
		if multiplier > 0 {
			specs[symbol] = multiplier
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(specs) == 0 {
		return errors.New("no stock contracts")
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	engine.specs = specs
	return nil
}

type job struct {
	key, symbol string
	start       int64
	base        baseline
	step        int
}

func (engine *Engine) save(ctx context.Context, db *sql.DB, name string, items []story, received time.Time) error {
	engine.mu.Lock()
	specs := engine.specs
	engine.mu.Unlock()
	now := received.UnixMilli()
	var articles []contextfeed.Article
	for _, item := range items {
		if item.key == "" || item.title == "" || item.published <= 0 || item.published > now+2000 || len(item.link) > 2048 {
			continue
		}
		mapped := false
		for _, ticker := range item.tickers {
			symbol := ticker + "-USDT-SWAP"
			if specs[symbol] <= 0 {
				continue
			}
			mapped = true
			pending := job{key: item.key, symbol: symbol, start: now}
			stale := now-cmp.Or(item.sourceMS, item.published) > 180000
			status := "STALE"
			var detail any
			if !stale {
				pending.base = engine.before(symbol, now)
				status = "UNCERTAIN"
				if pending.base.Prepriced != nil && *pending.base.Prepriced >= 60 {
					status = "PREPRICED"
				}
				raw, err := json.Marshal(pending.base)
				if err != nil {
					return err
				}
				detail = string(raw)
			}
			result, err := db.ExecContext(ctx, `INSERT INTO catalyst_events
				(event_key,symbol,source,title,url,source_ts_ms,publish_ts_ms,received_ts_ms,eqn_no,prepriced,status,baseline)
				VALUES(?,?,?,?,?,NULLIF(?,0),?,?,NULLIF(?,0),?,?,?) ON CONFLICT DO NOTHING`,
				item.key, symbol, name, item.title, item.link, item.sourceMS, item.published, now, item.number, pending.base.Prepriced, status, detail)
			if err != nil {
				return err
			}
			count, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if count == 0 && item.number > 0 && item.sourceMS > 0 {
				_, err = db.ExecContext(ctx, `UPDATE catalyst_events SET source_ts_ms=COALESCE(source_ts_ms,?),eqn_no=COALESCE(eqn_no,?)
					WHERE symbol=? AND (event_key=? OR eqn_no=?) AND (source_ts_ms IS NULL OR eqn_no IS NULL)`,
					item.sourceMS, item.number, symbol, item.key, item.number)
				if err != nil {
					return err
				}
			}
			if count == 0 || stale {
				continue
			}
			select {
			case engine.pending <- pending:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if mapped || name != "EQN_WS" {
			articles = append(articles, contextfeed.Article{Unix: item.published / 1000, Title: item.title, URL: item.link})
		}
	}
	return contextfeed.SaveNews(ctx, db, name, "ok", articles, received)
}

var seconds = []int{3, 8, 15}
var columns = []string{"s3", "s8", "s15"}

func (engine *Engine) update(ctx context.Context, db *sql.DB, pending job) error {
	at := seconds[pending.step]
	after := engine.after(pending.symbol, pending.start, pending.start+int64(at)*1000, pending.base)
	raw, err := json.Marshal(after)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `UPDATE catalyst_events SET checkpoint=?,status=?,impulse=?,exhaustion=?,`+columns[pending.step]+`=?
		WHERE event_key=? AND symbol=? AND checkpoint<?`, at, after.Status, after.Impulse, after.Exhaustion, string(raw), pending.key, pending.symbol, at)
	return err
}

func (engine *Engine) checkpoints(ctx context.Context, db *sql.DB) {
	var queue []job
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case pending := <-engine.pending:
			queue = append(queue, pending)
		case now := <-ticker.C:
			remaining := queue[:0]
			for _, pending := range queue {
				due := pending.start + int64(seconds[pending.step])*1000
				if now.UnixMilli() >= due {
					if err := engine.update(ctx, db, pending); err != nil {
						if ctx.Err() != nil {
							return
						}
						log.Print("catalyst: checkpoint write failed")
						if now.UnixMilli() < due+2000 {
							remaining = append(remaining, pending)
							continue
						}
					}
					pending.step++
				}
				if pending.step < len(seconds) {
					remaining = append(remaining, pending)
				}
			}
			queue = remaining
		}
	}
}
