package contextfeed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const schema = `
CREATE TABLE IF NOT EXISTS context_spot(ticker TEXT PRIMARY KEY,source TEXT,ts INTEGER,price REAL,previous REAL);
CREATE TABLE IF NOT EXISTS context_candidate(ticker TEXT,source TEXT,ts INTEGER,price REAL,PRIMARY KEY(ticker,source));
CREATE TABLE IF NOT EXISTS context_news(id TEXT PRIMARY KEY,source TEXT,ts INTEGER,title TEXT,url TEXT);
CREATE INDEX IF NOT EXISTS context_recent ON context_news(ts DESC);
CREATE TABLE IF NOT EXISTS context_health(source TEXT PRIMARY KEY,checked INTEGER,status TEXT);`

type source struct {
	name, address string
	interval      time.Duration
	parse         func([]byte) (batch, error)
}

type batch struct {
	quotes []quote
	items  []Article
}

func Init(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, schema)
	return err
}

func SaveNews(ctx context.Context, db *sql.DB, name, status string, items []Article, now time.Time) error {
	var data batch
	for _, item := range items {
		data.add(item.Unix, item.Title, item.URL)
		if len(data.items) >= 50 {
			break
		}
	}
	return save(ctx, db, name, data, status, now)
}

func Run(ctx context.Context, db *sql.DB, httpClient *http.Client) {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	for {
		if err := Init(ctx, db); err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		log.Print("contextfeed: schema unavailable")
		if !wait(ctx, 10*time.Second) {
			return
		}
	}
	var workers sync.WaitGroup
	if transport, ok := httpClient.Transport.(*http.Transport); ok || httpClient.Transport == nil {
		workers.Go(func() { stream(ctx, db, transport) })
	}
	for index, feed := range append(spotSources(), newsSources()...) {
		workers.Go(func() {
			if !wait(ctx, time.Duration(index)*time.Second) {
				return
			}
			delay := feed.interval
			for ctx.Err() == nil {
				if strings.HasPrefix(feed.name, "spot/") && !session(time.Now()) {
					if !wait(ctx, 15*time.Second) {
						return
					}
					continue
				}
				data, status, retry := feed.fetch(ctx, httpClient)
				if err := save(ctx, db, feed.name, data, status, time.Now()); err != nil && ctx.Err() == nil {
					log.Printf("contextfeed: %s cache write failed", feed.name)
				}
				if status == "ok" {
					delay = feed.interval
				} else {
					delay = min(delay*2, 10*time.Minute)
				}
				if !wait(ctx, max(delay, retry)) {
					return
				}
			}
		})
	}
	workers.Wait()
}

func wait(ctx context.Context, delay time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return true
	}
}

func (feed source) fetch(ctx context.Context, client *http.Client) (batch, string, time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, feed.address, nil)
	if err != nil {
		return batch{}, "invalid request", 0
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 trade-for-free/0.2")
	resp, err := client.Do(req)
	if err != nil {
		return batch{}, "network error", 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		value := resp.Header.Get("Retry-After")
		var delay time.Duration
		if seconds, err := strconv.Atoi(value); err == nil {
			delay = time.Duration(min(max(seconds, 0), 86400)) * time.Second
		} else if until, err := http.ParseTime(value); err == nil {
			delay = time.Until(until)
		}
		if resp.StatusCode == 429 {
			delay = max(delay, time.Minute)
		}
		return batch{}, fmt.Sprintf("HTTP %d", resp.StatusCode), delay
	}
	const size = 4 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, size+1))
	if err != nil || len(body) > size {
		return batch{}, "invalid body", 0
	}
	data, err := feed.parse(body)
	if err != nil {
		return batch{}, "invalid payload", 0
	}
	return data, "ok", 0
}

func save(ctx context.Context, db *sql.DB, name string, data batch, status string, now time.Time) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT OR REPLACE INTO context_health VALUES(?,?,?)`, name, now.Unix(), status); err != nil {
		return err
	}
	for _, item := range data.quotes {
		if !validQuote(item, now) {
			continue
		}
		if item.previous > 0 {
			if _, err = tx.ExecContext(ctx, `UPDATE context_spot SET previous=? WHERE ticker=? AND source='spot/yahoo_ws'
				AND ts>=? AND ts-?<=75`, item.previous, item.ticker, item.ts, item.ts); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO context_candidate VALUES(?,?,?,?) ON CONFLICT(ticker,source)
			DO UPDATE SET ts=excluded.ts, price=excluded.price WHERE excluded.ts>=context_candidate.ts`, item.ticker, name, item.ts, item.price); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO context_spot VALUES(?,?,?,?,?) ON CONFLICT(ticker) DO UPDATE SET
			source=excluded.source,ts=excluded.ts,price=excluded.price,previous=CASE
				WHEN excluded.previous>0 THEN excluded.previous
				WHEN excluded.ts-context_spot.ts<=300 THEN context_spot.previous ELSE 0 END
			WHERE (excluded.ts>context_spot.ts OR (excluded.ts=context_spot.ts AND context_spot.source!='spot/yahoo_ws'))
				AND (excluded.ts-context_spot.ts>300
				OR abs(excluded.price-context_spot.price)<=context_spot.price*0.15
				OR EXISTS(SELECT 1 FROM context_candidate other WHERE other.ticker=excluded.ticker
					AND other.source!=excluded.source AND abs(other.ts-excluded.ts)<=60
					AND abs(other.price-excluded.price)<=excluded.price*0.01))`, item.ticker, name, item.ts, item.price, item.previous)
		if err != nil {
			return err
		}
	}
	for _, item := range data.items {
		if item.Unix > now.Unix()+2 || item.Unix <= 0 || item.Title == "" || len(item.URL) > 2048 {
			continue
		}
		key := item.URL
		if key == "" {
			key = name + " " + item.Title
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO context_news VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
			ts=excluded.ts,title=excluded.title WHERE excluded.ts>context_news.ts AND excluded.source=context_news.source`,
			key, name, item.Unix, item.Title, item.URL)
		if err != nil {
			return err
		}
	}
	if len(data.items) > 0 {
		if _, err = tx.ExecContext(ctx, `DELETE FROM context_news WHERE rowid IN (SELECT rowid FROM context_news ORDER BY ts DESC LIMIT -1 OFFSET 500)`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func Show(tx *sql.Tx, command string, limit int) error {
	now := time.Now()
	switch command {
	case "scan", "spot":
		return showMarket(tx, command, now)
	case "news":
		if limit <= 0 {
			limit = 20
		}
		rows, err := tx.Query(`SELECT source,ts,title,url FROM context_news ORDER BY ts DESC LIMIT ?`, min(limit, 500))
		if err != nil {
			return err
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			var name, title, link string
			var stamp int64
			if err = rows.Scan(&name, &stamp, &title, &link); err != nil {
				return err
			}
			fmt.Printf("%s  %s  %s  %s\n", time.Unix(stamp, 0).UTC().Format(time.RFC3339), name, title, link)
			count++
		}
		if err = rows.Err(); err != nil {
			return err
		}
		if count == 0 {
			fmt.Println("暂无新闻")
		}
		return health(tx, false, now)
	default:
		return errors.New("unknown contextfeed command")
	}
}

func health(tx *sql.Tx, spot bool, now time.Time) error {
	rows, err := tx.Query(`SELECT source,checked,status FROM context_health ORDER BY source`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name, status string
		var stamp int64
		if err = rows.Scan(&name, &stamp, &status); err != nil {
			return err
		}
		if strings.HasPrefix(name, "spot/") != spot {
			continue
		}
		if spot && !session(now) {
			continue
		}
		age := now.Unix() - stamp
		if status != "ok" || (spot && age > 75) || age > 600 {
			fmt.Printf("%s  上次检查 %ds 前  %s\n", name, age, status)
		}
	}
	return rows.Err()
}
