package sentiment

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

const schema = `
CREATE TABLE IF NOT EXISTS sentiment_snapshots(
 source TEXT NOT NULL,received INTEGER NOT NULL,symbol TEXT,
 rank INTEGER,mentions INTEGER,mentions_24h_ago INTEGER,upvotes INTEGER,
 mention_delta INTEGER GENERATED ALWAYS AS (mentions-mentions_24h_ago) VIRTUAL,
 no_of_comments INTEGER,sentiment TEXT,sentiment_score REAL,
 PRIMARY KEY(source,received,symbol));
CREATE TABLE IF NOT EXISTS catalyst_items(
 symbol TEXT NOT NULL,story_id TEXT NOT NULL,title TEXT NOT NULL,created INTEGER NOT NULL,
 points INTEGER NOT NULL,comments INTEGER NOT NULL,received INTEGER NOT NULL,
 PRIMARY KEY(symbol,story_id));
CREATE INDEX IF NOT EXISTS catalyst_window ON catalyst_items(symbol,received,created);`

func save(ctx context.Context, db *sql.DB, source string, now time.Time, data batch) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.Query(`SELECT symbol FROM universe`)
	if err != nil {
		return err
	}
	var symbols []string
	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			rows.Close()
			return err
		}
		symbols = append(symbols, symbol)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(symbols) == 0 {
		return errors.New("waiting for stock universe")
	}
	insert, err := tx.Prepare(`INSERT INTO sentiment_snapshots
		(source,received,symbol,rank,mentions,mentions_24h_ago,upvotes,no_of_comments,sentiment,sentiment_score)
		VALUES(?,?,?,?,?,?,?,?,NULLIF(?,''),?)`)
	if err != nil {
		return err
	}
	defer insert.Close()
	stamp := now.UnixMilli()
	matched := false
	for _, symbol := range symbols {
		name, ok := strings.CutSuffix(symbol, "-USDT-SWAP")
		row, found := data.rows[name]
		if !ok || !found {
			continue
		}
		matched = true
		if _, err := insert.Exec(source, stamp, symbol, row.rank, row.mentions, row.previous, row.upvotes, row.comments, row.label, row.score); err != nil {
			return err
		}
		for _, item := range data.stories[name] {
			if _, err := tx.Exec(`INSERT OR REPLACE INTO catalyst_items
				(symbol,story_id,title,created,points,comments,received) VALUES(?,?,?,?,?,?,?)`,
				symbol, item.ID, item.Title, item.Created*1000, item.Points, item.Comments, stamp); err != nil {
				return err
			}
		}
	}
	if !matched {
		if _, err := tx.Exec(`INSERT INTO sentiment_snapshots(source,received) VALUES(?,?)`, source, stamp); err != nil {
			return err
		}
	}
	cutoff := now.Add(-7 * 24 * time.Hour).UnixMilli()
	if _, err := tx.Exec(`DELETE FROM sentiment_snapshots WHERE source=? AND received<?`, source, cutoff); err != nil {
		return err
	}
	if source == hn {
		if _, err := tx.Exec(`DELETE FROM catalyst_items WHERE created<?`, cutoff); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type Snapshot struct {
	Symbol                                                   string
	Rank, Mentions, Previous, Upvotes, Delta, Comments, Hits *int64
	Label                                                    string
	Score                                                    *float64
	HNStamp                                                  *int64
}

func (snapshot Snapshot) Value(name string) (float64, bool) {
	var count *int64
	switch name {
	case "buzz_mentions":
		count = snapshot.Mentions
	case "buzz_rank":
		count = snapshot.Rank
	case "hn_hits_6h":
		count = snapshot.Hits
	case "buzz_sentiment":
		if snapshot.Score != nil {
			return *snapshot.Score, true
		}
	case "buzz_delta_pct":
		if snapshot.Previous != nil && *snapshot.Previous > 0 && snapshot.Delta != nil {
			return 100 * float64(*snapshot.Delta) / float64(*snapshot.Previous), true
		}
	}
	if count == nil {
		return 0, false
	}
	return float64(*count), true
}

func Latest(tx *sql.Tx, now time.Time, symbol string) ([]Snapshot, error) {
	redditSince := now.Add(-2 * redditPeriod).UnixMilli()
	tradeSince := now.UnixMilli() + 1
	if zoneErr == nil {
		year, month, day := now.In(eastern).Date()
		tradeSince = max(redditSince, time.Date(year, month, day, 0, 0, 0, 0, eastern).UnixMilli())
	}
	query := `SELECT u.symbol,a.rank,a.mentions,a.mentions_24h_ago,a.upvotes,a.mention_delta,
		t.no_of_comments,coalesce(t.sentiment,''),t.sentiment_score,h.received,
		CASE WHEN h.received IS NOT NULL THEN (SELECT count(*) FROM catalyst_items c
		  WHERE c.symbol=u.symbol AND c.received=h.received AND c.created>?5 AND c.created<=?1) END
		FROM universe u
		LEFT JOIN sentiment_snapshots a ON a.symbol=u.symbol AND a.source='apewisdom'
		  AND a.received=(SELECT max(received) FROM sentiment_snapshots WHERE source='apewisdom' AND received BETWEEN ?2 AND ?1)
		LEFT JOIN sentiment_snapshots t ON t.symbol=u.symbol AND t.source='tradestie'
		  AND t.received=(SELECT max(received) FROM sentiment_snapshots WHERE source='tradestie' AND received BETWEEN ?3 AND ?1)
		LEFT JOIN sentiment_snapshots h ON h.symbol=u.symbol AND h.source='hn'
		  AND h.received=(SELECT max(received) FROM sentiment_snapshots WHERE source='hn' AND received BETWEEN ?4 AND ?1)`
	args := []any{now.UnixMilli(), redditSince, tradeSince, now.Add(-2 * hnPeriod).UnixMilli(), now.Add(-6 * time.Hour).UnixMilli()}
	if symbol != "" {
		query += " WHERE u.symbol=?6"
		args = append(args, symbol)
	} else {
		query += ` WHERE a.rank IS NOT NULL OR t.no_of_comments IS NOT NULL OR
			EXISTS(SELECT 1 FROM catalyst_items c WHERE c.symbol=u.symbol AND c.received=h.received AND c.created>?5 AND c.created<=?1)
			ORDER BY a.rank IS NULL,a.rank,t.no_of_comments DESC,u.symbol`
	}
	rows, err := tx.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Snapshot
	for rows.Next() {
		var item Snapshot
		if err := rows.Scan(&item.Symbol, &item.Rank, &item.Mentions, &item.Previous, &item.Upvotes, &item.Delta,
			&item.Comments, &item.Label, &item.Score, &item.HNStamp, &item.Hits); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}
