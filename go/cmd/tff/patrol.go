package main

import (
	"context"
	"database/sql"
	"time"
)

func patrol(ctx context.Context, path string) error {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UnixMilli()
	feeds, err := patrolFeeds(tx, now)
	if err != nil {
		return err
	}
	var active, universe, events int
	if err = tx.QueryRow(`SELECT count(*) FROM active`).Scan(&active); err != nil {
		return err
	}
	if err = tx.QueryRow(`SELECT count(*) FROM universe`).Scan(&universe); err != nil {
		return err
	}
	if err = tx.QueryRow(`SELECT count(*) FROM events`).Scan(&events); err != nil {
		return err
	}
	var pending, retries, overflow, disabled, oldest int64
	if err = tx.QueryRow(`SELECT count(*) FILTER(WHERE status='pending'),count(*) FILTER(WHERE status='pending' AND attempts>0),
	count(*) FILTER(WHERE status='overflow'),count(*) FILTER(WHERE status='disabled'),
	coalesce(min(due) FILTER(WHERE status='pending'),?) FROM webhook_deliveries`, now).Scan(&pending, &retries, &overflow, &disabled, &oldest); err != nil {
		return err
	}
	return emitJSON(map[string]any{
		"ok": true, "command": "patrol", "asOfUtc": time.UnixMilli(now).UTC().Format(time.RFC3339Nano),
		"feeds": feeds, "activeSymbols": active, "universeSymbols": universe, "events": events,
		"webhooks": map[string]any{"pending": pending, "retrying": retries, "overflow": overflow, "disabled": disabled, "overdueMs": max(0, now-oldest)},
	})
}

func patrolFeeds(tx *sql.Tx, now int64) ([]map[string]any, error) {
	rows, err := tx.Query(`SELECT name,status,ts FROM feed ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []map[string]any
	for rows.Next() {
		var name, status string
		var stamp int64
		if err := rows.Scan(&name, &status, &stamp); err != nil {
			return nil, err
		}
		age := now - stamp
		result = append(result, map[string]any{"name": name, "status": status, "ts": stamp, "ageMs": age, "fresh": status == "ready" && age >= 0 && age <= 30000})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if result == nil {
		return []map[string]any{}, nil
	}
	return result, nil
}
