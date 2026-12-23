package live

import (
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
)

const schema = `
CREATE TABLE IF NOT EXISTS candles(symbol TEXT,bar TEXT,ts INTEGER,received INTEGER,body TEXT,PRIMARY KEY(symbol,bar,ts));
CREATE TABLE IF NOT EXISTS live(channel TEXT,id TEXT,symbol TEXT,ts INTEGER,body TEXT,PRIMARY KEY(channel,id));
CREATE TABLE IF NOT EXISTS flow(symbol TEXT,id TEXT,ts INTEGER,qty REAL,PRIMARY KEY(symbol,id));
CREATE INDEX IF NOT EXISTS flow_time ON flow(ts);
CREATE INDEX IF NOT EXISTS flow_symbol_time ON flow(symbol,ts);
CREATE TABLE IF NOT EXISTS flow_ranges(symbol TEXT,id TEXT,ts INTEGER,first_id INTEGER NOT NULL,
 PRIMARY KEY(symbol,id),FOREIGN KEY(symbol,id) REFERENCES flow(symbol,id) ON DELETE CASCADE) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS range_time ON flow_ranges(symbol,ts,first_id);
CREATE TABLE IF NOT EXISTS oi_history(symbol TEXT,bucket INTEGER,ts INTEGER,oi REAL NOT NULL,PRIMARY KEY(symbol,bucket)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS oi_time ON oi_history(ts);
CREATE TABLE IF NOT EXISTS feed(name TEXT PRIMARY KEY,status TEXT,ts INTEGER);
CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY AUTOINCREMENT,channel TEXT,symbol TEXT,ts INTEGER,received INTEGER,body TEXT);
CREATE TABLE IF NOT EXISTS terminal(channel TEXT,id TEXT,ts INTEGER,PRIMARY KEY(channel,id));
CREATE INDEX IF NOT EXISTS liquidation_window ON journal(symbol,ts) WHERE channel='liquidation-orders';
` + sampleSchema + universeSchema

type Record struct {
	Count, Ts, PTime, InstId, Last, Open24h, High24h, Low24h, Vol24h, VolCcy24h         string
	IdxPx, MarkPx, FundingRate, NextFundingTime, FundingTime, Oi, TradeId, Side, Px, Sz string
	Bids, Asks                                                                          [][]string
	BuyLmt, SellLmt                                                                     string
	Delta                                                                               *float64 `json:"oiChange,omitempty"`
}

func number(text string) float64 {
	value, _ := strconv.ParseFloat(text, 64)
	return value
}

func millis(text string) int64 {
	value, _ := strconv.ParseInt(text, 10, 64)
	return value
}

func first(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func saveRecords(db *sql.DB, channel, symbol string, rows []json.RawMessage, replace bool) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if replace && channel == "trades" {
		if _, err = tx.Exec("DELETE FROM flow WHERE symbol=?", symbol); err != nil {
			return err
		}
	}
	var latest Record
	var latestTS int64
	now := time.Now().UnixMilli()
	for _, raw := range rows {
		var record Record
		if err = json.Unmarshal(raw, &record); err != nil {
			return errors.New("invalid " + channel + " data")
		}
		if symbol == "" || record.InstId != "" && record.InstId != symbol {
			return errors.New("unexpected market symbol")
		}
		if record.InstId == "" {
			record.InstId = symbol
		}
		if channel == "index-tickers" {
			record.InstId = strings.TrimSuffix(record.InstId, "-USD") + "-USDT-SWAP"
		}
		stamp := millis(first(record.Ts, record.PTime))
		if stamp <= 0 || stamp > now+1000 {
			return errors.New("invalid market timestamp")
		}
		if channel == "liquidation-orders" {
			if _, err = tx.Exec(`INSERT INTO journal(channel,symbol,ts,received,body) VALUES(?,?,?,?,?)`,
				channel, record.InstId, stamp, time.Now().UnixMilli(), string(raw)); err != nil {
				return err
			}
			continue
		}
		if channel == "trades" {
			if err := record.saveTrade(tx, stamp); err != nil {
				return err
			}
			if stamp > latestTS || stamp == latestTS && millis(record.TradeId) > millis(latest.TradeId) {
				latest, latestTS = record, stamp
			}
			continue
		}
		if channel == "books5" && (len(record.Bids) == 0 || len(record.Asks) == 0 || len(record.Bids[0]) < 2 || len(record.Asks[0]) < 2 || !positive(record.Bids[0][0]) || !positive(record.Asks[0][0]) || number(record.Bids[0][0]) >= number(record.Asks[0][0])) {
			return errors.New("invalid book")
		}
		if channel == "tickers" && !positive(record.Last) {
			return errors.New("invalid ticker")
		}
		if channel == "open-interest" {
			if !positive(record.Oi) {
				return errors.New("invalid open interest")
			}
			if _, err = tx.Exec("INSERT OR IGNORE INTO oi_history VALUES(?,?,?,?)", record.InstId, stamp/10000, stamp, number(record.Oi)); err != nil {
				return err
			}
			var previous float64
			if scanErr := tx.QueryRow("SELECT json_extract(body,'$.Oi') FROM live WHERE channel=? AND id=?", channel, record.InstId).Scan(&previous); scanErr == nil {
				change := number(record.Oi) - previous
				record.Delta = &change
			}
		}
		if err := record.saveLive(tx, channel, stamp); err != nil {
			return err
		}
	}
	if latestTS > 0 {
		if err := latest.saveLive(tx, channel, latestTS); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func positive(text string) bool {
	value, err := strconv.ParseFloat(text, 64)
	return err == nil && value > 0 && value <= math.MaxFloat64
}

func (record Record) saveLive(tx *sql.Tx, channel string, stamp int64) error {
	body, err := json.Marshal(record)
	if err != nil {
		return err
	}
	_, err = tx.Exec(`INSERT INTO live VALUES(?,?,?,?,?)
		ON CONFLICT(channel,id) DO UPDATE SET ts=excluded.ts,body=excluded.body
		WHERE excluded.ts>live.ts OR (excluded.ts=live.ts AND (excluded.channel!='trades' OR
		CAST(json_extract(excluded.body,'$.TradeId') AS INTEGER)>CAST(json_extract(live.body,'$.TradeId') AS INTEGER)))`,
		channel, record.InstId, record.InstId, stamp, string(body))
	return err
}

func (record Record) saveTrade(tx *sql.Tx, stamp int64) error {
	id, idErr := strconv.ParseInt(record.TradeId, 10, 64)
	count, countErr := strconv.ParseInt(first(record.Count, "1"), 10, 64)
	if idErr != nil || countErr != nil || count < 1 || count > id || !positive(record.Sz) || !positive(record.Px) || record.Side != "buy" && record.Side != "sell" {
		return errors.New("invalid trade")
	}
	start := id - count + 1
	symbol := record.InstId
	qty := number(record.Sz)
	if record.Side == "sell" {
		qty = -qty
	}
	if count == 1 {
		_, err := tx.Exec(`INSERT OR IGNORE INTO flow SELECT ?1,?2,?3,?4 WHERE NOT EXISTS(
			SELECT 1 FROM flow_ranges WHERE symbol=?1 AND ts=?3 AND first_id<=?2 AND CAST(id AS INTEGER)>=?2)`, symbol, id, stamp, qty)
		return err
	}
	var low, high int64
	err := tx.QueryRow(`SELECT first_id,CAST(id AS INTEGER) FROM flow_ranges
		WHERE symbol=?1 AND ts=?2 AND first_id<=?4 AND CAST(id AS INTEGER)>=?3
		AND (first_id<?3 OR CAST(id AS INTEGER)>?4 OR (first_id=?3 AND CAST(id AS INTEGER)=?4))`, symbol, stamp, start, id).Scan(&low, &high)
	if err == nil {
		if low <= start && high >= id {
			return nil
		}
		return errors.New("partial trade overlap")
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if _, err = tx.Exec(`DELETE FROM flow WHERE symbol=? AND ts=? AND CAST(id AS INTEGER) BETWEEN ? AND ?`, symbol, stamp, start, id); err != nil {
		return err
	}
	if _, err = tx.Exec(`INSERT INTO flow VALUES(?,?,?,?)`, symbol, id, stamp, qty); err != nil {
		return err
	}
	_, err = tx.Exec(`INSERT INTO flow_ranges VALUES(?,?,?,?)`, symbol, id, stamp, start)
	return err
}
