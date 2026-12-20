package live

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

const schema = `
CREATE TABLE IF NOT EXISTS candles(symbol TEXT,bar TEXT,ts INTEGER,received INTEGER,body TEXT,PRIMARY KEY(symbol,bar,ts));
CREATE TABLE IF NOT EXISTS live(channel TEXT,id TEXT,symbol TEXT,ts INTEGER,body TEXT,PRIMARY KEY(channel,id));
CREATE TABLE IF NOT EXISTS flow(symbol TEXT,id TEXT,ts INTEGER,qty REAL,PRIMARY KEY(symbol,id));
CREATE INDEX IF NOT EXISTS flow_time ON flow(ts);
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
	for _, raw := range rows {
		var record Record
		if err = json.Unmarshal(raw, &record); err != nil {
			return errors.New("invalid " + channel + " data")
		}
		if record.InstId == "" {
			record.InstId = symbol
		}
		if channel == "index-tickers" {
			record.InstId = strings.TrimSuffix(record.InstId, "-USD") + "-USDT-SWAP"
		}
		stamp := millis(first(record.Ts, record.PTime))
		if stamp == 0 {
			stamp = time.Now().UnixMilli()
		}
		if channel == "liquidation-orders" {
			if _, err = tx.Exec(`INSERT INTO journal(channel,symbol,ts,received,body) VALUES(?,?,?,?,?)`,
				channel, record.InstId, stamp, time.Now().UnixMilli(), string(raw)); err != nil {
				return err
			}
			continue
		}
		if channel == "trades" {
			qty := number(record.Sz)
			if record.Side == "sell" {
				qty = -qty
			}
			if record.TradeId != "" {
				if _, err = tx.Exec("INSERT OR IGNORE INTO flow VALUES(?,?,?,?)", record.InstId, record.TradeId, stamp, qty); err != nil {
					return err
				}
			}
		}
		if channel == "open-interest" && number(record.Oi) > 0 && stamp > 0 {
			if _, err = tx.Exec("INSERT OR IGNORE INTO oi_history VALUES(?,?,?,?)", record.InstId, stamp/10000, stamp, number(record.Oi)); err != nil {
				return err
			}
		}
		if channel == "open-interest" {
			var previous float64
			if scanErr := tx.QueryRow("SELECT json_extract(body,'$.Oi') FROM live WHERE channel=? AND id=?", channel, record.InstId).Scan(&previous); scanErr == nil {
				change := number(record.Oi) - previous
				record.Delta = &change
			}
		}
		body, marshalErr := json.Marshal(record)
		if marshalErr != nil {
			return marshalErr
		}
		if _, err = tx.Exec(`INSERT INTO live VALUES(?,?,?,?,?)
			ON CONFLICT(channel,id) DO UPDATE SET ts=excluded.ts,body=excluded.body
			WHERE excluded.ts>=live.ts`, channel, record.InstId, record.InstId, stamp, string(body)); err != nil {
			return err
		}
	}
	return tx.Commit()
}
