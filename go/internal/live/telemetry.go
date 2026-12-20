package live

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// Keep transitions across daemon restarts. BEFORE INSERT covers INSERT OR REPLACE.
const feedHistorySchema = `
CREATE TABLE IF NOT EXISTS feed_history(seq INTEGER PRIMARY KEY,name TEXT,status TEXT,ts INTEGER);
CREATE TRIGGER IF NOT EXISTS log_feed_insert BEFORE INSERT ON feed
WHEN NOT EXISTS (SELECT 1 FROM feed WHERE name=NEW.name AND status=NEW.status)
BEGIN INSERT INTO feed_history(name,status,ts) VALUES(NEW.name,NEW.status,NEW.ts); END;
CREATE TRIGGER IF NOT EXISTS log_feed_update AFTER UPDATE OF status ON feed WHEN NEW.status<>OLD.status
BEGIN INSERT INTO feed_history(name,status,ts) VALUES(NEW.name,NEW.status,NEW.ts); END;
CREATE TRIGGER IF NOT EXISTS trim_history AFTER INSERT ON feed_history
BEGIN DELETE FROM feed_history WHERE seq<=NEW.seq-4096; END;`

const depthQuery = `SELECT d.symbol,d.ts,d.received,d.seq,d.bids,d.asks FROM depth d JOIN active USING(symbol) JOIN feed f ON f.name='depth' AND f.status IN ('ready','waiting')
WHERE d.ts BETWEEN unixepoch('subsec')*1000-15000 AND unixepoch('subsec')*1000+1000
AND d.received BETWEEN unixepoch('subsec')*1000-15000 AND unixepoch('subsec')*1000+1000
AND f.ts BETWEEN unixepoch('subsec')*1000-30000 AND unixepoch('subsec')*1000+1000`

func Depth(tx *sql.Tx, symbol string) error {
	var ts, received, seq int64
	var buy, sell string
	err := tx.QueryRow(depthQuery+` AND d.symbol=?`, symbol).Scan(&symbol, &ts, &received, &seq, &buy, &sell)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("二十档不可用，可能未订阅、数据过期或深度不足")
	}
	if err != nil {
		return err
	}
	var bids, asks [][]string
	if json.Unmarshal([]byte(buy), &bids) != nil || json.Unmarshal([]byte(sell), &asks) != nil || len(bids) != 20 || len(asks) != 20 {
		return errors.New("盘口不完整")
	}
	fmt.Printf("%s  交易所 %s  本地接收 %s  序号 %d\n", symbol, clock(ts), clock(received), seq)
	for i, bid := range bids {
		ask := asks[i]
		if len(bid) < 2 || len(ask) < 2 {
			return errors.New("盘口格式错误")
		}
		fmt.Printf("%2d  买 %s × %s   卖 %s × %s\n", i+1, bid[0], bid[1], ask[0], ask[1])
	}
	return nil
}

func streamCoverage(tx *sql.Tx, total, active int) error {
	var quotes, books int
	if err := tx.QueryRow(`SELECT count(*) FROM (` + broadQuery + `) WHERE realtime=1`).Scan(&quotes); err != nil {
		return err
	}
	if err := tx.QueryRow(`SELECT count(*) FROM (` + depthQuery + `)`).Scan(&books); err != nil {
		return err
	}
	fmt.Printf("全榜 WS 报价（30s 内）%d/%d  完整二十档（15s 内）%d/%d\n", quotes, total, books, active)
	if books != active {
		return fmt.Errorf("%d 个标的二十档未就绪", active-books)
	}
	if total > 0 && quotes == 0 {
		return errors.New("全榜行情过期")
	}
	return nil
}

func Movers(tx *sql.Tx, n int) error {
	rows, err := panel(tx, `SELECT symbol,last,m1,m5,ts FROM (`+moversQuery+`) WHERE m1 IS NOT NULL ORDER BY abs(m1) DESC LIMIT ?`, n)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errors.New("报价预热中或缺少约 1 分钟前的报价")
	}
	fmt.Println("股票类永续，按 1 分钟涨跌幅绝对值排列，时间容差 ±4 秒")
	for _, r := range rows {
		five := "—"
		if r[3] != nil {
			five = fmt.Sprintf("%+.3f%%", r[3])
		}
		fmt.Printf("%-24s %g  1m %+.3f%%  5m %s  %s\n", r[0], r[1], r[2], five, clock(r[4].(int64)))
	}
	return nil
}

func Connections(tx *sql.Tx, n int) error {
	rows, err := tx.Query(`SELECT name,status,ts,prior,previous FROM (SELECT name,status,ts,seq,lag(status) OVER w AS prior,lag(ts) OVER w AS previous FROM feed_history WINDOW w AS (PARTITION BY name ORDER BY seq)) ORDER BY seq DESC LIMIT ?`, n)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name, status string
		var prior sql.NullString
		var previous sql.NullInt64
		var ts int64
		if err := rows.Scan(&name, &status, &ts, &prior, &previous); err != nil {
			return err
		}
		delay := ""
		if previous.Valid && status == "ready" && prior.String == "offline" {
			delay = fmt.Sprintf(" 重连耗时 %.2fs", float64(ts-previous.Int64)/1000)
		}
		fmt.Printf("%s %s %s%s\n", clock(ts), name, status, delay)
	}
	return rows.Err()
}
