package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
)

const universeSchema = `
CREATE TABLE IF NOT EXISTS universe(
 symbol TEXT PRIMARY KEY, last REAL, turnover REAL, ts INTEGER, received INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS stock_specs(symbol TEXT PRIMARY KEY,body TEXT NOT NULL,received INTEGER NOT NULL);
`

type StockSpec struct {
	InstID, InstType, InstCategory, State, SettleCcy, CtType, CtVal, CtMult, CtValCcy, TickSz, LotSz, MinSz, MaxLmtSz, Lever string
	RuleType, PreMktSwTime                                                                                                   string
}

func (s StockSpec) Stock() bool {
	return s.InstCategory == "3" && s.State == "live" && s.InstType == "SWAP" && s.SettleCcy == "USDT" && strings.HasSuffix(s.InstID, "-USDT-SWAP")
}

func (api *client) stockSwaps(ctx context.Context) (map[string]bool, error) {
	return api.loadStocks(ctx, nil)
}
func (api *client) loadStocks(ctx context.Context, specs map[string]StockSpec) (map[string]bool, error) {
	rows, err := api.get(ctx, "public/instruments", url.Values{"instType": {"SWAP"}})
	if err != nil {
		return nil, err
	}
	symbols := make(map[string]bool)
	for _, raw := range rows {
		var item StockSpec
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, err
		}
		if item.Stock() {
			symbols[item.InstID] = true
			if specs != nil {
				specs[item.InstID] = item
			}
		}
	}
	if len(symbols) == 0 {
		return nil, errors.New("empty stock swap universe")
	}
	return symbols, nil
}

type stockQuote struct {
	last, turnover float64
	ts             int64
}

func (api *client) refreshUniverse(ctx context.Context) ([]string, error) {
	specs := map[string]StockSpec{}
	symbols, err := api.loadStocks(ctx, specs)
	if err != nil {
		return nil, err
	}
	rows, err := api.get(ctx, "market/tickers", url.Values{"instType": {"SWAP"}})
	if err != nil {
		return nil, err
	}
	quotes := make(map[string]stockQuote)
	for _, raw := range rows {
		var tick struct{ InstId, Last, VolCcy24h, Ts string }
		if err := json.Unmarshal(raw, &tick); err != nil {
			return nil, err
		}
		if !symbols[tick.InstId] {
			continue
		}
		last, ts := number(tick.Last), millis(tick.Ts)
		turnover := last * number(tick.VolCcy24h)
		if last > 0 && turnover > 0 && !math.IsInf(turnover, 0) && ts > quotes[tick.InstId].ts {
			quotes[tick.InstId] = stockQuote{last, turnover, ts}
		}
	}
	if len(quotes) == 0 {
		return nil, errors.New("no valid stock tickers")
	}
	tx, err := api.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("DELETE FROM universe; DELETE FROM stock_specs"); err != nil {
		return nil, err
	}
	received := time.Now().UnixMilli()
	for symbol := range symbols {
		raw, err := json.Marshal(specs[symbol])
		if err != nil {
			return nil, err
		}
		if _, err = tx.Exec(`INSERT INTO stock_specs VALUES(?,?,?)`, symbol, string(raw), received); err != nil {
			return nil, err
		}
		quote := quotes[symbol]
		if _, err := tx.Exec(`INSERT INTO universe VALUES(?,NULLIF(?,0),NULLIF(?,0),NULLIF(?,0),?)`,
			symbol, quote.last, quote.turnover, quote.ts, received); err != nil {
			return nil, err
		}
	}
	ranked, err := tx.Query("SELECT symbol FROM universe WHERE turnover>0 ORDER BY turnover DESC,symbol LIMIT 15")
	if err != nil {
		return nil, err
	}
	defer ranked.Close()
	var hot []string
	for ranked.Next() {
		var symbol string
		if err := ranked.Scan(&symbol); err != nil {
			return nil, err
		}
		hot = append(hot, symbol)
		delete(symbols, symbol)
	}
	if err := ranked.Err(); err != nil {
		return nil, err
	}
	for _, symbol := range Symbols {
		if symbols[symbol] {
			hot = append(hot, symbol)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return hot, nil
}

func Top(tx *sql.Tx, limit int) error {
	if limit <= 0 {
		return errors.New("limit must be positive")
	}
	var available bool
	if err := tx.QueryRow(`SELECT count(*)=3 FROM sqlite_master WHERE type='table' AND name IN ('broad','active','feed')`).Scan(&available); err != nil {
		return err
	}
	query := `SELECT symbol,last,turnover,ts,NULL,0 FROM universe
		WHERE turnover>0 ORDER BY turnover DESC,symbol LIMIT ?`
	if available {
		query = `SELECT symbol,last,turnover,ts,change,realtime FROM (` + broadQuery + `)
			WHERE turnover>0 ORDER BY realtime DESC,turnover DESC,symbol LIMIT ?`
	}
	rows, err := tx.Query(query, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	fmt.Println("OKX 股票类永续，仅供观察，未核实美股上市资格。24h 约成交额 = 标的成交量 × 最新价")
	rank := 0
	for rows.Next() {
		var symbol string
		var quote stockQuote
		var change sql.NullFloat64
		var realtime bool
		if err := rows.Scan(&symbol, &quote.last, &quote.turnover, &quote.ts, &change, &realtime); err != nil {
			return err
		}
		rank++
		source, move := "快照", "--"
		if realtime {
			source = "实时"
		} else if time.Now().UnixMilli()-quote.ts > 30000 {
			source = "陈旧"
		}
		if change.Valid {
			move = fmt.Sprintf("%+.2f%%", change.Float64)
		}
		fmt.Printf("%2d %-24s %s %g  24h %s  约 %.2f USDT  行情时间 %s\n", rank, symbol, source, quote.last, move, quote.turnover, clock(quote.ts))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if rank == 0 {
		return errors.New("暂无本地股票永续榜单")
	}
	return nil
}
