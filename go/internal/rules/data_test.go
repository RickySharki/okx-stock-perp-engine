package rules

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
	"trade/shadow/internal/bars"
)

const nowMS = int64(1800000000000)
const soxl = "SOXL-USDT-SWAP"

func fixture(t *testing.T) (*sql.Tx, func(string, ...any)) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(q, args...); err != nil {
			t.Fatal(q, err)
		}
	}
	exec(`CREATE TABLE live(channel,id,symbol,ts,body);CREATE TABLE candles(symbol,bar,ts,received,body);
 CREATE TABLE broad(symbol,last,change,bid,ask,turnover,ts,received); CREATE TABLE broad_history(symbol,ts,price);
 CREATE TABLE stock_specs(symbol,body,received); CREATE TABLE depth(symbol,ts,received,bids,asks);
 CREATE TABLE samples(resource,symbol,received,body);CREATE TABLE flow(symbol,ts,qty);
 CREATE TABLE feed(name,status,ts);CREATE TABLE journal(channel,symbol,ts,body);CREATE TABLE oi_history(symbol,bucket,ts,oi);`)
	return tx, exec
}
func TestLiveValues(t *testing.T) {
	tx, exec := fixture(t)
	exec(`INSERT INTO broad VALUES(?1,105,10,99,101,20000,?2,?2),('QQQ-USDT-SWAP',103,10,100,101,30000,?2,?2)`, soxl, nowMS)
	for _, span := range []int64{60000, 300000, 900000} {
		exec(`INSERT INTO broad_history VALUES(?1,?2,100),('QQQ-USDT-SWAP',?2,100)`, soxl, nowMS-span)
	}
	for ch, raw := range map[string]string{"mark-price": `{"MarkPx":"101"}`, "index-tickers": `{"IdxPx":"100"}`, "funding-rate": `{"FundingRate":"-0.0001"}`, "open-interest": `{"Oi":"90"}`} {
		exec(`INSERT INTO live VALUES(?1,?2,?2,?3,?4)`, ch, soxl, nowMS, raw)
	}
	exec(`INSERT INTO oi_history VALUES(?,?,?,100)`, soxl, (nowMS-60000)/10000, nowMS-60000)
	exec(`INSERT INTO stock_specs VALUES(?, '{"CtVal":"2","CtMult":"0.5"}',?)`, soxl, nowMS)
	levels := func(x string) string {
		return "[" + strings.TrimSuffix(strings.Repeat(`["`+x+`","2"],`, 20), ",") + "]"
	}
	exec(`INSERT INTO depth VALUES(?1,?2,?2,?3,?4)`, soxl, nowMS, levels("99"), levels("101"))
	exec(`INSERT INTO flow VALUES(?1,?2-301000,70),(?1,?2-70000,9),(?1,?2-2000,-4)`, soxl, nowMS)
	exec(`INSERT INTO feed VALUES('liquidations','ready',?)`, nowMS)
	for range 2 {
		exec(`INSERT INTO journal VALUES('liquidation-orders',?,?,'{"bkPx":"80","sz":"2"}')`, soxl, nowMS)
	}
	for name, x := range map[string]string{"long-short-account-ratio-contract": "1.4", "long-short-account-ratio-contract-top-trader": "0.7", "long-short-position-ratio-contract-top-trader": "0.9", "open-interest-history": "120"} {
		exec(`INSERT INTO samples VALUES(?,?,?,?)`, "rubik/stat/contracts/"+name, soxl, nowMS, fmt.Sprintf(`[["%d","%s"]]`, nowMS-300000, x))
	}
	resolve := NewMarket(tx, nowMS, nil).Resolver(soxl)
	for name, want := range map[string]float64{
		"top_ls_acc": 0.7, "ls_divergence": math.Log(2), "top_size_bias": math.Log(.9 / .7),
		"last": 105, "mark": 101, "index": 100, "basis_pct": 1, "spread_bps": 200, "chg1m_pct": 5, "chg5m_pct": 5, "chg15m_pct": 5, "chg24h_pct": 10, "vol24h_usd": 20000, "funding_rate": -.0001,
		"bid5_usd": 990, "ask5_usd": 1010, "bid20_usd": 3960, "ask20_usd": 4040, "book_imbalance": .495, "oi": 90, `oi_chg_pct("1m")`: -10, `oi_chg_pct("5m")`: -25, "cvd_1m": -4, "cvd_5m": 5, "liq_usd_5m": 160, "ls_ratio": 1.4, "top_ls_pos": .9, `rel_chg("QQQ", "5m")`: 2,
	} {
		got := mustProgram(t, name+" > -1e6").Eval(resolve)
		if !got.Result || math.Abs(got.Values[name]-want) > 1e-8 {
			t.Errorf("%s want %g got %+v", name, want, got)
		}
	}
	stale := NewMarket(tx, nowMS+1000000, nil).Resolver(soxl)
	for name, sig := range signatures {
		if sig == "var" {
			r := mustProgram(t, name+" != 0").Eval(stale)
			if r.Result || len(r.Missing) == 0 {
				t.Errorf("stale %s: %+v", name, r)
			}
		}
	}
}
func TestCandleContinuityAndWindows(t *testing.T) {
	tx, exec := fixture(t)
	for tf, width := range intervals {
		for j := range 22 {
			b := bars.Bar{TS: nowMS - int64(j)*width, Open: 10, Low: 8, High: 12, Close: 10, Volume: 4, Closed: j != 0}
			raw, _ := json.Marshal(b)
			exec(`INSERT INTO candles VALUES(?,?,?,?,?)`, soxl, tf, b.TS, nowMS, string(raw))
		}
		resolve := NewMarket(tx, nowMS, nil).Resolver(soxl)
		expr := fmt.Sprintf(`close(%[1]q) == 10 && sma(%[1]q, 4)==10 && ema(%[1]q, 7)==10 && boll_bw(%[1]q,20,2) < 0.001 && prev_low(%[1]q)==8`, tf)
		if got := mustProgram(t, expr).Eval(resolve); !got.Result {
			t.Error(expr, got)
		}
		exec(`DELETE FROM candles WHERE bar=? AND ts=?`, tf, nowMS-2*width)
		if got := mustProgram(t, expr).Eval(NewMarket(tx, nowMS, nil).Resolver(soxl)); got.Result || len(got.Missing) != 3 {
			t.Error("gap", tf, got)
		}
	}
	exec(`UPDATE candles SET body='{' WHERE bar='15m' AND ts=?`, nowMS)
	got := mustProgram(t, `!(close("15m") > 0)`).Eval(NewMarket(tx, nowMS, nil).Resolver(soxl))
	if got.Result || len(got.Missing) != 1 {
		t.Error(got)
	}
}
func TestRelativeUsesCommonWindow(t *testing.T) {
	tx, exec := fixture(t)
	exec(`INSERT INTO broad_history VALUES(?,?,50)`, soxl, nowMS-300000)
	for name, price := range map[string]int{soxl: 106, "QQQ-USDT-SWAP": 101} {
		exec(`INSERT INTO broad VALUES(?1,111,0,110,112,1000,?2,?2)`, name, nowMS)
		exec(`INSERT INTO candles VALUES(?1,'1m',?2-360000,?2,'{"Closed":true,"Close":100}'),(?1,'1m',?2-60000,?2,?3)`, name, nowMS, fmt.Sprintf(`{"Closed":true,"Close":%d}`, price))
	}
	got := mustProgram(t, `abs(rel_chg("QQQ", "5m") - 5) < .001`).Eval(NewMarket(tx, nowMS, nil).Resolver(soxl))
	if !got.Result {
		t.Fatal(got)
	}
}
