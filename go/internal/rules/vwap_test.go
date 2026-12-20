package rules

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"trade/shadow/internal/bars"
	"trade/shadow/internal/contextfeed"
)

func TestVWAPOpen(t *testing.T) {
	for now, want := range map[string]string{
		"2026-03-09T13:29:59Z": "2026-03-06T14:30:00Z",
		"2026-03-09T13:30:00Z": "2026-03-09T13:30:00Z",
		"2026-11-02T14:29:59Z": "2026-10-30T13:30:00Z",
		"2026-11-02T14:30:00Z": "2026-11-02T14:30:00Z",
		"2026-12-19T16:00:00Z": "2026-12-18T14:30:00Z",
		"2026-12-25T16:00:00Z": "2026-12-24T14:30:00Z",
		"2026-07-06T13:29:59Z": "2026-07-02T13:30:00Z",
	} {
		instant, err := time.Parse(time.RFC3339, now)
		if err != nil {
			t.Fatal(err)
		}
		if got := contextfeed.LatestRegularOpen(instant).UTC().Format(time.RFC3339); got != want {
			t.Errorf("%s: got %s, want %s", now, got, want)
		}
	}
}

func TestVWAPSnapshot(t *testing.T) {
	tx, exec := fixture(t)
	open := time.Date(2026, 12, 18, 14, 30, 0, 0, time.UTC).UnixMilli()
	step := intervals["5m"]
	now := open + 2*step + 1000
	exec(`INSERT INTO broad VALUES(?1,101,0,100,102,1000,?2,?2)`, soxl, now)
	for offset, price := range []float64{500, 97, 700, 101, 900} {
		stamp := open + int64(offset-1)*step
		bar := bars.Bar{TS: stamp, Open: price, High: price + 3, Low: price - 2, Close: price - 1,
			Volume: []float64{9, 1, 0, 3, 9}[offset], Closed: stamp < open+2*step}
		body, err := json.Marshal(bar)
		if err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO candles VALUES(?,?,?,?,?)`, soxl, "5m", stamp, now, string(body))
	}
	check := func(expr string, missing int) {
		t.Helper()
		got := mustProgram(t, expr).Eval(NewMarket(tx, now, nil).Resolver(soxl))
		if got.Result != (missing == 0) || len(got.Missing) != missing {
			t.Errorf("%s: %+v", expr, got)
		}
	}
	check(`vwap_n("5m", 4) > 300 && vwap == 100 && vwap_dev_pct == 1 && vwap_n("5m", 2) == 101`, 0)
	check(`vwap == 100 && vwap_n("5m", 1) == 101 && vwap_n("5m", 3) == 100`, 0)
	exec(`UPDATE broad SET received=?`, now+1)
	check(`vwap == 100 && vwap_dev_pct > 0`, 1)
	exec(`UPDATE candles SET received=? WHERE ts=?`, now+1, open+step)
	check(`close("5m") > 0 && vwap_n("5m",1) == 101 && vwap > 0 && vwap_n("5m",3) > 0`, 2)
	exec(`UPDATE candles SET received=?,body=json_set(body,'$.Volume',0)`, now)
	check(`vwap > 0 || vwap_dev_pct > 0 || vwap_n("5m",3) > 0`, 3)
}

func TestVWAPWeekendFallback(t *testing.T) {
	tx, exec := fixture(t)
	open := time.Date(2026, 12, 18, 14, 30, 0, 0, time.UTC).UnixMilli()
	now := open + 24*intervals["1H"] + 1000
	for tf, price := range map[string]int{"5m": 105, "1m": 101, "15m": 115} {
		exec(`WITH RECURSIVE stamps(ts) AS (SELECT ?1 UNION ALL SELECT ts+?2 FROM stamps WHERE ts+?2<=?3)
			INSERT INTO candles SELECT ?4,?5,ts,?3,json_object('TS',ts,'Open',?6,'High',?6,'Low',?6,'Close',?6,
			'Volume',1,'Closed',json(CASE WHEN ts+?2<=?3 THEN 'true' ELSE 'false' END)) FROM stamps`,
			open, intervals[tf], now, soxl, tf, price)
	}
	for _, source := range []struct {
		tf    string
		price int
	}{{"5m", 105}, {"1m", 101}, {"15m", 115}} {
		resolve := NewMarket(tx, now, nil).Resolver(soxl)
		if got := mustProgram(t, fmt.Sprintf(`vwap == %d`, source.price)).Eval(resolve); !got.Result {
			t.Fatalf("%s: %+v", source.tf, got)
		}
		exec(`DELETE FROM candles WHERE bar=? AND ts=?`, source.tf, open+intervals[source.tf])
	}
	if got := mustProgram(t, `vwap > 0 && vwap_n("5m", 289) > 0`).Eval(NewMarket(tx, now, nil).Resolver(soxl)); got.Result || len(got.Missing) != 2 {
		t.Fatalf("gap: %+v", got)
	}
}

func TestVWAPPeriods(t *testing.T) {
	for tf := range intervals {
		mustProgram(t, fmt.Sprintf(`vwap_n(%q,1) > 0 && vwap_n(%q,300) > 0`, tf, tf))
	}
	for _, invalid := range []string{`vwap_n("1m",0)`, `vwap_n("1m",301)`, `vwap_n("2m",20)`} {
		if _, err := Compile(invalid + " > 0"); err == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
}
