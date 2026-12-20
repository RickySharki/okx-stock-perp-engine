package macro

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"trade/shadow/internal/store"
)

func macroDB(test *testing.T, now time.Time) *sql.DB {
	test.Helper()
	db, err := store.Open(filepath.Join(test.TempDir(), "macro.db"))
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`
		CREATE TABLE universe(symbol TEXT PRIMARY KEY,last REAL,turnover REAL,ts INTEGER,received INTEGER NOT NULL);
		CREATE TABLE broad(symbol TEXT PRIMARY KEY,last REAL,change REAL,bid REAL,ask REAL,turnover REAL,ts INTEGER,received INTEGER);
		CREATE TABLE candles(symbol TEXT,bar TEXT,ts INTEGER,received INTEGER,body TEXT,PRIMARY KEY(symbol,bar,ts));
	`); err != nil {
		test.Fatal(err)
	}
	stamp := now.UnixMilli()
	rows := []struct {
		symbol, last            string
		price, change, turnover float64
	}{
		{"NVDA-USDT-SWAP", "NVDA", 110, 4, 3_000_000},
		{"AMD-USDT-SWAP", "AMD", 95, -2, 2_500_000},
		{"QQQ-USDT-SWAP", "QQQ", 400, 1, 1_500_000},
		{"SPY-USDT-SWAP", "SPY", 500, -1, 2_100_000},
		{"SOXL-USDT-SWAP", "SOXL", 40, 0, 2_200_000},
	}
	for _, row := range rows {
		if _, err := db.Exec(`INSERT INTO universe VALUES(?,?,?,?,?)`, row.symbol, row.price, row.turnover, stamp, stamp); err != nil {
			test.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO broad VALUES(?,?,?,?,?,?,?,?)`,
			row.symbol, row.price, row.change, row.price-0.1, row.price+0.1, row.turnover, stamp, stamp); err != nil {
			test.Fatal(err)
		}
	}
	for _, row := range []struct {
		symbol, bar   string
		start, finish float64
	}{
		{"NVDA-USDT-SWAP", "15m", 100, 110},
		{"NVDA-USDT-SWAP", "1H", 100, 108},
		{"NVDA-USDT-SWAP", "4H", 100, 112},
		{"AMD-USDT-SWAP", "15m", 100, 95},
		{"AMD-USDT-SWAP", "1H", 100, 96},
		{"AMD-USDT-SWAP", "4H", 100, 94},
		{"QQQ-USDT-SWAP", "15m", 400, 404},
		{"QQQ-USDT-SWAP", "1H", 400, 402},
		{"QQQ-USDT-SWAP", "4H", 400, 406},
		{"SPY-USDT-SWAP", "15m", 500, 495},
		{"SPY-USDT-SWAP", "1H", 500, 498},
		{"SPY-USDT-SWAP", "4H", 500, 497},
	} {
		span := map[string]time.Duration{"15m": 15 * time.Minute, "1H": time.Hour, "4H": 4 * time.Hour}[row.bar]
		insertCandle(test, db, row.symbol, row.bar, stamp-span.Milliseconds(), row.start, now)
		insertCandle(test, db, row.symbol, row.bar, stamp, row.finish, now)
	}
	return db
}

func insertCandle(test *testing.T, db *sql.DB, symbol, bar string, stamp int64, close float64, now time.Time) {
	test.Helper()
	body := fmt.Sprintf(`{"Close":%g,"Closed":true}`, close)
	if _, err := db.Exec(`INSERT INTO candles VALUES(?,?,?,?,?)`, symbol, bar, stamp, now.UnixMilli(), body); err != nil {
		test.Fatal(err)
	}
}

func yahooMock(t *testing.T, stamp int64) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || !strings.Contains(request.URL.Path, "/v8/finance/chart/") {
			t.Errorf("unexpected request %s %s", request.Method, request.URL.Path)
		}
		writer.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(writer, `{"chart":{"result":[{"meta":{"regularMarketPrice":101,"previousClose":100,"regularMarketTime":%d},"timestamp":[%d],"indicators":{"quote":[{"close":[101]}]}}],"error":null}}`, stamp, stamp)
	}))
}

func TestSnapshotAggregatesBreadthSectorsAndYahoo(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	db := macroDB(t, now)
	server := yahooMock(t, now.Add(-time.Minute).Unix())
	defer server.Close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	result, err := Snapshot(t.Context(), tx, now, Options{
		YahooBaseURL: server.URL + "/v8/finance/chart/",
		HTTPClient:   server.Client(),
	})
	tx.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	if result["ok"] != true || result["command"] != "macro" {
		t.Fatalf("header = %#v", result)
	}
	breadth := result["marketBreadth"].(map[string]any)
	if breadth["validQuoteCount"] != 5 || breadth["upCount"] != 2 || breadth["downCount"] != 2 {
		t.Fatalf("breadth = %#v", breadth)
	}
	if breadth["upPct"] != 40.0 || breadth["medianChgPct"] != 0.0 {
		t.Fatalf("breadth percentages = %#v", breadth)
	}
	semis := result["sectors"].(map[string]any)["semis"].(map[string]any)
	returns := semis["returns"].(map[string]any)["15m"].(map[string]any)
	if returns["sampleCount"] != 2 || math.Abs(returns["equalWeightPct"].(float64)-2.5) > 1e-9 {
		t.Fatalf("semis 15m = %#v", returns)
	}
	anchors := result["macroAnchors"].(map[string]any)
	if anchors["^VIX"].(yahooAnchor).Price == nil {
		t.Fatal("missing VIX price")
	}
	raw, err := json.Marshal(result)
	if err != nil || !strings.Contains(string(raw), `"price":101`) {
		t.Fatalf("anchor JSON = %s, %v", raw, err)
	}
}

func TestSnapshotTimeoutMarksMissingAndNull(t *testing.T) {
	now := time.Now().UTC()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		time.Sleep(100 * time.Millisecond)
	}))
	defer server.Close()
	db, err := store.Open(filepath.Join(t.TempDir(), "empty.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result, err := Snapshot(ctx, tx, now, Options{YahooBaseURL: server.URL, HTTPClient: server.Client()})
	tx.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	anchors := result["macroAnchors"].(map[string]any)
	raw, err := json.Marshal(anchors)
	if err != nil || !strings.Contains(string(raw), `"price":null`) {
		t.Fatalf("anchors = %s, %v", raw, err)
	}
	missing := result["missing"].([]string)
	if len(missing) < len(anchorSymbols) {
		t.Fatalf("missing = %#v", missing)
	}
}
