package contextfeed

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func database(test *testing.T) *sql.DB {
	test.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(schema); err != nil {
		test.Fatal(err)
	}
	return db
}

func TestSession(test *testing.T) {
	for value, want := range map[string]bool{
		"2026-12-18T08:59:59Z": false, "2026-12-18T09:00:00Z": true,
		"2026-12-19T00:59:59Z": true, "2026-12-19T01:00:00Z": false,
		"2026-12-19T15:00:00Z": false, "2026-12-25T15:00:00Z": false,
		"2026-04-03T15:00:00Z": false, "2026-07-03T16:00:00Z": false,
		"2026-06-15T08:00:00Z": true, "2026-11-26T16:00:00Z": false,
	} {
		now, err := time.Parse(time.RFC3339, value)
		if err != nil || session(now) != want {
			test.Errorf("%s want %v", value, want)
		}
	}
}

func TestSpotCache(test *testing.T) {
	db := database(test)
	now := time.Date(2026, 12, 18, 15, 0, 0, 0, time.UTC)
	write := func(name string, offset int64, price float64) {
		test.Helper()
		err := save(test.Context(), db, name, batch{quotes: []quote{{"NVDA", now.Unix() + offset, price, 90}}}, "ok", now)
		if err != nil {
			test.Fatal(err)
		}
	}
	check := func(at time.Time, price float64) {
		test.Helper()
		tx, err := db.Begin()
		if err != nil {
			test.Fatal(err)
		}
		defer tx.Rollback()
		item, view, err := spotView(tx, "NVDA", at)
		if err != nil || item.price != price {
			test.Fatalf("%+v %s %v", item, view, err)
		}
	}
	write("one", -10, 100)
	write("two", -15, 104)
	write("one", 3, 105)
	write("one", -2, 130)
	check(now, 100)
	write("two", 0, 131)
	check(now, 131)
	write("spot/yahoo_ws", 0, 132)
	write("spot/cnbc", 0, 133)
	check(now, 132)
	check(now.Add(76*time.Second), 0)
	check(now.Add(24*time.Hour), 0)
}

func TestPublicQuotes(test *testing.T) {
	candidates, err := cnbc([]byte(`{"FormattedQuoteResult":{"FormattedQuote":[{"symbol":"NVDA","last":"1,002","last_time":"2026-12-18T16:00:00","curmktstatus":"POST_MKT","ExtendedMktQuote":{"last":"1003","timestamp":1797627660000}}]}}`))
	if err != nil || len(candidates.quotes) != 2 || candidates.quotes[0].price != 1002 || candidates.quotes[1].ts != 1797627660 {
		test.Fatal(candidates, err)
	}
	chart := []byte(`{"chart":{"result":[{"meta":{"symbol":"NVDA","currency":"USD","instrumentType":"EQUITY","exchangeTimezoneName":"America/New_York","chartPreviousClose":50},"timestamp":[100,200,300],"indicators":{"quote":[{"close":[51,52,null]}]}}]}}`)
	result, err := yahoo(chart, "NVDA")
	if err != nil || len(result.quotes) != 1 || result.quotes[0] != (quote{"NVDA", 200, 52, 50}) {
		test.Fatal(result, err)
	}
	if _, err = yahoo(chart, "SOXL"); err == nil {
		test.Fatal("wrong ticker accepted")
	}
}

func TestPricingData(test *testing.T) {
	frame := []byte{10, 4, 'N', 'V', 'D', 'A', 21, 0, 0, 200, 66, 24}
	frame = binary.AppendVarint(frame, 1797627660000)
	encode := func(data []byte) []byte { return []byte(base64.StdEncoding.EncodeToString(data)) }
	item, err := decode(encode(frame))
	if err != nil || item != (quote{"NVDA", 1797627660, 100, 0}) {
		test.Fatal(item, err)
	}
	for index := range frame {
		if _, err := decode(encode(frame[:index])); err == nil {
			test.Fatalf("truncation at %d", index)
		}
	}
}

func TestNews(test *testing.T) {
	db := database(test)
	feed, err := rss([]byte(`<rss><channel><item><title>Fed decision</title><pubDate>Fri, 18 Dec 2026 12:00:00 GMT</pubDate><link>https://example.org/story</link></item><item><title>Unrelated</title><pubDate>Fri, 18 Dec 2026 13:00:00 GMT</pubDate></item></channel></rss>`), true)
	if err != nil || len(feed.items) != 1 {
		test.Fatal(feed, err)
	}
	atom, err := rss([]byte(`<feed xmlns="http://www.w3.org/2005/Atom"><entry><title>Fed decision</title><link href="https://example.org/story"/><updated>2026-12-18T12:00:00Z</updated></entry></feed>`), false)
	if err != nil || len(atom.items) != 1 || atom.items[0] != feed.items[0] {
		test.Fatal(atom, err)
	}
	sec, err := Filings([]byte(`{"filings":{"recent":{"form":["8-K","6-K"],"filingDate":["2026-12-18"],"accessionNumber":["0001045810-26-000001"]}}}`), "NVDA", "0001045810")
	if err != nil || len(sec) != 1 || !strings.Contains(sec[0].URL, "1045810/000104581026000001/") {
		test.Fatal(sec, err)
	}
	now := time.Date(2026, 12, 18, 20, 0, 0, 0, time.UTC)
	for _, data := range []batch{feed, atom, {items: sec}} {
		if err = save(test.Context(), db, "news", data, "ok", now); err != nil {
			test.Fatal(err)
		}
	}
	var count int
	if err = db.QueryRow("SELECT count(*) FROM context_news").Scan(&count); err != nil || count != 2 {
		test.Fatal(count, err)
	}
	for index := range 510 {
		if err = save(test.Context(), db, "news", batch{items: []Article{{now.Unix() - int64(index), fmt.Sprint(index), ""}}}, "ok", now); err != nil {
			test.Fatal(err)
		}
	}
	if err = db.QueryRow("SELECT count(*) FROM context_news").Scan(&count); err != nil || count != 500 {
		test.Fatal(count, err)
	}
}

type transport func(*http.Request) (*http.Response, error)

func (roundTrip transport) RoundTrip(req *http.Request) (*http.Response, error) {
	return roundTrip(req)
}

func TestFailureIsolation(test *testing.T) {
	client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		status := 200
		if req.URL.Host == "www.federalreserve.gov" {
			status = 429
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Retry-After": {"120"}}, Body: io.NopCloser(strings.NewReader(`<rss><channel><item><title>NVDA</title><pubDate>Fri, 18 Dec 2026 12:00:00 GMT</pubDate></item></channel></rss>`))}, nil
	})}
	feeds := newsSources()
	_, status, delay := feeds[0].fetch(test.Context(), client)
	if status != "HTTP 429" || delay != 120*time.Second {
		test.Fatal(status, delay)
	}
	data, status, _ := feeds[1].fetch(test.Context(), client)
	if status != "ok" || len(data.items) != 1 {
		test.Fatal(status, data)
	}
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	Run(ctx, database(test), client)
}

func TestScan(test *testing.T) {
	db := database(test)
	now := time.Now()
	if _, err := db.Exec(`CREATE TABLE active(symbol TEXT PRIMARY KEY); INSERT INTO active VALUES('NVDA-USDT-SWAP'),('AAPL-USDT-SWAP');
		CREATE TABLE live(channel,id,symbol,ts,body);
		CREATE TABLE candles(symbol,bar,ts,received,body);
		INSERT INTO live VALUES('tickers','NVDA','NVDA-USDT-SWAP',?, '{"last":"101"}');
		INSERT INTO candles VALUES('NVDA-USDT-SWAP','1m',?,?, '{"Open":100,"Close":101,"EMA5":101,"EMA10":100,"EMA20":99,"Count":23,"Closed":false}')`, now.UnixMilli(), now.UnixMilli(), now.UnixMilli()); err != nil {
		test.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		test.Fatal(err)
	}
	defer tx.Rollback()
	view, err := trend(tx, "NVDA-USDT-SWAP", "1m", now)
	if err != nil || !strings.Contains(view, "未收线") || !strings.Contains(view, "多头排列") {
		test.Fatal(view, err)
	}
	for _, command := range []string{"scan", "news", "spot"} {
		if err = Show(tx, command, 5); err != nil {
			test.Fatal(err)
		}
	}
}
