package sentiment

import (
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

type responseFunc func(*http.Request) (int, string)

func (respond responseFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	status, body := respond(req)
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func fixture(test *testing.T) *sql.DB {
	test.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema + `CREATE TABLE universe(symbol TEXT PRIMARY KEY);
		INSERT INTO universe VALUES('ANTHROPIC-USDT-SWAP'),('NVDA-USDT-SWAP'),('SOXL-USDT-SWAP'),('MU-USDT-SWAP')`); err != nil {
		test.Fatal(err)
	}
	return db
}

func read(test *testing.T, db *sql.DB, now time.Time, symbol string) []Snapshot {
	test.Helper()
	tx, err := db.Begin()
	if err != nil {
		test.Fatal(err)
	}
	defer tx.Rollback()
	items, err := Latest(tx, now, symbol)
	if err != nil {
		test.Fatal(err)
	}
	return items
}

func TestRedditBatches(test *testing.T) {
	db := fixture(test)
	now := time.Date(2026, 7, 5, 3, 55, 0, 0, time.UTC)
	client := &http.Client{Transport: responseFunc(func(req *http.Request) (int, string) {
		if req.Method != "GET" || req.Header.Get("OK-ACCESS-KEY") != "" || !strings.HasPrefix(req.UserAgent(), "tff/") {
			test.Fatal("expected public GET")
		}
		switch req.URL.RequestURI() {
		case "/api/v1.0/filter/all-stocks/page/1":
			return 200, `{"current_page":1,"pages":2,"results":[{"ticker":"ANT","rank":2,"mentions":"9","mentions_24h_ago":"6","upvotes":32},{"ticker":"BTC","rank":1,"mentions":20}]}`
		case "/api/v1.0/filter/all-stocks/page/2":
			return 200, `{"current_page":2,"pages":2,"results":[{"ticker":"NVDA","rank":101,"mentions":2,"mentions_24h_ago":0}]}`
		case "/api/v1/apps/reddit?date=2026-07-04":
			return 200, `[{"ticker":"ANT","no_of_comments":3,"sentiment":"Bearish","sentiment_score":-0.2}]`
		}
		test.Fatal(req.URL)
		return 400, ""
	})}
	for _, feed := range []source{{ape, redditPeriod, loadApe}, {trade, redditPeriod, loadTrade}} {
		data, err := feed.load(test.Context(), client, now)
		if err != nil {
			test.Fatal(err)
		}
		if err := save(test.Context(), db, feed.name, now, data); err != nil {
			test.Fatal(err)
		}
	}
	items := read(test, db, now, "")
	if len(items) != 2 || items[0].Symbol != "ANTHROPIC-USDT-SWAP" || *items[0].Delta != 3 || *items[0].Upvotes != 32 || *items[0].Comments != 3 {
		test.Fatal(items)
	}
	for name, want := range map[string]float64{"buzz_rank": 2, "buzz_mentions": 9, "buzz_delta_pct": 50, "buzz_sentiment": -0.2} {
		if got, ok := items[0].Value(name); !ok || got != want {
			test.Errorf("%s = %v, %v", name, got, ok)
		}
	}
	if _, ok := items[1].Value("buzz_delta_pct"); ok {
		test.Fatal("zero baseline")
	}
	if read(test, db, now.Add(5*time.Minute), "")[0].Score != nil {
		test.Fatal("prior ET date survived midnight")
	}
	if len(read(test, db, now.Add(31*time.Minute), "")) != 0 || len(read(test, db, now.Add(-time.Second), "")) != 0 {
		test.Fatal("stale or future data")
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM sentiment_snapshots`).Scan(&count); err != nil || count != 3 {
		test.Fatal(count, err)
	}
	if err := save(test.Context(), db, trade, now.Add(time.Minute), batch{}); err != nil {
		test.Fatal(err)
	}
	if read(test, db, now.Add(time.Minute), "")[0].Score != nil {
		test.Fatal("empty response resurrected previous score")
	}
}

func TestCatalystWindow(test *testing.T) {
	db := fixture(test)
	now := time.Unix(1800000000, 0)
	client := &http.Client{Transport: responseFunc(func(req *http.Request) (int, string) {
		if req.URL.Query().Get("tags") != "story" || !strings.Contains(req.URL.Query().Get("numericFilters"), "created_at_i>") {
			test.Fatal(req.URL)
		}
		return 200, fmt.Sprintf(`{"nbPages":1,"nbHits":5,"hits":[
			{"objectID":"1","created_at_i":%d,"title":"Anthropic Claude + Nvidia\u001b[2J","points":10},
			{"objectID":"2","created_at_i":%d,"title":"Claude","num_comments":5},
			{"objectID":"3","created_at_i":%d,"title":"Claude","points":9,"num_comments":4},
			{"objectID":"4","created_at_i":%d,"title":"musical instrument mu","points":55},
			{"objectID":"5","created_at_i":%d,"title":"Micron","points":100}]}`,
			now.Unix()-60, now.Unix()-21500, now.Unix()-50, now.Unix()-90, now.Unix()-21600)
	})}
	for _, stamp := range []time.Time{now, now.Add(time.Second)} {
		data, err := loadHN(test.Context(), client, stamp)
		if err != nil {
			test.Fatal(err)
		}
		if err := save(test.Context(), db, hn, stamp, data); err != nil {
			test.Fatal(err)
		}
	}
	now = now.Add(time.Second)
	for name, want := range map[string]float64{"ANTHROPIC": 2, "NVDA": 1, "MU": 0, "SOXL": -1} {
		got, ok := read(test, db, now, name+"-USDT-SWAP")[0].Value("hn_hits_6h")
		if ok != (want >= 0) || ok && got != want {
			test.Error(name, got, ok)
		}
	}
	if len(read(test, db, now, "")) != 2 || *read(test, db, now.Add(2*time.Minute), "ANTHROPIC-USDT-SWAP")[0].Hits != 1 {
		test.Fatal("six hour cutoff")
	}
	if read(test, db, now.Add(21*time.Minute), "NVDA-USDT-SWAP")[0].Hits != nil {
		test.Fatal("stale HN poll")
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM catalyst_items").Scan(&count); err != nil || count != 3 {
		test.Fatal(count, err)
	}
}

func TestRejectPartialPoll(test *testing.T) {
	client := &http.Client{Transport: responseFunc(func(req *http.Request) (int, string) {
		if strings.HasSuffix(req.URL.Path, "/1") {
			return 200, `{"current_page":1,"pages":2,"results":[{"ticker":"MU","rank":1,"mentions":20}]}`
		}
		return 429, ""
	})}
	data, err := loadApe(test.Context(), client, time.Now())
	if err == nil || len(data.rows) != 0 {
		test.Fatal("accepted partial poll")
	}
}
