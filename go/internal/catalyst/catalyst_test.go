package catalyst

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"
	"trade/shadow/internal/contextfeed"
)

const contract = "NVDA-USDT-SWAP"

func TestSnowflakeAndChannels(test *testing.T) {
	const original = "https://x.com/tradfi/status/2134104792222027833?s=20"
	key, stamp := snowflake(original)
	if key != "x:2134104792222027833" || time.UnixMilli(stamp).UTC().Format(time.RFC3339Nano) != "2026-12-19T01:53:26.872Z" {
		test.Fatal(key, stamp)
	}
	for _, link := range []string{"https://example.com/tradfi/status/2134104792222027833", "https://x.com/user/status/18446744073709551616", "https://x.com/user/status/abc"} {
		if _, stamp := snowflake(link); stamp != 0 {
			test.Fatal(link)
		}
	}
	items, err := tradfi([]byte(`{"items":[{"no":24151,"time":"2026-12-19T01:53:39.513Z","source_url":"` + original + `","zh":"英伟达","en":"NVIDIA"}]}`))
	if err != nil || len(items) != 1 || items[0].published-stamp != 12641 || !slices.Equal(items[0].tickers, []string{"NVDA"}) {
		test.Fatal(items, err)
	}
	var frame wire
	if err = json.Unmarshal([]byte(`{"source_name":"EQN","timestamp":1797645219,"news_title":"Nvidia","url":"https://twitter.com/tradfi/status/2134104792222027833"}`), &frame); err != nil {
		test.Fatal(err)
	}
	if got := frame.decode(); got.key != items[0].key || got.published != frame.Timestamp*1000 || !slices.Equal(got.tickers, items[0].tickers) {
		test.Fatal(got)
	}
	if len(targets("Bitcoin spot ETF flows")) != 0 || !slices.Contains(targets("Fed meeting"), "QQQ") {
		test.Fatal("filter")
	}
}

func TestConditionalPoll(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		count := requests.Add(1)
		if count == 1 {
			writer.Header().Set("ETag", `W/"v1"`)
			fmt.Fprint(writer, `{"items":[]}`)
			return
		}
		if tag := request.Header.Get("If-None-Match"); tag != `W/"v1"` {
			test.Errorf("lost validator %q", tag)
		}
		if count == 3 {
			writer.Header().Set("ETag", `"bad"`)
			fmt.Fprint(writer, `{"broken":true}`)
			return
		}
		writer.WriteHeader(http.StatusNotModified)
	}))
	defer server.Close()
	source := feeds("")[0]
	source.address = server.URL
	writes := 0
	for _, want := range []string{"ok", "ok", "invalid payload", "ok"} {
		status, retry := source.fetch(test.Context(), server.Client(), func(string, []story, time.Time) error { writes++; return nil })
		if status != want || retry != 0 {
			test.Fatal(status, retry)
		}
	}
	if writes != 1 || source.interval != 2*time.Second {
		test.Fatal(writes, source.interval)
	}
}

func TestOfficial(test *testing.T) {
	items, err := incidents([]byte(`{"incidents":[{"name":"Claude","incident_updates":[{"id":"one","created_at":"2026-12-19T00:00:00.123Z","status":"investigating"},{"id":"two","created_at":"2026-12-19T01:00:00Z","status":"resolved"}]}]}`))
	if err != nil || len(items) != 2 || items[0].key == items[1].key || items[0].published%1000 != 123 {
		test.Fatal(items, err)
	}
	aws := official([]contextfeed.Article{{Title: "Amazon Bedrock Claude"}, {Title: "Trainium"}, {Title: "RDS"}}, "AWS")
	if len(aws) != 2 || aws[0].tickers[0] != "ANTHROPIC" || aws[1].tickers[0] != "NVDA" {
		test.Fatal(aws)
	}
	for _, source := range feeds("Example contact@example.org") {
		if source.name != "SEC/SPCX" {
			continue
		}
		items, err = source.parse([]byte(`{"filings":{"recent":{"form":["4","8-K","10-Q"],"acceptanceDateTime":["2026-12-19T02:00:00Z","2026-12-18T02:00:00Z"],"accessionNumber":["0001181412-26-000001","0001181412-26-000002","0001181412-26-000003"]}}}`))
		if err != nil || len(items) != 2 || items[0].tickers[0] != "SPCX" || source.agent != "Example contact@example.org" {
			test.Fatal(items, err)
		}
		return
	}
	test.Fatal("missing SEC/SPCX")
}

func record(engine *Engine, at int64, price, oi, quantity float64) {
	for _, tick := range []Tick{{Last: price}, {Bid: price - .005, Ask: price + .005}, {OI: oi}, {Price: price, Quantity: quantity, TradeID: at}} {
		tick.Received, tick.Stamp = at, at
		engine.Observe(contract, tick)
	}
}

func fixture(at int64, prior float64) *Engine {
	engine := New()
	engine.specs = map[string]float64{contract: 1}
	for second := int64(-210); second < 0; second++ {
		record(engine, at+1000*second, prior, 1000, 1)
	}
	record(engine, at, 100, 1000, 1)
	return engine
}

func TestAssessment(test *testing.T) {
	at := time.Now().UnixMilli()
	for _, scenario := range []struct {
		status                           string
		prior, peak, price, oi, quantity float64
	}{
		{"FRESH", 100, 100.15, 100.2, 1000, 200},
		{"FRESH", 100, 99.85, 99.8, 1000, -200},
		{"PREPRICED", 99, 100.15, 100.2, 1000, 200},
		{"PULLBACK", 99, 100, 99.8, 1000, -200},
		{"SQUEEZE", 100, 100.15, 100.2, 995, 200},
		{"EXHAUSTED", 100, 100.2, 100.01, 1000, 200},
		{"UNCERTAIN", 100, 100, 100, 1000, 0},
	} {
		engine := fixture(at, scenario.prior)
		base := engine.before(contract, at)
		record(engine, at+1000, scenario.peak, 1000, 0)
		record(engine, at+3000, scenario.price, scenario.oi, scenario.quantity)
		record(engine, at+3001, 90, 1000, 900)
		result := engine.after(contract, at, at+3000, base)
		if result.Status != scenario.status {
			test.Errorf("%s %+v", scenario.status, result)
		}
		if scenario.quantity == 0 {
			if result.Impulse != nil || result.Exhaustion != nil {
				test.Fatal(result)
			}
			continue
		}
		want := result.Direction * (scenario.price/100 - 1) * 10000 / math.Abs(scenario.price*scenario.quantity)
		if result.Efficiency == nil || math.Abs(*result.Efficiency-want) > 1e-9 {
			test.Fatal(result)
		}
	}
}

func TestGaps(test *testing.T) {
	at := time.Now().UnixMilli()
	engine := fixture(at, 100)
	base := engine.before(contract, at)
	if base.Prepriced == nil || *base.Prepriced != 0 {
		test.Fatal(base)
	}
	record(engine, at+1000, 100.2, 1000, 200)
	if got := engine.after(contract, at, at+8000, base); got.Status != "UNCERTAIN" || got.Impulse != nil {
		test.Fatal(got)
	}
	engine.Reset([]string{contract})
	record(engine, at+8000, 101, 1000, 200)
	if got := engine.after(contract, at, at+8000, base); got.Impulse != nil {
		test.Fatal(got)
	}
	if engine.before(contract, at+8000).Prepriced != nil {
		test.Fatal("missing history")
	}
	for second := int64(9); second <= 40; second++ {
		record(engine, at+second*1000, 102, 0, 1)
	}
	sample, valid := engine.market[contract].at(at + 40000)
	if valid || sample.OITS != at+8000 {
		test.Fatal("stale OI", sample)
	}
}

func TestIdempotentCheckpoints(test *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		test.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	if err = contextfeed.Init(ctx, db); err != nil {
		test.Fatal(err)
	}
	if _, err = db.Exec(schema); err != nil {
		test.Fatal(err)
	}
	at := time.Now().UnixMilli() - 16000
	engine := fixture(at, 100)
	items := []story{{key: "test", title: "NVIDIA", published: at - 50, tickers: []string{"NVDA"}, number: 42},
		{key: "old", title: "Old", published: at - 181000, tickers: []string{"NVDA"}},
		{key: "irrelevant", title: "Other", published: at, tickers: []string{"BTC"}}}
	for index := range 2 {
		if err = engine.save(ctx, db, "EQN", items, time.UnixMilli(at+int64(index))); err != nil {
			test.Fatal(err)
		}
		items[0].key = "duplicate-by-number"
	}
	if len(engine.pending) != 1 {
		test.Fatal("pending", len(engine.pending))
	}
	for second := int64(1); second <= 15; second++ {
		record(engine, at+second*1000, 100+float64(second)*.04, 1000, 10)
	}
	done := make(chan struct{})
	go func() { defer close(done); engine.checkpoints(ctx, db) }()
	defer func() { cancel(); <-done }()
	var count int
	if err = db.QueryRow(`SELECT count(*) FROM catalyst_events WHERE status='STALE' AND prepriced IS NULL`).Scan(&count); err != nil || count != 1 {
		test.Fatal(err, count)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		err = db.QueryRow(`SELECT count(*) FROM catalyst_events WHERE checkpoint=15 AND received_ts_ms=? AND
			json_extract(s3,'$.End.At')=? AND json_extract(s8,'$.End.At')=? AND json_extract(s15,'$.End.At')=? AND status='FRESH'`, at, at+3000, at+8000, at+15000).Scan(&count)
		if err != nil {
			test.Fatal(err)
		}
		if count == 1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	test.Fatal("checkpoints missing")
}
