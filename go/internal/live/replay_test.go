package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"trade/shadow/internal/store"
)

type publicTransport func(*http.Request) (*http.Response, error)

func (transport publicTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestPublicBootstrap(t *testing.T) {
	db := replayDB(t)
	api := client{db: db, http: &http.Client{Transport: publicTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Host != "www.okx.com" || request.Method != "GET" {
			t.Fatal("unexpected request")
		}
		var rows string
		switch request.URL.Path {
		case "/api/v5/public/instruments":
			rows = `[{"instId":"DEMO-USDT-SWAP","instType":"SWAP","instCategory":"3","state":"live","settleCcy":"USDT"}]`
		case "/api/v5/market/tickers":
			rows = `[{"instId":"DEMO-USDT-SWAP","last":"101","volCcy24h":"20","ts":"60000"}]`
		case "/api/v5/market/candles":
			rows = `[["60000","100","100","100","100","5","1","1","1"]]`
		default:
			t.Fatal("resource outside public list", request.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"code":"0","data":` + rows + `}`))}, nil
	})}}
	ctx := t.Context()
	if _, err := api.get(ctx, "other", nil); err == nil {
		t.Fatal("unknown resource allowed")
	}
	symbols, err := api.refreshUniverse(ctx)
	if err != nil || len(symbols) != 1 || symbols[0] != "DEMO-USDT-SWAP" {
		t.Fatal("cold start", symbols, err)
	}
	if err = api.setActive(symbols); err != nil {
		t.Fatal(err)
	}
	history := histories{}
	if err = api.warm(ctx, history, symbols); err != nil || len(history) != len(Bars) {
		t.Fatal("missing history", err)
	}
}

func replayDB(testingCase testing.TB) *sql.DB {
	testingCase.Helper()
	db, err := store.Open(filepath.Join(testingCase.TempDir(), "market.db"))
	if err != nil {
		testingCase.Fatal(err)
	}
	testingCase.Cleanup(func() { db.Close() })
	if err = initialize(testingCase.Context(), db); err != nil {
		testingCase.Fatal(err)
	}
	return db
}

func TestAtomicDaemonRestart(t *testing.T) {
	db := replayDB(t)
	if _, err := db.Exec(`INSERT INTO feed VALUES('demo','ready',1);
	INSERT INTO depth(symbol) VALUES('DEMO'); INSERT INTO active VALUES('DEMO');
	INSERT INTO events VALUES('keep','demo','DEMO',1,1,'{}');
	DROP TABLE webhook_deliveries;CREATE TABLE webhook_deliveries(broken TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := initialize(t.Context(), db); err == nil || !strings.Contains(err.Error(), "events") {
		t.Fatal("missing event init error", err)
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM feed").Scan(&count); err != nil || count != 1 {
		t.Fatal("partial reset", err)
	}
	if _, err := db.Exec("DROP TABLE webhook_deliveries"); err != nil {
		t.Fatal(err)
	}
	if err := initialize(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM depth)+(SELECT count(*) FROM active)+(SELECT count(*) FROM feed)`).Scan(&count); err != nil || count != 0 {
		t.Fatal("stale state", count, err)
	}
	if err := db.QueryRow("SELECT count(*) FROM events").Scan(&count); err != nil || count != 1 {
		t.Fatal("lost events", err)
	}
}

func candleRow(stamp int64, price, volume, closed int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`["%d","%d","%d","%d","%d","%d","1","1","%d"]`, stamp, price, price, price, price, volume, closed))
}

func TestReplayCandles(t *testing.T) {
	db := replayDB(t)
	var window, restart series
	save := func(target *series, received int64, rows ...json.RawMessage) error {
		return target.saveAt(db, "DEMO", "1m", rows, received)
	}
	first, second := candleRow(60000, 10, 1, 1), candleRow(120000, 11, 5, 0)
	if err := save(&window, 100, first, second, first, candleRow(120000, 99, 1, 0)); err != nil {
		t.Fatal(err)
	}
	before := window
	if before.current.last.Count != 2 || before.current.last.Close != 11 {
		t.Fatal("wrong duplicate selected")
	}
	if err := save(&window, 101, candleRow(120000, 80, 2, 0)); err != nil || window != before {
		t.Fatal("lower volume changed memory", err)
	}
	if err := save(&restart, 99, candleRow(120000, 90, 10, 1), candleRow(60000, 99, 1, 1)); err != nil || restart != before {
		t.Fatal("snapshot diverged", err)
	}
	if err := save(&restart, 102, candleRow(120000, 12, 5, 1), candleRow(240000, 13, 1, 1)); !errors.Is(err, errGap) || restart != before {
		t.Fatal("gap accepted", err)
	}
	var closed bool
	if err := db.QueryRow(`SELECT json_extract(body,'$.Closed') FROM candles WHERE ts=120000`).Scan(&closed); err != nil || closed {
		t.Fatal("gap partially committed", err)
	}
}

func tradeRow(id, count, size int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"tradeId":"%d","count":"%d","sz":"%d","px":"100","side":"buy","ts":"60000"}`, id, count, size))
}

func TestReplayTrades(t *testing.T) {
	db := replayDB(t)
	save := func(rows ...json.RawMessage) error { return saveRecords(db, "trades", "DEMO", rows, false) }
	if err := save(tradeRow(1, 1, 2), tradeRow(2, 1, 3), tradeRow(2, 2, 5), tradeRow(1, 1, 2), tradeRow(2, 2, 5)); err != nil {
		t.Fatal(err)
	}
	if err := save(tradeRow(4, 1, 2), tradeRow(3, 2, 4)); err == nil {
		t.Fatal("partial overlap accepted")
	}
	if err := save(tradeRow(5, 1, 2), tradeRow(6, 1, -1)); err == nil {
		t.Fatal("negative quantity accepted")
	}
	var count, qty int
	if err := db.QueryRow("SELECT count(*),sum(qty) FROM flow").Scan(&count, &qty); err != nil || count != 1 || qty != 5 {
		t.Fatal("double counted trade", count, qty, err)
	}
	for _, raw := range []string{`{"oi":"30"}`, `{"ts":"100","oi":"NaN"}`, `{"ts":"9223372036854775807","oi":"1"}`} {
		if err := saveRecords(db, "open-interest", "DEMO", []json.RawMessage{json.RawMessage(raw)}, false); err == nil {
			t.Fatal("invalid interest accepted")
		}
	}
}

func bookFrame(stamp, previous, next int64, levels int) depthUpdate {
	update := depthUpdate{Ts: strconv.FormatInt(stamp, 10), PrevSeqID: &previous, SeqID: &next, Bids: [][]string{}, Asks: [][]string{}}
	for index := range levels {
		update.Bids = append(update.Bids, []string{strconv.Itoa(100 - index), "1", "0", "1"})
		update.Asks = append(update.Asks, []string{strconv.Itoa(101 + index), "1", "0", "1"})
	}
	return update
}

func TestReplayDepth(t *testing.T) {
	api := client{db: replayDB(t)}
	now := time.Now()
	stamp := now.UnixMilli()
	book := &depthBook{}
	books := map[string]*depthBook{"DEMO": book}
	snapshot := func() {
		if err := book.apply("snapshot", bookFrame(stamp, -1, 1, 21), stamp); err != nil {
			t.Fatal(err)
		}
	}
	snapshot()
	update := bookFrame(stamp, 1, 2, 1)
	update.Bids[0][1] = "0"
	if err := book.apply("update", update, stamp); err != nil || book.bids[0].price != 99 {
		t.Fatal("invalid incremental deletion", err)
	}
	if _, err := api.db.Exec(`CREATE TRIGGER reject BEFORE INSERT ON depth BEGIN SELECT RAISE(ABORT,'forced'); END`); err != nil {
		t.Fatal(err)
	}
	if ready, err := api.flushDepth(t.Context(), books, now); err == nil || ready || !book.dirty || book.published {
		t.Fatal("failed write marked published")
	}
	if _, err := api.db.Exec("DROP TRIGGER reject"); err != nil {
		t.Fatal(err)
	}
	if ready, err := api.flushDepth(t.Context(), books, now); err != nil || !ready {
		t.Fatal("retry failed", err)
	}
	bad := bookFrame(stamp, 2, 3, 1)
	bad.Asks[0][1] = "NaN"
	if err := book.apply("update", bad, stamp); err == nil || book.ready(stamp) {
		t.Fatal("broken frame published")
	}
	if ready, err := api.flushDepth(t.Context(), books, now); err != nil || ready {
		t.Fatal("invalidated book not cleared", err)
	}
	var count int
	if err := api.db.QueryRow("SELECT count(*) FROM depth").Scan(&count); err != nil || count != 0 {
		t.Fatal("stale depth", err)
	}
	for _, frame := range []depthUpdate{bookFrame(stamp, 4, 5, 1), bookFrame(stamp, 1, 1, 1), bookFrame(stamp-1, 1, 2, 1)} {
		snapshot()
		if err := book.apply("update", frame, stamp); err == nil || book.ready(stamp) {
			t.Fatal("bad sequence accepted")
		}
		if err := book.apply("update", bookFrame(stamp, 1, 2, 1), stamp); err == nil {
			t.Fatal("missing snapshot accepted")
		}
	}
	snapshot()
	if !book.ready(stamp) || book.ready(stamp+16000) {
		t.Fatal("unexpected book freshness")
	}
}

func TestReplayDisconnect(t *testing.T) {
	api, err := newClient(replayDB(t), "")
	if err != nil {
		t.Fatal(err)
	}
	api.http.Transport.(*http.Transport).Proxy = nil
	if _, err = api.db.Exec(`INSERT INTO active VALUES('DEMO')`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	subscribed, drop := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upgrader := websocket.Upgrader{}
		socket, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer socket.Close()
		var subscription struct{ Args []struct{ InstID string } }
		if socket.ReadJSON(&subscription) != nil || len(subscription.Args) != 1 || subscription.Args[0].InstID != "DEMO" {
			t.Error("wrong subscription")
			return
		}
		select {
		case subscribed <- struct{}{}:
		case <-ctx.Done():
			return
		}
		select {
		case <-drop:
		case <-ctx.Done():
		}
	}))
	defer server.Close()
	done := make(chan struct{})
	go func() { defer close(done); api.followDepth(ctx, "ws"+strings.TrimPrefix(server.URL, "http")) }()
	defer func() { cancel(); <-done }()
	for attempt := range 2 {
		select {
		case <-subscribed:
		case <-ctx.Done():
			t.Fatal("missing resubscription")
		}
		var count int
		if err := api.db.QueryRow(`SELECT count(*) FROM depth`).Scan(&count); err != nil || count != 0 {
			t.Fatal("stale snapshot survived", err)
		}
		if attempt == 0 {
			if _, err := api.db.Exec(`INSERT INTO depth(symbol) VALUES('DEMO')`); err != nil {
				t.Fatal(err)
			}
			close(drop)
		}
	}
}

func TestReplayLong(t *testing.T) {
	if os.Getenv("TFF_REPLAY_LONG") != "1" {
		t.Skip("set TFF_REPLAY_LONG=1")
	}
	db := replayDB(t)
	var window series
	var book depthBook
	if err := book.apply("snapshot", bookFrame(60000, -1, 1, 20), 60000); err != nil {
		t.Fatal(err)
	}
	batch := make([]json.RawMessage, 256)
	for index := range 2048 {
		for offset := range batch {
			batch[offset] = tradeRow(index*len(batch)+offset+1, 1, 1)
		}
		if err := saveRecords(db, "trades", "DEMO", batch, false); err != nil {
			t.Fatal(err)
		}
		stamp := int64(index+1) * 60000
		if err := window.save(db, "DEMO", "1m", []json.RawMessage{candleRow(stamp, 100, 1, 1)}); err != nil {
			t.Fatal(err)
		}
		if err := book.apply("update", bookFrame(stamp, book.seq, book.seq+1, 1), stamp); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM flow").Scan(&count); err != nil || count != 524288 || window.current.last.Count != 2048 || book.seq != 2049 {
		t.Fatal("lost data", count, err)
	}
}

func BenchmarkReplayDepth(bench *testing.B) {
	var book depthBook
	if err := book.apply("snapshot", bookFrame(60000, -1, 1, 20), 60000); err != nil {
		bench.Fatal(err)
	}
	update := bookFrame(60000, 1, 2, 1)
	bench.ReportAllocs()
	for bench.Loop() {
		*update.PrevSeqID, *update.SeqID = book.seq, book.seq+1
		if err := book.apply("update", update, 60000); err != nil {
			bench.Fatal(err)
		}
	}
}
