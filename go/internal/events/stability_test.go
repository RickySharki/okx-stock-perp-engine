package events

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"trade/shadow/internal/store"
)

func eventDB(t *testing.T, root string) *sql.DB {
	t.Helper()
	db, err := store.Open(databasePath(root))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err = ensureSchema(db); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestConcurrentConfigLimits(t *testing.T) {
	root := t.TempDir()
	for _, route := range []bool{false, true} {
		path, limit := rulePath(root), maxRules
		if route {
			path, limit = routePath(root), maxRoutes
		}
		add := func(index int) error {
			args := []string{"add", "--id", fmt.Sprint(index)}
			if route {
				return webhookCommand(root, append(args, "--url", "https://example.invalid"), io.Discard)
			}
			return ruleCommand(t.Context(), root, append(args, "-s", "DEMO", "--expr", "last > 0"), io.Discard)
		}
		var group sync.WaitGroup
		for index := range limit {
			group.Go(func() {
				if err := add(index); err != nil {
					t.Error(err)
				}
			})
		}
		group.Wait()
		before, err := os.ReadFile(path)
		var entries []json.RawMessage
		if err != nil || json.Unmarshal(before, &entries) != nil || len(entries) != limit {
			t.Fatal("lost configuration", len(entries), err)
		}
		if err = add(limit); err == nil {
			t.Fatal("accepted excess entry")
		}
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatal("limit damaged configuration", err)
		}
	}
}

func TestRuleReloadAndRecovery(t *testing.T) {
	root := t.TempDir()
	eventDB(t, root)
	ctx := t.Context()
	for _, name := range []string{"-s", "--symbol"} {
		var output bytes.Buffer
		if err := ruleCommand(ctx, root, []string{"test", name, "demo", "--expr", "last > 1"}, &output); err != nil || !bytes.Contains(output.Bytes(), []byte("DEMO-USDT-SWAP")) {
			t.Fatal(output.String(), err)
		}
	}
	if _, err := os.Stat(rulePath(root)); !os.IsNotExist(err) {
		t.Fatal("test persisted a rule")
	}
	if err := ruleCommand(ctx, root, []string{"add", "--id", "demo", "-s", "DEMO", "--expr", "last > 1"}, io.Discard); err != nil {
		t.Fatal(err)
	}
	var cache ruleCache
	first, err := cache.load(root)
	if err != nil || len(first) != 1 {
		t.Fatal(err)
	}
	again, err := cache.load(root)
	if err != nil || again[0].condition != first[0].condition {
		t.Fatal("recompiled unchanged rules")
	}
	if err = os.WriteFile(rulePath(root), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	fallback, err := cache.load(root)
	if err == nil || len(fallback) != 1 || fallback[0].condition != first[0].condition {
		t.Fatal("lost last valid rules")
	}
	if err = ruleCommand(ctx, root, []string{"clear"}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if list, err := cache.load(root); err != nil || len(list) != 0 {
		t.Fatal("clear ignored", err)
	}
}

func queued(id string) change {
	return change{stateID: id, eventID: id, symbol: "DEMO", body: `{"event_id":"` + id + `"}`}
}

func TestRouteReplacementAndMigration(t *testing.T) {
	root := t.TempDir()
	db, err := store.Open(databasePath(root))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TABLE webhook_deliveries(event_id TEXT,route_id TEXT,status TEXT DEFAULT 'pending',attempts INTEGER DEFAULT 0,due INTEGER,last_error TEXT DEFAULT '',PRIMARY KEY(event_id,route_id));
	INSERT INTO webhook_deliveries(event_id,route_id,due) VALUES('legacy','demo',0)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = ensureSchema(db); err != nil {
			t.Fatal(err)
		}
	}
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) { requests.Add(1) }))
	defer server.Close()
	config := func(args ...string) webhookRoute {
		t.Helper()
		if err := webhookCommand(root, args, io.Discard); err != nil {
			t.Fatal(err)
		}
		routes, err := readRoutes(root)
		if err != nil {
			t.Fatal(err)
		}
		if len(routes) == 0 {
			return webhookRoute{}
		}
		return routes[0]
	}
	add := []string{"add", "--id", "demo", "--url", server.URL}
	old := config(add...)
	if err = persist(t.Context(), db, []change{queued("old")}, []webhookRoute{old}, 1); err != nil {
		t.Fatal(err)
	}
	config("del", "--id", "demo")
	replacement := config(add...)
	edited := old
	edited.URL += "/other"
	for _, route := range []webhookRoute{replacement, edited} {
		if route.key() == old.key() {
			t.Fatal("reused identity")
		}
		if err := deliverRoute(t.Context(), db, route, server.Client(), 2); err != nil {
			t.Fatal(err)
		}
	}
	if err = retireRoutes(t.Context(), db, []webhookRoute{replacement}); err != nil {
		t.Fatal(err)
	}
	var disabled int
	if err = db.QueryRow("SELECT count(*) FROM webhook_deliveries WHERE status='disabled'").Scan(&disabled); err != nil || disabled != 2 || requests.Load() != 0 {
		t.Fatal("unsafe delivery", disabled, requests.Load(), err)
	}
}

func TestOutboxRollbackPendingAndOverflow(t *testing.T) {
	root := t.TempDir()
	db := eventDB(t, root)
	routes := []webhookRoute{{ID: "first", Enabled: true}, {ID: "second", Enabled: true}}
	ctx := t.Context()
	if _, err := db.Exec(`CREATE TRIGGER reject BEFORE INSERT ON webhook_deliveries BEGIN SELECT RAISE(ABORT,'forced'); END`); err != nil {
		t.Fatal(err)
	}
	if err := persist(ctx, db, []change{queued("old")}, routes, 1); err == nil {
		t.Fatal("delivery failure ignored")
	}
	var count int
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM events)+(SELECT count(*) FROM rule_state)`).Scan(&count); err != nil || count != 0 {
		t.Fatal("partial transaction", count, err)
	}
	if _, err := db.Exec("DROP TRIGGER reject"); err != nil {
		t.Fatal(err)
	}
	for index, id := range []string{"old", "new"} {
		if err := persist(ctx, db, []change{queued(id)}, routes, int64(index)); err != nil {
			t.Fatal(err)
		}
	}
	var output bytes.Buffer
	if err := eventCommand(ctx, root, []string{"--pending", "-n", "2"}, &output); err != nil {
		t.Fatal(err)
	}
	if bytes.Count(output.Bytes(), []byte("\n")) != 2 || !bytes.Contains(output.Bytes(), []byte(`"id":"old"`)) || !bytes.Contains(output.Bytes(), []byte(`"id":"new"`)) {
		t.Fatal(output.String())
	}
	if _, err := db.Exec(`WITH RECURSIVE ids(num) AS (SELECT 1 UNION ALL SELECT num+1 FROM ids WHERE num<?)
	INSERT INTO webhook_deliveries(event_id,route_id,route_key,due) SELECT num,'first',?,1 FROM ids`, maxPendingPerRoute-2, routes[0].key()); err != nil {
		t.Fatal(err)
	}
	if err := persist(ctx, db, []change{queued("full")}, routes, 3); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM webhook_deliveries WHERE event_id='full' AND ((route_id='first' AND status='overflow') OR (route_id='second' AND status='pending'))`).Scan(&count); err != nil || count != 2 {
		t.Fatal("overflow spread to another route", count, err)
	}
}

func TestDeliveryRetryRestart(t *testing.T) {
	root := t.TempDir()
	db := eventDB(t, root)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil || string(body) != queued("stable").body || request.Header.Get("X-TFF-Event-ID") != "stable" {
			t.Error("message changed", err)
		}
		if requests.Add(1) == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	route := webhookRoute{ID: "test", URL: server.URL, Enabled: true}
	if err := persist(t.Context(), db, []change{queued("stable")}, []webhookRoute{route}, 1); err != nil {
		t.Fatal(err)
	}
	deliver := func(now int64) error { return deliverRoute(t.Context(), db, route, server.Client(), now) }
	if deliver(1) == nil || deliver(1000) != nil || requests.Load() != 1 {
		t.Fatal("retry delay not respected")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = eventDB(t, root)
	if deliver(100000) != nil || deliver(100001) != nil || requests.Load() != 2 {
		t.Fatal("lost or repeated delivery", requests.Load())
	}
}

func TestDeliveryIsolation(t *testing.T) {
	root := t.TempDir()
	db := eventDB(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	slow, fast := make(chan struct{}, 2), make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/slow" {
			slow <- struct{}{}
			<-ctx.Done()
		} else {
			fast <- struct{}{}
		}
	}))
	defer server.Close()
	routes := []webhookRoute{{ID: "slow", URL: server.URL + "/slow", Enabled: true}, {ID: "fast", URL: server.URL + "/fast", Enabled: true}}
	if err := writeJSON(routePath(root), routes); err != nil {
		t.Fatal(err)
	}
	if err := persist(ctx, db, []change{queued("demo")}, routes, 1); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); Deliver(ctx, db, root) }()
	defer func() { cancel(); <-done }()
	for _, arrived := range []chan struct{}{slow, fast} {
		select {
		case <-arrived:
		case <-ctx.Done():
			t.Fatal("route blocked")
		}
	}
}

func BenchmarkRuleReload(bench *testing.B) {
	root := bench.TempDir()
	list := make([]customRule, maxRules)
	for index := range list {
		list[index] = customRule{ID: fmt.Sprint(index), Symbol: "POOL", Expr: `last > ema("15m", 20)`}
	}
	if err := writeJSON(rulePath(root), list); err != nil {
		bench.Fatal(err)
	}
	var cache ruleCache
	if _, err := cache.load(root); err != nil {
		bench.Fatal(err)
	}
	bench.ReportAllocs()
	for bench.Loop() {
		if _, err := cache.load(root); err != nil {
			bench.Fatal(err)
		}
	}
}

func TestRuleToWebhook(t *testing.T) {
	root := t.TempDir()
	db := eventDB(t, root)
	ctx := t.Context()
	reader, err := sql.Open("sqlite", "file:"+databasePath(root)+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err = db.Exec(`CREATE TABLE candles(symbol,bar,ts,received,body);
	INSERT INTO candles VALUES('DEMO-USDT-SWAP','1m',60000,60000,'{"TS":60000,"Open":10,"Close":10,"Low":10,"High":12}')`); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		var body struct {
			ID     string `json:"event_id"`
			Symbol string
		}
		if json.NewDecoder(request.Body).Decode(&body) != nil || body.ID == "" || body.ID != request.Header.Get("X-TFF-Event-ID") || body.Symbol != "DEMO-USDT-SWAP" {
			t.Error("bad event payload")
		}
	}))
	defer server.Close()
	if err = webhookCommand(root, []string{"add", "--id", "one", "--url", server.URL}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err = ruleCommand(ctx, root, []string{"add", "--id", "cross", "-s", "DEMO", "--expr", `close("1m") > 11`}, io.Discard); err != nil {
		t.Fatal(err)
	}
	var cache ruleCache
	if err = cache.poll(ctx, db, reader, root, 61000); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`UPDATE candles SET body=json_set(body,'$.Close',12)`); err != nil {
		t.Fatal(err)
	}
	for _, stamp := range []int64{62000, 63000} {
		if err = new(ruleCache).poll(ctx, db, reader, root, stamp); err != nil {
			t.Fatal(err)
		}
	}
	routes, err := refreshRoutes(ctx, db, root)
	if err != nil || len(routes) != 1 {
		t.Fatal(err)
	}
	for range 2 {
		if err = deliverRoute(ctx, db, routes[0], server.Client(), 64000); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatal("expected exactly one edge", calls.Load())
	}
}
