package events

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"database/sql"
	_ "modernc.org/sqlite"
)

func ensureSchema(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := Init(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func TestDeliverOnePostsSignedEvent(t *testing.T) {
	root := t.TempDir()
	db, err := sql.Open("sqlite", filepath.Join(root, "market.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := ensureSchema(db); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"rule_id":"watch","value":42}`)
	secret := "test-secret"
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("X-TFF-Event-ID") != "event" {
			t.Error("missing event ID on legacy delivery")
		}
		gotBody, err := io.ReadAll(request.Body)
		if err != nil {
			t.Error(err)
		}
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(gotBody)
		if request.Header.Get("X-TFF-Signature") != hex.EncodeToString(mac.Sum(nil)) {
			t.Error("invalid signature")
		}
		if string(gotBody) != string(body) {
			t.Errorf("body = %s", gotBody)
		}
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	route := webhookRoute{ID: "test", URL: server.URL, Secret: secret, Enabled: true}
	if err := writeJSON(routePath(root), []webhookRoute{route}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO events VALUES('event','CUSTOM_RULE','AAPL-USDT-SWAP',1,1,?)`, string(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO webhook_deliveries(event_id,route_id,route_key,due) VALUES('event','test',?,0)`, route.key()); err != nil {
		t.Fatal(err)
	}
	if err := deliverRoute(context.Background(), db, route, server.Client(), 1); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.QueryRow(`SELECT status FROM webhook_deliveries WHERE event_id='event'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "sent" {
		t.Fatalf("status = %s", status)
	}
}

func TestPoolEventSnapshot(t *testing.T) {
	root := t.TempDir()
	db, err := sql.Open("sqlite", filepath.Join(root, "market.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := ensureSchema(db); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE active(symbol TEXT); INSERT INTO active VALUES('AAPL-USDT-SWAP');
	CREATE TABLE candles(symbol TEXT,bar TEXT,ts INTEGER,received INTEGER,body TEXT);
	INSERT INTO candles VALUES('AAPL-USDT-SWAP','1m',3600000,3600000,'{"TS":3600000,"Open":10,"Low":10,"High":12,"Close":10}'),
	('AAPL-USDT-SWAP','15m',3600000,3600000,'{"TS":3600000,"Open":10,"Low":10,"High":12,"Close":10}');`)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(rulePath(root), []customRule{
		{ID: "other", Symbol: "POOL", Expr: `close("15m") > 20`, Enabled: true},
		{ID: "watch", Symbol: "POOL", Expr: `close("1m") > 11`, Enabled: true},
	}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var cache ruleCache
	if err := cache.poll(ctx, db, db, root, 3601000); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE candles SET body=json_set(body,'$.Close',12) WHERE bar='1m'`); err != nil {
		t.Fatal(err)
	}
	if err := cache.poll(ctx, db, db, root, 3602000); err != nil {
		t.Fatal(err)
	}
	var id, raw string
	if err := db.QueryRow(`SELECT id,details FROM events`).Scan(&id, &raw); err != nil {
		t.Fatal(err)
	}
	var payload struct {
		ID       string `json:"event_id"`
		Symbol   string
		Observed int64 `json:"observed_ms"`
		Candles  map[string]struct {
			Close  float64
			Closed bool
		}
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatal(err)
	}
	bar := payload.Candles["1m"]
	if payload.ID != id || payload.Symbol != "AAPL-USDT-SWAP" || payload.Observed != 3602000 || len(payload.Candles) != 1 || bar.Close != 12 || bar.Closed {
		t.Fatal(raw)
	}
	route := webhookRoute{ID: "test", URL: "bad://example.invalid/private-token", Enabled: true}
	if err := writeJSON(routePath(root), []webhookRoute{route}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO webhook_deliveries(event_id,route_id,route_key,due) VALUES(?,'test',?,0)`, id, route.key()); err != nil {
		t.Fatal(err)
	}
	err = deliverRoute(ctx, db, route, http.DefaultClient, 3602001)
	if err == nil || strings.Contains(err.Error(), "private-token") {
		t.Fatal("unsafe transport error")
	}
	var stored string
	if err := db.QueryRow(`SELECT last_error FROM webhook_deliveries`).Scan(&stored); err != nil || strings.Contains(stored, "private-token") {
		t.Fatal("unsafe stored error")
	}
}
