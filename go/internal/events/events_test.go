package events

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"database/sql"
	_ "modernc.org/sqlite"
)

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
	if err := writeJSON(routePath(root), []webhookRoute{{ID: "test", URL: server.URL, Secret: secret, Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO events VALUES('event','CUSTOM_RULE','AAPL-USDT-SWAP',1,1,?)`, string(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO webhook_deliveries(event_id,route_id,due) VALUES('event','test',0)`); err != nil {
		t.Fatal(err)
	}
	if err := deliverOne(context.Background(), db, root, server.Client(), 1); err != nil {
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
