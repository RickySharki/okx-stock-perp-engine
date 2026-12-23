package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"trade/shadow/internal/catalyst"
	"trade/shadow/internal/contextfeed"
	"trade/shadow/internal/events"
	"trade/shadow/internal/sentiment"

	"github.com/gorilla/websocket"
)

type feed struct {
	name, endpoint string
	args           []map[string]string
}

func marketFeeds(symbols []string, suffix string) []feed {
	public := feed{name: "public" + suffix, endpoint: "public"}
	business := feed{name: "business" + suffix, endpoint: "business"}
	for _, symbol := range symbols {
		for _, channel := range []string{"tickers", "books5", "trades", "open-interest", "mark-price", "funding-rate"} {
			public.args = append(public.args, map[string]string{"channel": channel, "instId": symbol})
		}
		for interval := range Bars {
			business.args = append(business.args, map[string]string{"channel": "candle" + interval, "instId": symbol})
		}
	}
	return []feed{public, business}
}

func (api *client) status(name, status string) error {
	_, err := api.db.Exec("INSERT OR REPLACE INTO feed VALUES(?,?,?)", name, status, time.Now().UnixMilli())
	return err
}

func (api *client) connect(ctx context.Context, source feed) error {
	if len(source.args) == 0 {
		return nil
	}
	transport, _ := api.http.Transport.(*http.Transport)
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	if transport != nil {
		dialer.Proxy = transport.Proxy
	}
	conn, response, err := dialer.DialContext(ctx, "wss://ws.okx.com/ws/v5/"+source.endpoint, nil)
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		return errors.New("WS dial failed")
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	conn.SetReadLimit(8 << 20)
	conn.SetWriteDeadline(time.Now().Add(8 * time.Second))
	if conn.WriteJSON(map[string]any{"op": "subscribe", "args": source.args}) != nil {
		return errors.New("subscribe failed")
	}
	heartbeat, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	go keepAlive(heartbeat, conn)
	history := histories{}
	var pending []frame
	remaining := len(source.args)
	deadline := time.Now().Add(30 * time.Second)
	pendingBytes := 0
	for remaining > 0 {
		var message frame
		conn.SetReadDeadline(deadline)
		_, raw, err := conn.ReadMessage()
		if err == nil && string(raw) == "pong" {
			continue
		}
		if err != nil || json.Unmarshal(raw, &message) != nil {
			return errors.New("subscription interrupted")
		}
		switch message.Event {
		case "subscribe":
			remaining--
		case "error":
			return fmt.Errorf("subscription error %s", message.Code)
		default:
			pendingBytes += len(raw)
			if len(pending) >= 2048 || pendingBytes > 16<<20 {
				return errors.New("subscription backlog exceeded")
			}
			message.arrival = time.Now()
			pending = append(pending, message)
		}
	}
	for _, symbol := range symbolsIn(source.args) {
		if strings.HasPrefix(source.name, "business") {
			if err := api.warm(ctx, history, []string{symbol}); err != nil {
				return err
			}
		}
	}
	for _, message := range pending {
		if err := api.apply(message, history); err != nil {
			return err
		}
	}
	if err := api.status(source.name, "ready"); err != nil {
		return err
	}
	refresh := time.Now()
	for {
		conn.SetReadDeadline(time.Now().Add(27 * time.Second))
		_, raw, err := conn.ReadMessage()
		arrival := time.Now()
		if err != nil {
			return errors.New("WS disconnected")
		}
		if time.Since(refresh) > 5*time.Second {
			if err := api.status(source.name, "ready"); err != nil {
				return err
			}
			refresh = time.Now()
		}
		if string(raw) == "pong" {
			continue
		}
		message := frame{arrival: arrival}
		if json.Unmarshal(raw, &message) != nil {
			return errors.New("invalid WS frame")
		}
		if err := api.apply(message, history); err != nil {
			return err
		}
	}
}

func keepAlive(ctx context.Context, conn *websocket.Conn) {
	ticker := time.NewTicker(12 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			conn.SetWriteDeadline(time.Now().Add(4 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
				conn.Close()
				return
			}
		}
	}
}

func symbolsIn(args []map[string]string) []string {
	var symbols []string
	for _, arg := range args {
		if symbol := arg["instId"]; symbol != "" && !slices.Contains(symbols, symbol) {
			symbols = append(symbols, symbol)
		}
	}
	return symbols
}

func (api *client) apply(message frame, history histories) error {
	if message.Event == "error" || message.Event == "notice" {
		return fmt.Errorf("WS event %s", message.Code)
	}
	if len(message.Data) == 0 {
		return nil
	}
	channel, symbol := message.Arg["channel"], message.Arg["instId"]
	if interval, ok := strings.CutPrefix(channel, "candle"); ok {
		window := history[symbol+interval]
		if window == nil {
			return errors.New("unknown candle series")
		}
		return window.save(api.db, symbol, interval, message.Data)
	}
	if channel == "liquidation-orders" {
		for _, row := range message.Data {
			var item struct {
				InstId  string
				Details []json.RawMessage
			}
			if json.Unmarshal(row, &item) != nil {
				return errors.New("invalid liquidation")
			}
			if err := saveRecords(api.db, channel, item.InstId, item.Details, false); err != nil {
				return err
			}
		}
		return nil
	}
	if err := saveRecords(api.db, channel, symbol, message.Data, false); err != nil {
		return err
	}
	if api.catalysts != nil {
		api.observeMarket(message, channel, symbol)
	}
	return nil
}

func (api *client) observeMarket(message frame, channel, symbol string) {
	switch channel {
	case "tickers", "books5", "trades", "open-interest":
	default:
		return
	}
	for _, raw := range message.Data {
		var item struct {
			Ts, Last, Oi, TradeId, Px, Sz, Side string
			Bids, Asks                          [][]string
		}
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		tick := catalyst.Tick{Received: message.arrival.UnixMilli(), Stamp: millis(item.Ts)}
		switch channel {
		case "tickers":
			tick.Last = number(item.Last)
		case "books5":
			if len(item.Bids) == 0 || len(item.Asks) == 0 || len(item.Bids[0]) == 0 || len(item.Asks[0]) == 0 {
				continue
			}
			tick.Bid, tick.Ask = number(item.Bids[0][0]), number(item.Asks[0][0])
		case "open-interest":
			tick.OI = number(item.Oi)
		case "trades":
			if item.Side != "buy" && item.Side != "sell" {
				continue
			}
			tick.TradeID, tick.Price, tick.Quantity = millis(item.TradeId), number(item.Px), number(item.Sz)
			if item.Side == "sell" {
				tick.Quantity = -tick.Quantity
			}
		}
		api.catalysts.Observe(symbol, tick)
	}
}

func initialize(ctx context.Context, db *sql.DB) error {
	return setup(ctx, db, true)
}

func InitSchema(ctx context.Context, db *sql.DB) error {
	return setup(ctx, db, false)
}

func setup(ctx context.Context, db *sql.DB, reset bool) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(schema + broadSchema + depthSchema + feedHistorySchema + `
	CREATE INDEX IF NOT EXISTS journal_received ON journal(received);`); err != nil {
		return fmt.Errorf("market tables: %w", err)
	}
	if reset {
		if _, err = tx.Exec(`DELETE FROM feed; DELETE FROM live; DELETE FROM depth; DELETE FROM broad; DELETE FROM active;`); err != nil {
			return fmt.Errorf("market reset: %w", err)
		}
	}
	if err = events.Init(tx); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err = contextfeed.Init(ctx, tx); err != nil {
		return fmt.Errorf("context: %w", err)
	}
	if err = catalyst.Init(tx); err != nil {
		return fmt.Errorf("catalyst: %w", err)
	}
	if err = sentiment.Init(tx); err != nil {
		return fmt.Errorf("sentiment: %w", err)
	}
	return tx.Commit()
}

func Daemon(ctx context.Context, db *sql.DB, dataDir string) error {
	api, err := newClient(db, "")
	if err != nil {
		return err
	}
	defer api.http.CloseIdleConnections()
	if err = initialize(ctx, db); err != nil {
		return err
	}
	reader, err := sql.Open("sqlite", "file:"+filepath.Join(dataDir, "market.db")+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	defer reader.Close()
	reader.SetMaxOpenConns(1)
	if err = reader.PingContext(ctx); err != nil {
		return fmt.Errorf("rule reader: %w", err)
	}
	var group sync.WaitGroup
	root := dataDir
	api.catalysts = catalyst.New()
	group.Go(func() { api.catalysts.Run(ctx, db, api.http, api.secAgent) })
	group.Go(func() { contextfeed.Run(ctx, db, api.http) })
	group.Go(func() { sentiment.Run(ctx, db, api.http) })
	group.Go(func() { events.Run(ctx, db, reader, root) })
	group.Go(func() { events.Deliver(ctx, db, root) })
	group.Go(func() { api.rotate(ctx) })
	group.Go(func() { api.depthLoop(ctx) })
	group.Go(func() { api.broadLoop(ctx) })
	timer := time.NewTicker(15 * time.Second)
	defer timer.Stop()
	for ctx.Err() == nil {
		for query, age := range map[string]time.Duration{
			"DELETE FROM oi_history WHERE ts<?":    25 * time.Hour,
			"DELETE FROM flow WHERE ts<?":          6 * time.Minute,
			"DELETE FROM journal WHERE received<?": 7 * 24 * time.Hour,
		} {
			if _, err := db.ExecContext(ctx, query, time.Now().Add(-age).UnixMilli()); err != nil && ctx.Err() == nil {
				log.Print("market cleanup: ", err)
			}
		}
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	group.Wait()
	_, err = db.Exec("UPDATE feed SET status='stopped',ts=?", time.Now().UnixMilli())
	return err
}
