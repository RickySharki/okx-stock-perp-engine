package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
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
	history := histories{}
	var pending []frame
	remaining := len(source.args)
	for remaining > 0 {
		var message frame
		conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		if conn.ReadJSON(&message) != nil {
			return errors.New("subscription interrupted")
		}
		switch message.Event {
		case "subscribe":
			remaining--
		case "error":
			return fmt.Errorf("subscription error %s", message.Code)
		default:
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
	if api.catalysts != nil {
		api.observeMarket(message, channel, symbol)
	}
	return saveRecords(api.db, channel, symbol, message.Data, false)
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
			if len(item.Bids) == 0 || len(item.Asks) == 0 {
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

func Daemon(ctx context.Context, db *sql.DB, dataDir string) error {
	api, err := newClient(db, "")
	if err != nil {
		return err
	}
	defer api.http.CloseIdleConnections()
	if _, err = db.Exec(schema + broadSchema + depthSchema + feedHistorySchema + `
	DELETE FROM feed; DELETE FROM live; DELETE FROM depth; DELETE FROM broad;`); err != nil {
		return err
	}
	var group sync.WaitGroup
	root := dataDir
	api.catalysts = catalyst.New()
	group.Go(func() { api.catalysts.Run(ctx, db, api.http, api.secAgent) })
	group.Go(func() { contextfeed.Run(ctx, db, api.http) })
	group.Go(func() { sentiment.Run(ctx, db, api.http) })
	group.Go(func() { events.Run(ctx, db, root) })
	group.Go(func() { events.Deliver(ctx, db, root) })
	group.Go(func() { api.rotate(ctx) })
	group.Go(func() { api.depthLoop(ctx) })
	group.Go(func() { api.broadLoop(ctx) })
	timer := time.NewTicker(15 * time.Second)
	defer timer.Stop()
	for ctx.Err() == nil {
		_, _ = db.Exec("DELETE FROM oi_history WHERE ts<?", time.Now().Add(-25*time.Hour).UnixMilli())
		_, _ = db.Exec("DELETE FROM flow WHERE ts<?", time.Now().Add(-6*time.Minute).UnixMilli())
		_, _ = db.Exec("DELETE FROM journal WHERE received<?", time.Now().AddDate(0, 0, -7).UnixMilli())
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	group.Wait()
	_, err = db.Exec("UPDATE feed SET status='stopped',ts=?", time.Now().UnixMilli())
	return err
}
