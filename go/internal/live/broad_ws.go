package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

type broadArg struct {
	Channel string `json:"channel"`
	InstId  string `json:"instId"`
}

type broadFrame struct {
	Event, Code string
	Arg         broadArg
	Data        []broadTick
	received    int64
}

func readBroad(ctx context.Context, conn *websocket.Conn, frames chan<- broadFrame) {
	defer close(frames)
	conn.SetReadLimit(256 << 10)
	for {
		conn.SetReadDeadline(time.Now().Add(28 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		msg := broadFrame{received: time.Now().UnixMilli()}
		if string(raw) != "pong" && json.Unmarshal(raw, &msg) != nil {
			return
		}
		select {
		case frames <- msg:
		case <-ctx.Done():
			return
		}
	}
}

type broadSubscriptions struct {
	wanted, subscribed, waiting map[string]bool
	op                          string
	deadline                    time.Time
	requests                    int
}

func (subs *broadSubscriptions) advance(conn *websocket.Conn) error {
	if len(subs.waiting) > 0 {
		if time.Now().After(subs.deadline) {
			return errors.New("broad subscription timeout")
		}
		return nil
	}
	if subs.op == "ready" {
		return nil
	}
	args := make([]broadArg, 0, 100)
	for _, op := range []string{"unsubscribe", "subscribe"} {
		from, exclude := subs.subscribed, subs.wanted
		if op == "subscribe" {
			from, exclude = exclude, from
		}
		for symbol := range from {
			if !exclude[symbol] {
				args = append(args, broadArg{"tickers", symbol})
				if len(args) == cap(args) {
					break
				}
			}
		}
		if len(args) == 0 {
			continue
		}
		if subs.requests >= 480 {
			return errors.New("broad subscription budget exhausted")
		}
		conn.SetWriteDeadline(time.Now().Add(4 * time.Second))
		if err := conn.WriteJSON(map[string]any{"op": op, "args": args}); err != nil {
			return err
		}
		subs.requests++
		subs.op = op
		subs.deadline = time.Now().Add(12 * time.Second)
		for _, arg := range args {
			subs.waiting[arg.InstId] = true
		}
		return nil
	}
	subs.op = "ready"
	return nil
}

func (subs *broadSubscriptions) accept(msg broadFrame, pending map[string]broadQuote) (int64, error) {
	symbol := msg.Arg.InstId
	switch msg.Event {
	case "error", "notice":
		return 0, fmt.Errorf("broad WS %s %d", msg.Event, millis(msg.Code))
	case "subscribe", "unsubscribe":
		if msg.Arg.Channel == "tickers" && msg.Event == subs.op && subs.waiting[symbol] {
			delete(subs.waiting, symbol)
			if msg.Event == "subscribe" {
				subs.subscribed[symbol] = true
			} else {
				delete(subs.subscribed, symbol)
			}
		}
		return 0, nil
	}
	if msg.Arg.Channel != "tickers" || !subs.wanted[symbol] {
		return 0, nil
	}
	var newest int64
	for _, tick := range msg.Data {
		if tick.InstId != symbol {
			continue
		}
		if quote, ok := tick.quote(msg.received); ok && quote.ts >= pending[symbol].ts {
			pending[symbol] = quote
			newest = max(newest, quote.ts)
		}
	}
	return newest, nil
}

func (api *client) broadConnect(ctx context.Context, symbols map[string]bool) error {
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	if transport, ok := api.http.Transport.(*http.Transport); ok {
		dialer.Proxy = transport.Proxy
	}
	conn, resp, err := dialer.DialContext(ctx, "wss://ws.okx.com/ws/v5/public", nil)
	if err != nil {
		if resp != nil {
			resp.Body.Close()
		}
		return errors.New("broad WS dial failed")
	}
	return api.broadSession(ctx, conn, symbols)
}

func (api *client) broadSession(ctx context.Context, conn *websocket.Conn, symbols map[string]bool) error {
	defer conn.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	frames := make(chan broadFrame, 256)
	go readBroad(ctx, conn, frames)
	subs := broadSubscriptions{wanted: symbols, subscribed: make(map[string]bool), waiting: make(map[string]bool)}
	pending := make(map[string]broadQuote, len(symbols))
	control := time.NewTicker(500 * time.Millisecond)
	defer control.Stop()
	flush := time.NewTicker(time.Second)
	defer flush.Stop()
	refresh := time.NewTicker(10 * time.Second)
	defer refresh.Stop()
	prune := true
	lastMessage := time.Now()
	var newest int64
	var pinged bool
	started := time.Now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-frames:
			if !ok {
				return errors.New("broad WS disconnected")
			}
			lastMessage, pinged = time.Now(), false
			stamp, err := subs.accept(msg, pending)
			if err != nil {
				return err
			}
			newest = max(newest, stamp)
		case <-control.C:
			if !pinged && time.Since(lastMessage) >= 15*time.Second {
				conn.SetWriteDeadline(time.Now().Add(4 * time.Second))
				if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
					return err
				}
				pinged = true
			}
			if err := subs.advance(conn); err != nil {
				return err
			}
		case <-refresh.C:
			wanted, err := api.broadSymbols(ctx)
			if err != nil {
				return err
			}
			if len(wanted) == 0 {
				return errors.New("empty stock universe")
			}
			if !maps.Equal(subs.wanted, wanted) {
				subs.wanted, prune = wanted, true
				if subs.op == "ready" {
					subs.op = ""
				}
			}
		case <-flush.C:
			status := "ready"
			if len(subs.waiting) > 0 || !maps.Equal(subs.subscribed, subs.wanted) {
				status = "subscribing"
			} else if time.Now().UnixMilli()-newest > 30000 {
				status = "stale"
			}
			if err := api.flushBroad(ctx, pending, status, prune); err != nil {
				return err
			}
			if status == "stale" && time.Since(started) > 35*time.Second {
				return errors.New("broad quotes stalled")
			}
			clear(pending)
			prune = false
		}
	}
}
