package live

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"slices"
	"time"

	"github.com/gorilla/websocket"
)

var errDepthRotation = errors.New("depth pool changed")

func (api *client) depthSymbols(ctx context.Context) ([]string, error) {
	rows, err := api.db.QueryContext(ctx, `SELECT symbol FROM active ORDER BY symbol`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var symbols []string
	for rows.Next() {
		var symbol string
		if err = rows.Scan(&symbol); err != nil {
			return nil, err
		}
		symbols = append(symbols, symbol)
	}
	return symbols, rows.Err()
}

func (api *client) resetDepth(status string) error {
	if _, err := api.db.Exec(`DELETE FROM depth`); err != nil {
		return errors.Join(err, api.status("depth", "offline"))
	}
	return api.status("depth", status)
}

func (api *client) depthLoop(ctx context.Context) {
	api.followDepth(ctx, "wss://ws.okx.com/ws/v5/public")
}

func (api *client) followDepth(ctx context.Context, endpoint string) {
	defer func() {
		if err := api.resetDepth("stopped"); err != nil {
			log.Print("depth stop: ", err)
		}
	}()
	delay := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := api.resetDepth("waiting")
		if err == nil {
			err = api.runDepth(ctx, endpoint)
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errDepthRotation) {
			delay = time.Second
			continue
		}
		log.Print("depth retry: ", err)
		if err = api.resetDepth("offline"); err != nil {
			log.Print("depth reset: ", err)
		}
		if time.Since(start) > time.Minute {
			delay = time.Second
		}
		if !pause(ctx, delay) {
			return
		}
		delay = min(30*time.Second, delay*2)
	}
}

func (api *client) runDepth(ctx context.Context, endpoint string) error {
	symbols, err := api.depthSymbols(ctx)
	for err == nil && len(symbols) == 0 && pause(ctx, time.Second) {
		symbols, err = api.depthSymbols(ctx)
	}
	if err != nil || ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second, Proxy: api.http.Transport.(*http.Transport).Proxy}
	conn, response, err := dialer.DialContext(ctx, endpoint, nil)
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		return networkFailure("depth WS dial", err)
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	conn.SetReadLimit(8 << 20)
	books := make(map[string]*depthBook, len(symbols))
	var args []map[string]string
	for _, symbol := range symbols {
		books[symbol] = &depthBook{}
		args = append(args, map[string]string{"channel": "books", "instId": symbol})
	}
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err = conn.WriteJSON(map[string]any{"op": "subscribe", "args": args}); err != nil {
		return networkFailure("depth WS subscribe", err)
	}
	type packet struct {
		raw      []byte
		received int64
	}
	incoming := make(chan packet)
	var readFailure error
	done := make(chan struct{})
	defer close(done)
	go func() {
		defer close(incoming)
		for {
			conn.SetReadDeadline(time.Now().Add(27 * time.Second))
			_, raw, err := conn.ReadMessage()
			if err != nil {
				readFailure = networkFailure("depth WS read", err)
				return
			}
			select {
			case incoming <- packet{raw, time.Now().UnixMilli()}:
			case <-done:
				return
			}
		}
	}()
	start := time.Now()
	lastPing, lastStatus := start, start
	lastSeen := make(map[string]int64)
	status := "waiting"
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case item, open := <-incoming:
			if !open {
				return readFailure
			}
			if string(item.raw) == "pong" {
				continue
			}
			var msg struct {
				Event, Action string
				Arg           struct{ Channel, InstID string }
				Data          []depthUpdate
			}
			if json.Unmarshal(item.raw, &msg) != nil || msg.Arg.Channel != "books" || books[msg.Arg.InstID] == nil {
				return errors.New("invalid depth message")
			}
			if msg.Event == "subscribe" {
				continue
			}
			if msg.Event != "" || len(msg.Data) != 1 {
				return errors.New("unexpected depth event")
			}
			if err = books[msg.Arg.InstID].apply(msg.Action, msg.Data[0], item.received); err != nil {
				return err
			}
			lastSeen[msg.Arg.InstID] = item.received
		case <-tick.C:
			active, err := api.depthSymbols(ctx)
			if err != nil {
				return err
			}
			if !slices.Equal(active, symbols) {
				return errDepthRotation
			}
			now := time.Now()
			for _, symbol := range symbols {
				seen := lastSeen[symbol]
				if seen == 0 && now.Sub(start) > 12*time.Second || seen != 0 && now.UnixMilli()-seen > 75000 {
					return errors.New("depth symbol timeout")
				}
			}
			if now.Sub(lastPing) >= 12*time.Second {
				conn.SetWriteDeadline(now.Add(4 * time.Second))
				if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
					return networkFailure("depth WS ping", err)
				}
				lastPing = now
			}
			ready, err := api.flushDepth(ctx, books, now)
			if err != nil {
				return err
			}
			next := "waiting"
			if ready {
				next = "ready"
			}
			if status != next || now.Sub(lastStatus) >= 5*time.Second {
				if err = api.status("depth", next); err != nil {
					return err
				}
				status, lastStatus = next, now
			}
		}
	}
}
