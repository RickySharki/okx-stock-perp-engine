package contextfeed

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"math"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

func decode(payload []byte) (quote, error) {
	var item quote
	data := make([]byte, base64.StdEncoding.DecodedLen(len(payload)))
	length, err := base64.StdEncoding.Decode(data, payload)
	if err != nil {
		return item, invalid
	}
	data = data[:length]
	for len(data) > 0 {
		tag, count := binary.Uvarint(data)
		if count <= 0 || tag < 8 {
			return item, invalid
		}
		data = data[count:]
		switch tag & 7 {
		case 0:
			value, size := binary.Uvarint(data)
			if size <= 0 {
				return item, invalid
			}
			if tag == 24 {
				item.ts = (int64(value>>1) ^ -int64(value&1)) / 1000
			}
			data = data[size:]
		case 2:
			size, used := binary.Uvarint(data)
			if used <= 0 || size > uint64(len(data)-used) {
				return item, invalid
			}
			data = data[used:]
			if tag == 10 {
				item.ticker = string(data[:size])
			}
			data = data[size:]
		case 1, 5:
			size := 4
			if tag&7 == 1 {
				size = 8
			}
			if len(data) < size {
				return item, invalid
			}
			if tag == 21 {
				item.price = float64(math.Float32frombits(binary.LittleEndian.Uint32(data)))
			}
			data = data[size:]
		default:
			return item, invalid
		}
	}
	if item.ts <= 0 || item.ticker == "" || item.price <= 0 || math.IsNaN(item.price) || math.IsInf(item.price, 0) {
		return item, invalid
	}
	return item, nil
}

func stream(ctx context.Context, db *sql.DB, transport *http.Transport) {
	dialer := websocket.Dialer{HandshakeTimeout: 8 * time.Second, Proxy: http.ProxyFromEnvironment}
	if transport != nil {
		dialer.Proxy = transport.Proxy
		dialer.NetDialContext = transport.DialContext
		dialer.TLSClientConfig = transport.TLSClientConfig
	}
	delay := time.Second
	for ctx.Err() == nil {
		if !session(time.Now()) {
			if !wait(ctx, 15*time.Second) {
				return
			}
			continue
		}
		start := time.Now()
		readStream(ctx, db, dialer)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			delay = time.Second
		}
		save(ctx, db, "spot/yahoo_ws", batch{}, "disconnected", time.Now())
		if !wait(ctx, delay) {
			return
		}
		delay = min(60*time.Second, delay*2)
	}
}

func readStream(ctx context.Context, db *sql.DB, dialer websocket.Dialer) {
	conn, response, err := dialer.DialContext(ctx, "wss://streamer.finance.yahoo.com", nil)
	if response != nil && response.Body != nil {
		response.Body.Close()
	}
	if err != nil {
		return
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	conn.SetReadLimit(16 << 10)
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if conn.WriteJSON(map[string][]string{"subscribe": tickers}) != nil {
		return
	}
	last := make(map[string]int64)
	for session(time.Now()) && ctx.Err() == nil {
		conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		kind, body, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if kind != websocket.TextMessage {
			continue
		}
		item, err := decode(body)
		now := time.Now()
		if err != nil || !validQuote(item, now) || last[item.ticker] >= item.ts {
			continue
		}
		if save(ctx, db, "spot/yahoo_ws", batch{quotes: []quote{item}}, "ok", now) == nil {
			last[item.ticker] = item.ts
		}
	}
}
