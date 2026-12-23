package catalyst

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"trade/shadow/internal/contextfeed"
)

type feed struct {
	name, address, agent string
	interval             time.Duration
	parse                func([]byte) ([]story, error)
	etag                 string
	digest               [sha256.Size]byte
}

func feeds(agent string) []feed {
	sources := []feed{
		{name: "EQN", address: "https://api.eqn.news/public/v1/news?channel=tradfi&limit=50", interval: 2 * time.Second, parse: tradfi},
		{name: "CLAUDE_STATUS", address: "https://status.claude.com/api/v2/incidents.json", interval: 15 * time.Second, parse: incidents},
	}
	for _, source := range []struct {
		name, url, ticker string
		seconds           int
	}{
		{"NVIDIA_NEWS", "https://nvidianews.nvidia.com/releases.xml", "NVDA", 30},
		{"OPENAI_NEWS", "https://openai.com/news/rss.xml", "OPENAI", 120},
		{"AWS", "https://aws.amazon.com/about-aws/whats-new/recent/feed/", "AWS", 60},
	} {
		sources = append(sources, feed{name: source.name, address: source.url, interval: time.Duration(source.seconds) * time.Second, parse: func(body []byte) ([]story, error) {
			items, err := contextfeed.RSS(body)
			return official(items, source.ticker), err
		}})
	}
	for _, issuer := range []struct{ name, cik string }{
		{"ANT", "0002130357"}, {"NVDA", "0001045810"}, {"SPCX", "0001181412"}, {"TSM", "0001046179"},
		{"AMD", "0000002488"}, {"AVGO", "0001730168"}, {"MU", "0000723125"},
	} {
		sources = append(sources, feed{name: "SEC/" + issuer.name, address: "https://data.sec.gov/submissions/CIK" + issuer.cik + ".json",
			agent: cmp.Or(agent, "tff/1.0 (contact configured by operator)"), interval: 90 * time.Second, parse: func(body []byte) ([]story, error) {
				items, err := contextfeed.Filings(body, issuer.name, issuer.cik)
				ticker := issuer.name
				if ticker == "ANT" {
					ticker = "ANTHROPIC"
				}
				return official(items, ticker), err
			}})
	}
	return sources
}

type ingest func(string, []story, time.Time) error

func (source *feed) fetch(ctx context.Context, client *http.Client, accept ingest) (string, time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.address, nil)
	if err != nil {
		return "invalid request", 0
	}
	request.Header.Set("User-Agent", cmp.Or(source.agent, "Mozilla/5.0 trade-for-free/1.0"))
	if source.etag != "" {
		request.Header.Set("If-None-Match", source.etag)
	}
	response, err := client.Do(request)
	if err != nil {
		return "network error", 0
	}
	defer response.Body.Close()
	tag := response.Header.Get("ETag")
	if response.StatusCode == http.StatusNotModified {
		source.etag = cmp.Or(tag, source.etag)
		return "ok", 0
	}
	if response.StatusCode != http.StatusOK {
		value := response.Header.Get("Retry-After")
		var retry time.Duration
		if seconds, err := strconv.Atoi(value); err == nil {
			retry = time.Duration(min(max(0, seconds), 86400)) * time.Second
		} else if until, err := http.ParseTime(value); err == nil {
			retry = time.Until(until)
		}
		if response.StatusCode == 429 {
			retry = max(retry, time.Minute)
		}
		return fmt.Sprintf("HTTP %d", response.StatusCode), retry
	}
	const limit = 4 << 20
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	received := time.Now()
	if err != nil || len(body) > limit {
		return "invalid body", 0
	}
	hash := sha256.Sum256(body)
	if hash != source.digest {
		items, err := source.parse(body)
		if err != nil {
			return "invalid payload", 0
		}
		if accept(source.name, items, received) != nil {
			return "cache error", 0
		}
	}
	source.etag, source.digest = tag, hash
	return "ok", 0
}

func wait(ctx context.Context, delay time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return true
	}
}

func (source feed) poll(ctx context.Context, db *sql.DB, client *http.Client, accept ingest) {
	delay := source.interval
	var previous string
	var reported time.Time
	for ctx.Err() == nil {
		start := time.Now()
		status, retry := source.fetch(ctx, client, accept)
		if status != previous || time.Since(reported) >= time.Minute {
			if contextfeed.SaveNews(ctx, db, source.name, status, nil, time.Now()) == nil {
				previous, reported = status, time.Now()
			}
		}
		if status == "ok" {
			delay = source.interval
			if !wait(ctx, max(delay-time.Since(start), time.Millisecond*100)) {
				return
			}
		} else {
			delay = min(delay*2, 10*time.Minute)
			if !wait(ctx, max(delay, retry)) {
				return
			}
		}
	}
}

func stream(ctx context.Context, db *sql.DB, client *http.Client, accept ingest) error {
	dialer := websocket.Dialer{HandshakeTimeout: 8 * time.Second, Proxy: http.ProxyFromEnvironment}
	if transport, ok := client.Transport.(*http.Transport); ok {
		dialer.Proxy = transport.Proxy
	}
	conn, response, err := dialer.DialContext(ctx, "wss://api.eqn.news/public/ws", nil)
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	conn.SetReadLimit(1 << 20)
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if conn.WriteMessage(websocket.TextMessage, []byte("ping")) != nil {
					conn.Close()
					return
				}
			}
		}
	}()
	contextfeed.SaveNews(ctx, db, "EQN_WS", "ok", nil, time.Now())
	for {
		conn.SetReadDeadline(time.Now().Add(70 * time.Second))
		_, body, err := conn.ReadMessage()
		received := time.Now()
		if err != nil {
			return err
		}
		if string(body) == "pong" {
			contextfeed.SaveNews(ctx, db, "EQN_WS", "ok", nil, received)
			continue
		}
		var item wire
		if json.Unmarshal(body, &item) != nil {
			continue
		}
		news := item.decode()
		if len(news.tickers) > 0 && accept("EQN_WS", []story{news}, received) != nil && ctx.Err() == nil {
			log.Print("catalyst: EQN_WS cache error")
		}
	}
}

func Init(tx *sql.Tx) error {
	_, err := tx.Exec(schema)
	return err
}

func (engine *Engine) Run(ctx context.Context, db *sql.DB, client *http.Client, agent string) {
	for ctx.Err() == nil {
		if err := engine.load(ctx, db); err == nil {
			break
		} else if ctx.Err() == nil {
			log.Print("catalyst waiting for stock specs: ", err)
		}
		if !wait(ctx, 2*time.Second) {
			return
		}
	}
	var workers sync.WaitGroup
	accept := func(name string, items []story, received time.Time) error {
		return engine.save(ctx, db, name, items, received)
	}
	for index, source := range feeds(strings.TrimSpace(agent)) {
		workers.Go(func() {
			if wait(ctx, time.Duration(index)*300*time.Millisecond) {
				source.poll(ctx, db, client, accept)
			}
		})
	}
	workers.Go(func() {
		delay := time.Second
		for ctx.Err() == nil {
			start := time.Now()
			stream(ctx, db, client, accept)
			if ctx.Err() != nil {
				return
			}
			contextfeed.SaveNews(ctx, db, "EQN_WS", "offline", nil, time.Now())
			if time.Since(start) > time.Minute {
				delay = time.Second
			}
			if !wait(ctx, delay) {
				return
			}
			delay = min(60*time.Second, delay*2)
		}
	})
	workers.Go(func() {
		for wait(ctx, 30*time.Second) {
			if engine.load(ctx, db) != nil && ctx.Err() == nil {
				log.Print("catalyst: stock specs unavailable")
			}
		}
	})
	engine.checkpoints(ctx, db)
	workers.Wait()
}
