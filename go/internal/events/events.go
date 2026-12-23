package events

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"trade/shadow/internal/cli"
	"trade/shadow/internal/rules"
)

type fields map[string]any

type customRule struct {
	ID        string `json:"id"`
	Symbol    string `json:"symbol"`
	Expr      string `json:"expr"`
	Rearm     string `json:"rearm_expr,omitempty"`
	Priority  string `json:"priority"`
	Cooldown  int64  `json:"cooldown_sec"`
	Enabled   bool   `json:"enabled"`
	Note      string `json:"note,omitempty"`
	condition *rules.Program
	reset     *rules.Program
}

type webhookRoute struct {
	ID         string `json:"id"`
	Generation string `json:"generation,omitempty"`
	URL        string `json:"url"`
	Secret     string `json:"secret,omitempty"`
	Enabled    bool   `json:"enabled"`
}

func (route webhookRoute) key() string {
	sum := sha256.Sum256([]byte(route.ID + "\x00" + route.Generation + "\x00" + route.URL))
	return hex.EncodeToString(sum[:])
}

const maxRules = 64
const maxRoutes = 32
const maxPendingPerRoute = 4096

const eventSchema = `
CREATE TABLE IF NOT EXISTS events(
	id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	symbol TEXT NOT NULL,
	observed INTEGER NOT NULL,
	recorded INTEGER NOT NULL,
	details TEXT NOT NULL CHECK(json_valid(details))
);
CREATE TABLE IF NOT EXISTS rule_state(
	id TEXT PRIMARY KEY,
	seen INTEGER NOT NULL DEFAULT 0,
	previous INTEGER NOT NULL DEFAULT 0,
	locked INTEGER NOT NULL DEFAULT 0,
	fired INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS webhook_deliveries(
	event_id TEXT NOT NULL,
	route_id TEXT NOT NULL,
	route_key TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'pending',
	attempts INTEGER NOT NULL DEFAULT 0,
	due INTEGER NOT NULL,
	last_error TEXT NOT NULL DEFAULT '',
	PRIMARY KEY(event_id, route_id)
);
CREATE INDEX IF NOT EXISTS events_recorded ON events(recorded DESC);
CREATE INDEX IF NOT EXISTS webhook_due ON webhook_deliveries(status, due);
`

func Init(tx *sql.Tx) error {
	if _, err := tx.Exec(eventSchema); err != nil {
		return err
	}
	var present bool
	if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info('webhook_deliveries') WHERE name='route_key')`).Scan(&present); err != nil {
		return err
	}
	if !present {
		if _, err := tx.Exec(`ALTER TABLE webhook_deliveries ADD COLUMN route_key TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	_, err := tx.Exec(`CREATE INDEX IF NOT EXISTS pending_route ON webhook_deliveries(route_key,due) WHERE status='pending';
	UPDATE webhook_deliveries SET status='disabled',last_error='unverified legacy route' WHERE status='pending' AND route_key=''`)
	return err
}

func dataPath(root, name string) string {
	if root == "" {
		root = ".tff"
	}
	return filepath.Join(root, name)
}

func rulePath(root string) string     { return dataPath(root, "rules.json") }
func routePath(root string) string    { return dataPath(root, "webhooks.json") }
func databasePath(root string) string { return dataPath(root, "market.db") }

func lockConfig(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		lock.Close()
		return nil, err
	}
	return lock, nil
}

type ruleCache struct {
	raw  []byte
	list []customRule
}

func readRules(root string) ([]customRule, error) {
	return new(ruleCache).load(root)
}

func (cache *ruleCache) load(root string) ([]customRule, error) {
	raw, err := os.ReadFile(rulePath(root))
	if errors.Is(err, os.ErrNotExist) {
		raw, err = []byte("[]"), nil
	}
	if err != nil {
		return cache.list, err
	}
	if cache.raw != nil && bytes.Equal(raw, cache.raw) {
		return cache.list, nil
	}
	var list []customRule
	if json.Unmarshal(raw, &list) != nil || list == nil || len(list) > maxRules {
		return cache.list, errors.New("invalid rules configuration")
	}
	seen := make(map[string]bool)
	for index := range list {
		if seen[list[index].ID] {
			return cache.list, errors.New("duplicate rule id")
		}
		seen[list[index].ID] = true
		if err := list[index].compile(); err != nil {
			return cache.list, fmt.Errorf("rule %q: %w", list[index].ID, err)
		}
	}
	cache.raw, cache.list = raw, list
	return list, nil
}

func readRoutes(root string) ([]webhookRoute, error) {
	raw, err := os.ReadFile(routePath(root))
	if errors.Is(err, os.ErrNotExist) {
		return []webhookRoute{}, nil
	}
	if err != nil {
		return nil, err
	}
	var list []webhookRoute
	if json.Unmarshal(raw, &list) != nil || list == nil || len(list) > maxRoutes {
		return nil, errors.New("invalid webhook configuration")
	}
	seen := make(map[string]bool)
	for _, route := range list {
		if strings.TrimSpace(route.ID) == "" || route.URL == "" || seen[route.ID] {
			return nil, errors.New("webhook routes require a unique id and url")
		}
		seen[route.ID] = true
	}
	return list, nil
}

func writeJSON(path string, value any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(filepath.Dir(path), ".config-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err = tmp.Chmod(0600); err == nil {
		_, err = tmp.Write(raw)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func (r *customRule) compile() error {
	if strings.TrimSpace(r.ID) == "" || len(r.ID) > 128 {
		return errors.New("rule id is required")
	}
	if strings.TrimSpace(r.Symbol) == "" {
		return errors.New("symbol is required")
	}
	r.Symbol = strings.ToUpper(strings.TrimSpace(r.Symbol))
	if r.Symbol != "POOL" && !strings.HasSuffix(r.Symbol, "-USDT-SWAP") {
		r.Symbol += "-USDT-SWAP"
	}
	if r.Priority == "" {
		r.Priority = "normal"
	}
	if r.Priority != "normal" && r.Priority != "high" {
		return errors.New("priority must be normal or high")
	}
	if r.Cooldown < 0 || r.Cooldown > 86400 {
		return errors.New("cooldown must be between 0 and 86400 seconds")
	}
	if r.Cooldown == 0 {
		r.Cooldown = 300
	}
	var err error
	if r.condition, err = rules.Compile(r.Expr); err != nil {
		return err
	}
	if r.Rearm != "" {
		if r.reset, err = rules.Compile(r.Rearm); err != nil {
			return err
		}
	}
	return nil
}

func Command(ctx context.Context, root, command string, args []string) error {
	switch command {
	case "rule":
		return ruleCommand(ctx, root, args, os.Stdout)
	case "webhook":
		return webhookCommand(root, args, os.Stdout)
	case "events":
		return eventCommand(ctx, root, args, os.Stdout)
	default:
		return errors.New("unknown event command")
	}
}

type options struct {
	id, symbol, expr, rearm, priority, note, url, secret string
	cooldown                                             int64
	limit                                                int
	pending                                              bool
}

func (opts *options) flags(command string) *flag.FlagSet {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	switch command {
	case "rule":
		flags.StringVar(&opts.id, "id", "", "rule id")
		flags.StringVar(&opts.symbol, "symbol", "", "symbol or POOL")
		flags.StringVar(&opts.symbol, "s", "", "symbol or POOL")
		flags.StringVar(&opts.expr, "expr", "", "boolean expression")
		flags.StringVar(&opts.rearm, "rearm", "", "optional re-arm expression")
		flags.StringVar(&opts.priority, "priority", "normal", "normal or high")
		flags.Int64Var(&opts.cooldown, "cooldown", 300, "cooldown in seconds")
		flags.StringVar(&opts.note, "note", "", "operator note")
	case "webhook":
		flags.StringVar(&opts.id, "id", "", "route id")
		flags.StringVar(&opts.url, "url", "", "webhook URL")
		flags.StringVar(&opts.secret, "secret", "", "optional signing secret")
	case "events":
		flags.IntVar(&opts.limit, "limit", 50, "maximum events")
		flags.IntVar(&opts.limit, "n", 50, "maximum events")
		flags.BoolVar(&opts.pending, "pending", false, "only events with pending delivery")
	}
	return flags
}

func Flags(command string) *flag.FlagSet {
	return new(options).flags(command)
}

func ruleCommand(ctx context.Context, root string, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("rule requires add, test, list, del, enable, disable, or clear")
	}
	action := args[0]
	if action != "test" && action != "list" {
		lock, err := lockConfig(rulePath(root))
		if err != nil {
			return err
		}
		defer lock.Close()
	}
	if action == "list" {
		if len(args) != 1 {
			return errors.New("rule list takes no arguments")
		}
		list, err := readRules(root)
		if err != nil {
			return err
		}
		for index := range list {
			list[index].condition, list[index].reset = nil, nil
		}
		return json.NewEncoder(out).Encode(list)
	}
	if action == "clear" {
		if len(args) != 1 {
			return errors.New("rule clear takes no arguments")
		}
		if err := writeJSON(rulePath(root), []customRule{}); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode([]customRule{})
	}
	var opts options
	flags := opts.flags("rule")
	if err := flags.Parse(cli.Interspersed(args[1:], map[string]bool{})); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected rule arguments")
	}
	id, symbol, expr := opts.id, opts.symbol, opts.expr
	rule := customRule{ID: id, Symbol: symbol, Expr: expr, Rearm: opts.rearm, Priority: opts.priority, Cooldown: opts.cooldown, Enabled: true, Note: opts.note}
	if action == "test" {
		if id != "" || symbol == "" || expr == "" {
			return errors.New("rule test requires --symbol and --expr")
		}
		rule.ID = "test"
		if err := rule.compile(); err != nil {
			return err
		}
		return testRule(ctx, root, rule, out)
	}
	list, err := readRules(root)
	if err != nil {
		return err
	}
	index := -1
	for current := range list {
		if list[current].ID == id {
			index = current
			break
		}
	}
	switch action {
	case "add":
		if len(list) >= maxRules {
			return fmt.Errorf("maximum %d rules", maxRules)
		}
		if id == "" || symbol == "" || expr == "" || index >= 0 {
			return errors.New("rule add requires a unique --id, --symbol, and --expr")
		}
		if err := rule.compile(); err != nil {
			return err
		}
		rule.condition, rule.reset = nil, nil
		list = append(list, rule)
	case "del", "enable", "disable":
		if id == "" || index < 0 {
			return errors.New("unknown rule id")
		}
		if action == "del" {
			list = append(list[:index], list[index+1:]...)
		} else {
			list[index].Enabled = action == "enable"
		}
	default:
		return errors.New("unknown rule action")
	}
	if err := writeJSON(rulePath(root), list); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(list)
}

func testRule(ctx context.Context, root string, rule customRule, out io.Writer) error {
	db, err := sql.Open("sqlite", "file:"+databasePath(root)+"?mode=ro")
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	market := rules.NewMarket(tx, time.Now().UnixMilli(), nil)
	started := time.Now()
	result, candles := market.Evaluate(rule.Symbol, rule.condition)
	return json.NewEncoder(out).Encode(fields{
		"symbol":  rule.Symbol,
		"result":  result.Result,
		"eval_ms": time.Since(started).Milliseconds(),
		"candles": candles,
		"values":  result.Values,
		"missing": result.Missing,
	})
}

func eventCommand(ctx context.Context, root string, args []string, out io.Writer) error {
	var opts options
	flags := opts.flags("events")
	if err := flags.Parse(args); err != nil {
		return err
	}
	limit, pending := opts.limit, opts.pending
	if limit < 1 || limit > 100000 || flags.NArg() != 0 {
		return errors.New("invalid limit or positional arguments")
	}
	db, err := sql.Open("sqlite", "file:"+databasePath(root)+"?mode=ro")
	if err != nil {
		return err
	}
	defer db.Close()
	query := `SELECT id,kind,symbol,observed,recorded,details FROM events ORDER BY recorded DESC LIMIT ?`
	if pending {
		query = `SELECT e.id,e.kind,e.symbol,e.observed,e.recorded,e.details
			FROM events e WHERE EXISTS (SELECT 1 FROM webhook_deliveries d
			WHERE d.event_id=e.id AND d.status='pending') ORDER BY e.recorded DESC,e.id LIMIT ?`
	}
	rows, err := db.QueryContext(ctx, query, limit)
	if err != nil {
		if strings.Contains(err.Error(), "no such table") {
			return json.NewEncoder(out).Encode([]fields{})
		}
		return err
	}
	defer rows.Close()
	encoder := json.NewEncoder(out)
	for rows.Next() {
		var id, kind, symbol, details string
		var observed, recorded int64
		if err := rows.Scan(&id, &kind, &symbol, &observed, &recorded, &details); err != nil {
			return err
		}
		if err := encoder.Encode(fields{"id": id, "kind": kind, "symbol": symbol, "observed_ms": observed, "recorded_ms": recorded, "details": json.RawMessage(details)}); err != nil {
			return err
		}
	}
	return rows.Err()
}

func webhookCommand(root string, args []string, out io.Writer) error {
	if len(args) > 1 && (args[0] == "clear" || args[0] == "list" || args[0] == "status") {
		return errors.New("unexpected webhook arguments")
	}
	if len(args) == 0 || args[0] == "status" {
		routes, err := readRoutes(root)
		if err != nil {
			return err
		}
		enabled := 0
		for _, route := range routes {
			if route.Enabled {
				enabled++
			}
		}
		return json.NewEncoder(out).Encode(fields{"routes": len(routes), "enabled": enabled, "config": routePath(root)})
	}
	action := args[0]
	if action == "list" {
		routes, err := readRoutes(root)
		if err != nil {
			return err
		}
		for index := range routes {
			routes[index].Secret = ""
		}
		return json.NewEncoder(out).Encode(routes)
	}
	lock, err := lockConfig(routePath(root))
	if err != nil {
		return err
	}
	defer lock.Close()
	if action == "clear" {
		if err := writeJSON(routePath(root), []webhookRoute{}); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode([]webhookRoute{})
	}
	var opts options
	flags := opts.flags("webhook")
	if err := flags.Parse(cli.Interspersed(args[1:], map[string]bool{})); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected webhook arguments")
	}
	routes, err := readRoutes(root)
	if err != nil {
		return err
	}
	id, url, secret := opts.id, opts.url, opts.secret
	index := -1
	for current := range routes {
		if routes[current].ID == id {
			index = current
			break
		}
	}
	switch action {
	case "add":
		if len(routes) >= maxRoutes {
			return fmt.Errorf("maximum %d webhook routes", maxRoutes)
		}
		if strings.TrimSpace(id) == "" || url == "" || index >= 0 {
			return errors.New("webhook add requires a unique --id and --url")
		}
		request, parseErr := http.NewRequest(http.MethodPost, url, nil)
		if parseErr != nil || request.URL.Hostname() == "" || (request.URL.Scheme != "http" && request.URL.Scheme != "https") {
			return errors.New("invalid webhook URL")
		}
		routes = append(routes, webhookRoute{ID: id, Generation: rand.Text(), URL: url, Secret: secret, Enabled: true})
	case "del":
		if index < 0 {
			return errors.New("unknown webhook id")
		}
		routes = append(routes[:index], routes[index+1:]...)
	case "enable", "disable":
		if index < 0 {
			return errors.New("unknown webhook id")
		}
		routes[index].Enabled = action == "enable"
	default:
		return errors.New("unknown webhook action")
	}
	if err := writeJSON(routePath(root), routes); err != nil {
		return err
	}
	for index := range routes {
		routes[index].Secret = ""
	}
	return json.NewEncoder(out).Encode(routes)
}

func Run(ctx context.Context, db, reader *sql.DB, root string) {
	var cache ruleCache
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := cache.poll(ctx, db, reader, root, time.Now().UnixMilli()); err != nil && ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, "event poll:", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type change struct {
	stateID, eventID, symbol string
	edge                     rules.Edge
	body                     string
}

func (cache *ruleCache) poll(ctx context.Context, db, reader *sql.DB, root string, now int64) error {
	ruleset, configErr := cache.load(root)
	if len(ruleset) == 0 {
		return configErr
	}
	routes, err := readRoutes(root)
	if err != nil {
		return err
	}
	tx, err := reader.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	market := rules.NewMarket(tx, now, nil)
	var changes []change
	var pool []string
	for _, rule := range ruleset {
		if !rule.Enabled {
			continue
		}
		symbols := []string{rule.Symbol}
		if rule.Symbol == "POOL" && pool == nil {
			rows, queryErr := tx.Query(`SELECT symbol FROM active ORDER BY symbol`)
			if queryErr != nil {
				return queryErr
			}
			pool = []string{}
			for rows.Next() {
				var symbol string
				if err := rows.Scan(&symbol); err != nil {
					rows.Close()
					return err
				}
				pool = append(pool, symbol)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
		}
		if rule.Symbol == "POOL" {
			symbols = pool
		}
		for _, symbol := range symbols {
			result, candles := market.Evaluate(symbol, rule.condition)
			var reset *rules.Result
			if rule.reset != nil {
				value := rule.reset.Eval(market.Resolver(symbol))
				reset = &value
			}
			stateID := stateKey(rule, symbol)
			var edge rules.Edge
			err := tx.QueryRow(`SELECT seen,previous,locked,fired FROM rule_state WHERE id=?`, stateID).Scan(&edge.Seen, &edge.Previous, &edge.Locked, &edge.Fired)
			if err != nil && err != sql.ErrNoRows {
				return err
			}
			before := edge
			update := change{stateID: stateID, symbol: symbol}
			if edge.Advance(now, rule.Cooldown, result, reset) {
				eventID := eventKey(stateID, now)
				details := fields{
					"event_id": eventID, "kind": "CUSTOM_RULE", "symbol": symbol, "observed_ms": now,
					"rule_id": rule.ID, "expression": rule.Expr, "priority": rule.Priority, "note": rule.Note,
					"values": result.Values, "missing": result.Missing, "candles": candles,
				}
				raw, marshalErr := json.Marshal(details)
				if marshalErr != nil {
					return marshalErr
				}
				update.eventID, update.body = eventID, string(raw)
			}
			if edge != before {
				update.edge = edge
				changes = append(changes, update)
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if len(changes) == 0 {
		return configErr
	}
	return errors.Join(configErr, persist(ctx, db, changes, routes, now))
}

func persist(ctx context.Context, db *sql.DB, changes []change, routes []webhookRoute, now int64) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, update := range changes {
		edge := update.edge
		if _, err = tx.Exec(`INSERT INTO rule_state(id,seen,previous,locked,fired) VALUES(?,?,?,?,?)
			ON CONFLICT(id) DO UPDATE SET seen=excluded.seen,previous=excluded.previous,locked=excluded.locked,fired=excluded.fired`,
			update.stateID, edge.Seen, edge.Previous, edge.Locked, edge.Fired); err != nil {
			return err
		}
		if update.eventID == "" {
			continue
		}
		if _, err = tx.Exec(`INSERT INTO events(id,kind,symbol,observed,recorded,details) VALUES(?,?,?,?,?,?)`, update.eventID, "CUSTOM_RULE", update.symbol, now, now, update.body); err != nil {
			return err
		}
		for _, route := range routes {
			if !route.Enabled {
				continue
			}
			key := route.key()
			_, err = tx.Exec(`INSERT INTO webhook_deliveries(event_id,route_id,route_key,due,status)
				SELECT ?,?,?,?,CASE WHEN count(*)>=? THEN 'overflow' ELSE 'pending' END
				FROM webhook_deliveries WHERE status='pending' AND route_key=?`, update.eventID, route.ID, key, now, maxPendingPerRoute, key)
			if err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func stateKey(rule customRule, symbol string) string {
	sum := sha256.Sum256([]byte(rule.ID + "\x00" + rule.Symbol + "\x00" + rule.Expr + "\x00" + rule.Rearm + "\x00" + symbol))
	return hex.EncodeToString(sum[:])
}

func eventKey(ruleID string, now int64) string {
	sum := sha256.Sum256([]byte(ruleID + fmt.Sprint(now)))
	return hex.EncodeToString(sum[:])
}

func Deliver(ctx context.Context, db *sql.DB, root string) {
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var workers sync.WaitGroup
	defer workers.Wait()
	busy := map[string]bool{}
	done := make(chan string, maxRoutes)
	var previous []webhookRoute
	var lastSweep time.Time
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		routes, err := readRoutes(root)
		if err == nil && (!slices.Equal(previous, routes) || time.Since(lastSweep) >= time.Minute) {
			routes, err = refreshRoutes(ctx, db, root)
			if err == nil {
				previous, lastSweep = routes, time.Now()
			}
		}
		if err != nil && ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, "webhook routes:", err)
		} else if err == nil {
			for _, route := range routes {
				if !route.Enabled || busy[route.ID] || len(busy) >= maxRoutes {
					continue
				}
				busy[route.ID] = true
				workers.Go(func() {
					defer func() { done <- route.ID }()
					if err := deliverRoute(ctx, db, route, client, time.Now().UnixMilli()); err != nil && ctx.Err() == nil {
						fmt.Fprintln(os.Stderr, "webhook delivery:", err)
					}
				})
			}
		}
	wait:
		for {
			select {
			case <-ctx.Done():
				return
			case id := <-done:
				delete(busy, id)
			case <-ticker.C:
				break wait
			}
		}
	}
}

func refreshRoutes(ctx context.Context, db *sql.DB, root string) ([]webhookRoute, error) {
	lock, err := lockConfig(routePath(root))
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	routes, err := readRoutes(root)
	if err != nil {
		return nil, err
	}
	return routes, retireRoutes(ctx, db, routes)
}

func retireRoutes(ctx context.Context, db *sql.DB, routes []webhookRoute) error {
	keys := []string{}
	for _, route := range routes {
		if route.Enabled {
			keys = append(keys, route.key())
		}
	}
	raw, err := json.Marshal(keys)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `UPDATE webhook_deliveries SET status='disabled',last_error='route no longer active'
		WHERE status='pending' AND route_key NOT IN (SELECT value FROM json_each(?))`, string(raw))
	return err
}

func deliverRoute(ctx context.Context, db *sql.DB, route webhookRoute, client *http.Client, now int64) error {
	var eventID, details string
	routeID := route.ID
	var attempts int
	err := db.QueryRowContext(ctx, `SELECT event_id,attempts,e.details
		FROM webhook_deliveries d JOIN events e ON e.id=d.event_id
		WHERE d.status='pending' AND d.route_key=? AND d.route_id=? AND d.due<=? ORDER BY d.due LIMIT 1`, route.key(), routeID, now).Scan(&eventID, &attempts, &details)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	started := time.Now()
	body := []byte(details)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, route.URL, bytes.NewReader(body))
	if err != nil {
		err = errors.New("invalid webhook URL")
	} else {
		request.Header.Set("X-TFF-Event-ID", eventID)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("User-Agent", "tff-webhook/1")
		if route.Secret != "" {
			mac := hmac.New(sha256.New, []byte(route.Secret))
			_, _ = mac.Write(body)
			request.Header.Set("X-TFF-Signature", hex.EncodeToString(mac.Sum(nil)))
		}
		response, requestErr := client.Do(request)
		if requestErr == nil {
			io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
			response.Body.Close()
			if response.StatusCode >= 200 && response.StatusCode < 300 {
				_, err = db.Exec(`UPDATE webhook_deliveries SET status='sent',attempts=attempts+1,last_error='' WHERE event_id=? AND route_id=?`, eventID, routeID)
				return err
			}
			err = fmt.Errorf("HTTP %d", response.StatusCode)
		} else {
			// Transport errors may contain secrets embedded in the route URL.
			err = errors.New("webhook transport failed")
		}
	}
	delay := min(int64(60000), int64(1000)<<min(attempts, 6))
	_, updateErr := db.Exec(`UPDATE webhook_deliveries SET attempts=attempts+1,due=?,last_error=? WHERE event_id=? AND route_id=? AND status='pending'`, now+time.Since(started).Milliseconds()+delay, err.Error(), eventID, routeID)
	return errors.Join(err, updateErr)
}
