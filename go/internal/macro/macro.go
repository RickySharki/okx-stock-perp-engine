package macro

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	defaultYahooBaseURL = "https://query1.finance.yahoo.com/v8/finance/chart/"
	yahooRequestTimeout = 3 * time.Second
	staleAfter          = 15 * time.Minute
	liquidTurnover      = 2_000_000.0
)

var anchorSymbols = []string{"^VIX", "^TNX", "DX-Y.NYB", "NQ=F", "ES=F"}

var sectorDefinitions = []struct {
	Name    string
	Symbols []string
}{
	{Name: "semis", Symbols: []string{"NVDA", "SOXL", "AMD", "MU", "TSM", "AVGO", "SKHYNIX", "INTC", "SNDK"}},
	{Name: "ai_models", Symbols: []string{"ANTHROPIC", "OPENAI", "MSFT", "GOOGL", "AMZN", "PLTR", "META"}},
	{Name: "power_infra", Symbols: []string{"VST", "CEG", "GEV", "VRT"}},
	{Name: "broad_index", Symbols: []string{"QQQ", "SPY", "IWM", "TQQQ"}},
}

var sectorPeriods = []struct {
	Name string
	Span time.Duration
}{
	{Name: "24h", Span: 0},
	{Name: "15m", Span: 15 * time.Minute},
	{Name: "1H", Span: time.Hour},
	{Name: "4H", Span: 4 * time.Hour},
}

type Options struct {
	YahooBaseURL string
	HTTPClient   *http.Client
}

type missingCollector struct {
	items []string
	seen  map[string]bool
}

func newMissingCollector() *missingCollector {
	return &missingCollector{seen: map[string]bool{}}
}

func (collector *missingCollector) add(item string) {
	if item == "" || collector.seen[item] {
		return
	}
	collector.seen[item] = true
	collector.items = append(collector.items, item)
}

type yahooChartResponse struct {
	Chart struct {
		Result []struct {
			Meta struct {
				RegularMarketPrice *float64 `json:"regularMarketPrice"`
				PreviousClose      *float64 `json:"previousClose"`
				ChartPreviousClose *float64 `json:"chartPreviousClose"`
				RegularMarketTime  int64    `json:"regularMarketTime"`
			} `json:"meta"`
			Timestamp  []int64 `json:"timestamp"`
			Indicators struct {
				Quote []struct {
					Close []*float64 `json:"close"`
				} `json:"quote"`
			} `json:"indicators"`
		} `json:"result"`
		Error any `json:"error"`
	} `json:"chart"`
}

type yahooAnchor struct {
	Price   *float64 `json:"price"`
	ChgPct  *float64 `json:"chgPct"`
	AsOfUTC *string  `json:"asOfUtc"`
	Stale   *bool    `json:"stale"`
}

type yahooResult struct {
	Anchor yahooAnchor
	Err    error
}

func Snapshot(ctx context.Context, tx *sql.Tx, now time.Time, options Options) (map[string]any, error) {
	missing := newMissingCollector()
	anchors := fetchAnchors(ctx, now, options)
	anchorOutput := map[string]any{}
	for _, symbol := range anchorSymbols {
		item := anchors[symbol]
		anchorOutput[symbol] = item.Anchor
		if item.Err != nil {
			missing.add("macroAnchors." + symbol + ": " + item.Err.Error())
		}
	}

	breadth, err := marketBreadth(tx, now, missing)
	if err != nil {
		return nil, err
	}
	sectors, err := sectors(tx, now, missing)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"ok":            true,
		"command":       "macro",
		"asOfUtc":       now.UTC().Format(time.RFC3339Nano),
		"macroAnchors":  anchorOutput,
		"marketBreadth": breadth,
		"sectors":       sectors,
		"missing":       missing.items,
	}, nil
}

func fetchAnchors(parent context.Context, now time.Time, options Options) map[string]yahooResult {
	baseURL := options.YahooBaseURL
	if baseURL == "" {
		baseURL = os.Getenv("TFF_YAHOO_CHART_BASE_URL")
	}
	if baseURL == "" {
		baseURL = defaultYahooBaseURL
	}
	client := options.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: yahooRequestTimeout}
	}

	result := make(map[string]yahooResult, len(anchorSymbols))
	var lock sync.Mutex
	var group sync.WaitGroup
	for _, symbol := range anchorSymbols {
		symbol := symbol
		group.Add(1)
		go func() {
			defer group.Done()
			anchor, err := fetchAnchor(parent, client, baseURL, symbol, now)
			lock.Lock()
			result[symbol] = yahooResult{Anchor: anchor, Err: err}
			lock.Unlock()
		}()
	}
	group.Wait()
	return result
}

func fetchAnchor(parent context.Context, client *http.Client, baseURL, symbol string, now time.Time) (yahooAnchor, error) {
	ctx, cancel := context.WithTimeout(parent, yahooRequestTimeout)
	defer cancel()
	endpoint := strings.TrimRight(baseURL, "/") + "/" + url.PathEscape(symbol) + "?range=1d&interval=1m&includePrePost=true"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return yahooAnchor{}, err
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "tff/macro")
	response, err := client.Do(request)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return yahooAnchor{}, errors.New("timeout")
		}
		return yahooAnchor{}, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return yahooAnchor{}, fmt.Errorf("http_%d", response.StatusCode)
	}
	var payload yahooChartResponse
	if err := json.NewDecoder(response.Body).Decode(&payload); err != nil {
		return yahooAnchor{}, errors.New("invalid_json")
	}
	if len(payload.Chart.Result) == 0 {
		return yahooAnchor{}, errors.New("empty_result")
	}
	chart := payload.Chart.Result[0]
	price := chart.Meta.RegularMarketPrice
	asOf := chart.Meta.RegularMarketTime
	if price == nil || !validPositive(*price) {
		for index := len(chart.Timestamp) - 1; index >= 0; index-- {
			if len(chart.Indicators.Quote) > 0 && index < len(chart.Indicators.Quote[0].Close) {
				candidate := chart.Indicators.Quote[0].Close[index]
				if candidate != nil && validPositive(*candidate) {
					price = candidate
					asOf = chart.Timestamp[index]
					break
				}
			}
		}
	}
	if price == nil || !validPositive(*price) {
		return yahooAnchor{}, errors.New("price_missing")
	}
	previous := chart.Meta.PreviousClose
	if previous == nil || !validPositive(*previous) {
		previous = chart.Meta.ChartPreviousClose
	}
	anchor := yahooAnchor{Price: price}
	if previous != nil && validPositive(*previous) {
		change := 100 * (*price/(*previous) - 1)
		if validNumber(change) {
			anchor.ChgPct = &change
		}
	}
	if asOf > 0 {
		stamp := time.Unix(asOf, 0).UTC()
		formatted := stamp.Format(time.RFC3339Nano)
		anchor.AsOfUTC = &formatted
		stale := now.Sub(stamp) > staleAfter || stamp.After(now.Add(time.Minute))
		anchor.Stale = &stale
	}
	if anchor.ChgPct == nil {
		return anchor, errors.New("previous_close_missing")
	}
	if anchor.AsOfUTC == nil {
		return anchor, errors.New("timestamp_missing")
	}
	return anchor, nil
}

type marketQuote struct {
	Symbol   string
	Last     float64
	Change   *float64
	Turnover float64
	TS       int64
}

func marketBreadth(tx *sql.Tx, now time.Time, missing *missingCollector) (map[string]any, error) {
	result := map[string]any{
		"validQuoteCount": nil, "upCount": nil, "downCount": nil, "flatCount": nil,
		"upPct": nil, "totalTurnoverUsd": nil, "medianChgPct": nil,
		"leaders": []any{}, "laggards": []any{},
	}
	universe, err := tableExists(tx, "universe")
	if err != nil {
		return nil, err
	}
	broad, err := tableExists(tx, "broad")
	if err != nil {
		return nil, err
	}
	if !universe {
		missing.add("marketBreadth.universe_table_missing")
		return result, nil
	}
	if !broad {
		missing.add("marketBreadth.broad_table_missing")
	}
	query := `SELECT u.symbol,u.last,u.turnover,u.ts,`
	if broad {
		query = `SELECT u.symbol,coalesce(b.last,u.last),coalesce(b.turnover,u.turnover),coalesce(b.ts,u.ts),`
	}
	if broad {
		query += `b.change FROM universe u LEFT JOIN broad b ON b.symbol=u.symbol`
	} else {
		query += `NULL FROM universe u`
	}
	rows, err := tx.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var quotes []marketQuote
	for rows.Next() {
		var quote marketQuote
		var last, turnover sql.NullFloat64
		var change sql.NullFloat64
		if err := rows.Scan(&quote.Symbol, &last, &turnover, &quote.TS, &change); err != nil {
			return nil, err
		}
		if !last.Valid {
			continue
		}
		quote.Last = last.Float64
		if turnover.Valid {
			quote.Turnover = turnover.Float64
		}
		if quote.Last <= 0 || !validNumber(quote.Last) || quote.TS <= 0 || quote.TS > now.Add(time.Minute).UnixMilli() {
			continue
		}
		if quote.Turnover < 0 || !validNumber(quote.Turnover) {
			quote.Turnover = 0
		}
		if change.Valid && validNumber(change.Float64) {
			value := change.Float64
			quote.Change = &value
		}
		quotes = append(quotes, quote)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(quotes) == 0 {
		missing.add("marketBreadth.no_valid_quotes")
		return result, nil
	}
	up, down, flat := 0, 0, 0
	changes := make([]float64, 0, len(quotes))
	totalTurnover := 0.0
	for _, quote := range quotes {
		totalTurnover += quote.Turnover
		switch {
		case quote.Change == nil:
			flat++
		case *quote.Change > 0:
			up++
			changes = append(changes, *quote.Change)
		case *quote.Change < 0:
			down++
			changes = append(changes, *quote.Change)
		default:
			flat++
			changes = append(changes, *quote.Change)
		}
	}
	validCount := len(quotes)
	result["validQuoteCount"] = validCount
	result["upCount"] = up
	result["downCount"] = down
	result["flatCount"] = flat
	result["upPct"] = 100 * float64(up) / float64(validCount)
	result["totalTurnoverUsd"] = totalTurnover
	result["medianChgPct"] = median(changes)
	result["leaders"] = quoteRows(quotes, true)
	result["laggards"] = quoteRows(quotes, false)
	return result, nil
}

func quoteRows(quotes []marketQuote, leaders bool) []any {
	filtered := make([]marketQuote, 0)
	for _, quote := range quotes {
		if quote.Change != nil && quote.Turnover >= liquidTurnover {
			filtered = append(filtered, quote)
		}
	}
	sort.Slice(filtered, func(left, right int) bool {
		if *filtered[left].Change != *filtered[right].Change {
			if leaders {
				return *filtered[left].Change > *filtered[right].Change
			}
			return *filtered[left].Change < *filtered[right].Change
		}
		return filtered[left].Symbol < filtered[right].Symbol
	})
	items := make([]any, 0, min(5, len(filtered)))
	for _, quote := range filtered[:min(5, len(filtered))] {
		items = append(items, map[string]any{
			"symbol": quote.Symbol, "chgPct": *quote.Change,
			"turnover24hUsd": quote.Turnover, "last": quote.Last,
			"asOfUtc": time.UnixMilli(quote.TS).UTC().Format(time.RFC3339Nano),
		})
	}
	return items
}

type sectorQuote struct {
	Symbol   string
	Last     float64
	Turnover float64
	Returns  map[string]float64
}

func sectors(tx *sql.Tx, now time.Time, missing *missingCollector) (map[string]any, error) {
	result := map[string]any{}
	hasUniverse, err := tableExists(tx, "universe")
	if err != nil {
		return nil, err
	}
	hasBroad, err := tableExists(tx, "broad")
	if err != nil {
		return nil, err
	}
	hasCandles, err := tableExists(tx, "candles")
	if err != nil {
		return nil, err
	}
	if !hasUniverse {
		missing.add("sectors.universe_table_missing")
	}
	if !hasBroad {
		missing.add("sectors.broad_table_missing")
	}
	if !hasCandles {
		missing.add("sectors.candles_table_missing")
	}
	for _, definition := range sectorDefinitions {
		quotes, err := sectorQuotes(tx, now, definition.Symbols, hasUniverse, hasBroad, hasCandles)
		if err != nil {
			return nil, err
		}
		item := map[string]any{
			"availableSymbols": symbolsOf(quotes),
			"availableCount":   len(quotes),
			"totalCount":       len(definition.Symbols),
			"returns":          map[string]any{},
			"leaders":          map[string]any{},
			"laggards":         map[string]any{},
		}
		if len(quotes) == 0 {
			missing.add("sectors." + definition.Name + ".no_local_symbols")
		}
		returns := item["returns"].(map[string]any)
		leaders := item["leaders"].(map[string]any)
		laggards := item["laggards"].(map[string]any)
		for _, period := range sectorPeriods {
			values := make([]sectorQuote, 0, len(quotes))
			for _, quote := range quotes {
				if _, ok := quote.Returns[period.Name]; ok {
					values = append(values, quote)
				}
			}
			periodResult := map[string]any{
				"equalWeightPct": nil, "turnoverWeightedPct": nil, "sampleCount": len(values),
			}
			if len(values) == 0 {
				missing.add("sectors." + definition.Name + "." + period.Name + ".no_returns")
			} else {
				equal := 0.0
				weighted := 0.0
				weight := 0.0
				for _, quote := range values {
					value := quote.Returns[period.Name]
					equal += value
					weighted += value * quote.Turnover
					weight += quote.Turnover
				}
				equal /= float64(len(values))
				periodResult["equalWeightPct"] = equal
				if weight > 0 {
					periodResult["turnoverWeightedPct"] = weighted / weight
				} else {
					missing.add("sectors." + definition.Name + "." + period.Name + ".turnover_missing")
				}
				leaders[period.Name] = sectorRows(values, period.Name, true)
				laggards[period.Name] = sectorRows(values, period.Name, false)
			}
			returns[period.Name] = periodResult
		}
		result[definition.Name] = item
	}
	return result, nil
}

func sectorQuotes(tx *sql.Tx, now time.Time, symbols []string, hasUniverse, hasBroad, hasCandles bool) ([]sectorQuote, error) {
	if !hasUniverse {
		return nil, nil
	}
	result := make([]sectorQuote, 0, len(symbols))
	for _, base := range symbols {
		symbol := base + "-USDT-SWAP"
		var last, turnover sql.NullFloat64
		var change sql.NullFloat64
		var found int
		query := `SELECT count(*),u.last,u.turnover,NULL FROM universe u WHERE u.symbol=?`
		if hasBroad {
			query = `SELECT count(*),coalesce(b.last,u.last),coalesce(b.turnover,u.turnover),b.change
				FROM universe u LEFT JOIN broad b ON b.symbol=u.symbol WHERE u.symbol=?`
		}
		if err := tx.QueryRow(query, symbol).Scan(&found, &last, &turnover, &change); err != nil {
			return nil, err
		}
		if found == 0 || !last.Valid || last.Float64 <= 0 || !validNumber(last.Float64) {
			continue
		}
		if !turnover.Valid || turnover.Float64 < 0 || !validNumber(turnover.Float64) {
			turnover.Float64 = 0
		}
		item := sectorQuote{Symbol: symbol, Last: last.Float64, Turnover: turnover.Float64, Returns: map[string]float64{}}
		if hasBroad && change.Valid && validNumber(change.Float64) {
			item.Returns["24h"] = change.Float64
		}
		if hasCandles {
			for _, period := range sectorPeriods[1:] {
				value, ok, err := candleReturn(tx, symbol, period.Name, period.Span, now)
				if err != nil {
					return nil, err
				}
				if ok {
					item.Returns[period.Name] = value
				}
			}
		}
		result = append(result, item)
	}
	return result, nil
}

func candleReturn(tx *sql.Tx, symbol, bar string, span time.Duration, now time.Time) (float64, bool, error) {
	end := now.UnixMilli()
	var endTS int64
	var endBody string
	err := tx.QueryRow(`SELECT ts,body FROM candles
		WHERE symbol=? AND bar=? AND ts<=? AND json_extract(body,'$.Closed')=1
		ORDER BY ts DESC LIMIT 1`, symbol, bar, end).Scan(&endTS, &endBody)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	var startBody string
	err = tx.QueryRow(`SELECT body FROM candles
		WHERE symbol=? AND bar=? AND ts=? AND json_extract(body,'$.Closed')=1`,
		symbol, bar, endTS-span.Milliseconds()).Scan(&startBody)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	var start, finish struct {
		Close  float64
		Closed bool
	}
	if json.Unmarshal([]byte(startBody), &start) != nil || json.Unmarshal([]byte(endBody), &finish) != nil ||
		!start.Closed || !finish.Closed || !validPositive(start.Close) || !validPositive(finish.Close) {
		return 0, false, nil
	}
	value := 100 * (finish.Close/start.Close - 1)
	return value, validNumber(value), nil
}

func sectorRows(quotes []sectorQuote, period string, leaders bool) []any {
	sort.Slice(quotes, func(left, right int) bool {
		leftValue := quotes[left].Returns[period]
		rightValue := quotes[right].Returns[period]
		if leftValue != rightValue {
			if leaders {
				return leftValue > rightValue
			}
			return leftValue < rightValue
		}
		return quotes[left].Symbol < quotes[right].Symbol
	})
	result := make([]any, 0, min(3, len(quotes)))
	for _, quote := range quotes[:min(3, len(quotes))] {
		result = append(result, map[string]any{
			"symbol": quote.Symbol, "chgPct": quote.Returns[period],
			"turnover24hUsd": quote.Turnover, "last": quote.Last,
		})
	}
	return result
}

func symbolsOf(quotes []sectorQuote) []string {
	result := make([]string, 0, len(quotes))
	for _, quote := range quotes {
		result = append(result, quote.Symbol)
	}
	return result
}

func tableExists(tx *sql.Tx, name string) (bool, error) {
	var exists bool
	err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?)`, name).Scan(&exists)
	return exists, err
}

func median(values []float64) any {
	if len(values) == 0 {
		return nil
	}
	sort.Float64s(values)
	middle := len(values) / 2
	if len(values)%2 == 1 {
		return values[middle]
	}
	return (values[middle-1] + values[middle]) / 2
}

func validPositive(value float64) bool {
	return value > 0 && validNumber(value)
}

func validNumber(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
