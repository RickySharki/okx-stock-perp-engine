package contextfeed

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

var tickers = []string{"ANT", "SOXL", "NVDA", "QQQ", "SOXX", "MU", "SNDK"}
var eastern, _ = time.LoadLocation("America/New_York")
var invalid = errors.New("invalid feed")

type quote struct {
	ticker          string
	ts              int64
	price, previous float64
}

func LatestRegularOpen(now time.Time) time.Time {
	year, month, day := now.In(eastern).Date()
	open := time.Date(year, month, day, 9, 30, 0, 0, eastern)
	for open.After(now) || !session(open) {
		open = open.AddDate(0, 0, -1)
	}
	return open
}

func session(now time.Time) bool {
	local := now.In(eastern)
	year, month, day := local.Date()
	weekday := local.Weekday()
	if weekday == time.Saturday || weekday == time.Sunday || local.Hour() < 4 || local.Hour() >= 20 {
		return false
	}
	if month == time.January && (day == 1 || day == 2 && weekday == time.Monday) {
		return false
	}
	if weekday == time.Monday && ((month == time.January || month == time.February) && day >= 15 && day <= 21 ||
		month == time.May && day >= 25 || month == time.September && day <= 7) {
		return false
	}
	if month == time.November && weekday == time.Thursday && day >= 22 && day <= 28 {
		return false
	}
	for _, holiday := range []int{619, 704, 1225} {
		date := int(month)*100 + day
		if date == holiday || weekday == time.Friday && date == holiday-1 || weekday == time.Monday && date == holiday+1 {
			return false
		}
	}
	century := year / 100
	golden := year % 19
	epact := (19*golden + century - century/4 - (century-(century+8)/25+1)/3 + 15) % 30
	offset := (32 + 2*(century%4) + 2*(year%100/4) - epact - year%4) % 7
	paschal := epact + offset - 7*((golden+11*epact+22*offset)/451) + 114
	goodFriday := time.Date(year, time.Month(paschal/31), paschal%31-1, 0, 0, 0, 0, eastern)
	return local.YearDay() != goodFriday.YearDay()
}

func validQuote(item quote, now time.Time) bool {
	return slices.Contains(tickers, item.ticker) && item.price > 0 && !math.IsInf(item.price, 0) &&
		item.ts <= now.Unix()+2 && item.ts >= now.Unix()-75 && session(now) && session(time.Unix(item.ts, 0))
}

func spotSources() []source {
	result := []source{{"spot/cnbc", "https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol?symbols=" + strings.Join(tickers, "%7C") + "&requestMethod=itv&noform=1&partnerId=2&fund=1&exthrs=1&output=json&events=1", 8 * time.Second, cnbc}}
	for _, ticker := range tickers {
		result = append(result, source{"spot/yahoo/" + ticker, "https://query1.finance.yahoo.com/v8/finance/chart/" + ticker + "?interval=1m&range=1d&includePrePost=true", 25 * time.Second, func(body []byte) (batch, error) { return yahoo(body, ticker) }})
	}
	return result
}

func positive(value any) float64 {
	number, err := strconv.ParseFloat(strings.ReplaceAll(fmt.Sprint(value), ",", ""), 64)
	if err != nil || number <= 0 || math.IsNaN(number) || math.IsInf(number, 0) {
		return 0
	}
	return number
}

func stamp(value any) int64 {
	if number := positive(value); number > 0 {
		if number >= 1e12 {
			number /= 1000
		}
		return int64(number)
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		if parsed, err := time.ParseInLocation(layout, fmt.Sprint(value), eastern); err == nil {
			return parsed.Unix()
		}
	}
	return 0
}

func cnbc(body []byte) (batch, error) {
	var payload struct {
		FormattedQuoteResult struct{ FormattedQuote []map[string]any }
	}
	if json.Unmarshal(body, &payload) != nil {
		return batch{}, invalid
	}
	var result batch
	for _, row := range payload.FormattedQuoteResult.FormattedQuote {
		ticker, _ := row["symbol"].(string)
		if !slices.Contains(tickers, ticker) || row["code"] != nil && fmt.Sprint(row["code"]) != "0" {
			continue
		}
		extended, _ := row["ExtendedMktQuote"].(map[string]any)
		status, _ := row["curmktstatus"].(string)
		kind, _ := extended["type"].(string)
		if status == "" {
			status = kind
		}
		candidates := []map[string]any{row}
		if (status == "PRE_MKT" || status == "POST_MKT") && (kind == "" || kind == status) {
			candidates = append(candidates, extended)
		}
		for _, candidate := range candidates {
			ts := stamp(candidate["last_time"])
			if ts == 0 {
				ts = stamp(candidate["timestamp"])
			}
			price := positive(candidate["last"])
			if ts > 0 && price > 0 {
				result.quotes = append(result.quotes, quote{ticker, ts, price, positive(row["previous_day_closing"])})
			}
		}
	}
	if len(result.quotes) == 0 {
		return batch{}, invalid
	}
	return result, nil
}

func yahoo(body []byte, ticker string) (batch, error) {
	var payload struct {
		Chart struct {
			Result []struct {
				Meta       map[string]any
				Timestamp  []int64
				Indicators struct{ Quote []struct{ Close []float64 } }
			}
		}
	}
	if json.Unmarshal(body, &payload) != nil || len(payload.Chart.Result) == 0 {
		return batch{}, invalid
	}
	row := payload.Chart.Result[0]
	meta := row.Meta
	if meta["symbol"] != ticker || meta["currency"] != "USD" || meta["exchangeTimezoneName"] != "America/New_York" ||
		(meta["instrumentType"] != "EQUITY" && meta["instrumentType"] != "ETF") {
		return batch{}, invalid
	}
	previous := positive(meta["chartPreviousClose"])
	if previous == 0 {
		previous = positive(meta["previousClose"])
	}
	var result batch
	add := func(ts int64, price float64) {
		if ts > 0 && price > 0 {
			result.quotes = append(result.quotes, quote{ticker, ts, price, previous})
		}
	}
	for _, period := range []string{"preMarket", "regularMarket", "postMarket"} {
		add(stamp(meta[period+"Time"]), positive(meta[period+"Price"]))
	}
	if len(row.Indicators.Quote) > 0 {
		closes := row.Indicators.Quote[0].Close
		for index := min(len(closes), len(row.Timestamp)) - 1; index >= 0; index-- {
			if closes[index] > 0 {
				add(row.Timestamp[index], closes[index])
				break
			}
		}
	}
	if len(result.quotes) == 0 {
		return batch{}, invalid
	}
	return result, nil
}
