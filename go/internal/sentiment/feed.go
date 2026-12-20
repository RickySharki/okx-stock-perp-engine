package sentiment

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	ape          = "apewisdom"
	trade        = "tradestie"
	hn           = "hn"
	redditPeriod = 15 * time.Minute
	hnPeriod     = 10 * time.Minute
)

var eastern, zoneErr = time.LoadLocation("America/New_York")

type source struct {
	name   string
	period time.Duration
	load   func(context.Context, *http.Client, time.Time) (batch, error)
}

func Run(ctx context.Context, db *sql.DB, client *http.Client) {
	if _, err := db.ExecContext(ctx, schema); err != nil {
		log.Print("buzz schema: ", err)
		return
	}
	var workers sync.WaitGroup
	for _, feed := range []source{{ape, redditPeriod, loadApe}, {trade, redditPeriod, loadTrade}, {hn, hnPeriod, loadHN}} {
		workers.Go(func() {
			retry := time.Minute
			for ctx.Err() == nil {
				now := time.Now()
				request, cancel := context.WithTimeout(ctx, 25*time.Second)
				data, err := feed.load(request, client, now)
				cancel()
				if err == nil {
					err = save(ctx, db, feed.name, now, data)
				}
				if ctx.Err() != nil {
					return
				}
				delay := feed.period
				if err != nil {
					log.Printf("buzz %s: %v, retry in %s", feed.name, err, retry)
					delay, retry = retry, min(2*retry, time.Hour)
				} else {
					retry = time.Minute
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		})
	}
	workers.Wait()
}

func get(ctx context.Context, client *http.Client, endpoint string, target any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "tff/1.0 (read-only sentiment monitor)")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("network error")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	const limit = 4 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(raw) > limit || json.Unmarshal(raw, target) != nil {
		return errors.New("invalid or oversized response")
	}
	return nil
}

type observation struct {
	rank, mentions, previous, upvotes, comments *int64
	label                                       string
	score                                       *float64
}

type batch struct {
	rows    map[string]observation
	stories map[string][]story
}

func count(number json.Number) *int64 {
	value, err := number.Int64()
	if err != nil || value < 0 {
		return nil
	}
	return &value
}

func ticker(raw string) string {
	name := strings.ToUpper(strings.TrimSpace(raw))
	switch name {
	case "ANT":
		return "ANTHROPIC"
	case "BRK.B", "BRK-B":
		return "BRKB"
	}
	return name
}

func loadApe(ctx context.Context, client *http.Client, _ time.Time) (batch, error) {
	data := batch{rows: make(map[string]observation)}
	for page := 1; page <= 2; page++ {
		var response struct {
			Page    int `json:"current_page"`
			Pages   int
			Results []struct {
				Ticker                  string
				Rank, Mentions, Upvotes json.Number
				Previous                json.Number `json:"mentions_24h_ago"`
			}
		}
		if err := get(ctx, client, "https://apewisdom.io/api/v1.0/filter/all-stocks/page/"+strconv.Itoa(page), &response); err != nil {
			return batch{}, err
		}
		if response.Page != page || len(response.Results) == 0 || len(response.Results) > 100 {
			return batch{}, errors.New("invalid ranking page")
		}
		for _, item := range response.Results {
			row := observation{rank: count(item.Rank), mentions: count(item.Mentions), previous: count(item.Previous), upvotes: count(item.Upvotes)}
			name := ticker(item.Ticker)
			if row.rank == nil || *row.rank < 1 || row.mentions == nil || name == "" {
				return batch{}, errors.New("invalid ranking")
			}
			if old, found := data.rows[name]; !found || *row.rank < *old.rank {
				data.rows[name] = row
			}
		}
		if response.Pages == page {
			break
		}
	}
	return data, nil
}

func loadTrade(ctx context.Context, client *http.Client, now time.Time) (batch, error) {
	if zoneErr != nil {
		return batch{}, zoneErr
	}
	var items []struct {
		Ticker, Sentiment string
		Comments          json.Number `json:"no_of_comments"`
		Score             *float64    `json:"sentiment_score"`
	}
	endpoint := "https://tradestie.com/api/v1/apps/reddit?date=" + now.In(eastern).Format(time.DateOnly)
	if err := get(ctx, client, endpoint, &items); err != nil {
		return batch{}, err
	}
	if items == nil || len(items) > 1000 {
		return batch{}, errors.New("invalid sentiment list")
	}
	data := batch{rows: make(map[string]observation)}
	for _, item := range items {
		comments := count(item.Comments)
		if comments == nil || item.Ticker == "" || len(item.Sentiment) > 32 {
			return batch{}, errors.New("invalid sentiment")
		}
		data.rows[ticker(item.Ticker)] = observation{comments: comments, score: item.Score, label: item.Sentiment}
	}
	return data, nil
}

var keywords = map[string]string{
	"ANTHROPIC": "anthropic|claude", "OPENAI": "openai|chatgpt", "SPCX": "spcx|spacex|starlink",
	"NVDA": "nvda|nvidia", "TSLA": "tsla|tesla", "MU": "mu|micron", "AMD": "amd",
	"TSM": "tsm|tsmc", "PLTR": "pltr|palantir", "GOOGL": "googl|google|deepmind",
	"MSFT": "msft|microsoft", "AVGO": "avgo|broadcom", "AAPL": "aapl|apple",
}

type story struct {
	ID       string `json:"objectID"`
	Title    string
	Created  int64 `json:"created_at_i"`
	Points   int
	Comments int `json:"num_comments"`
}

func loadHN(ctx context.Context, client *http.Client, now time.Time) (batch, error) {
	since := now.Add(-6 * time.Hour).Unix()
	query := url.Values{"tags": {"story"}, "numericFilters": {fmt.Sprintf("created_at_i>%d,created_at_i<=%d", since, now.Unix())},
		"hitsPerPage": {"1000"}, "attributesToRetrieve": {"title,points,num_comments,created_at_i,objectID"}}
	var response struct {
		Hits            []story
		NbHits, NbPages int
	}
	if err := get(ctx, client, "https://hn.algolia.com/api/v1/search_by_date?"+query.Encode(), &response); err != nil {
		return batch{}, err
	}
	if response.Hits == nil || response.NbPages > 1 || response.NbHits != len(response.Hits) {
		return batch{}, errors.New("incomplete HN window")
	}
	data := batch{rows: make(map[string]observation), stories: make(map[string][]story)}
	byWord := make(map[string]string)
	for name, words := range keywords {
		data.rows[name] = observation{}
		for _, word := range strings.Split(words, "|") {
			byWord[word] = name
		}
	}
	for _, item := range response.Hits {
		if item.Created <= since || item.Created > now.Unix() || item.Points < 10 && item.Comments < 5 {
			continue
		}
		if _, err := strconv.ParseUint(item.ID, 10, 64); err != nil || len(item.Title) > 1024 || item.Title == "" {
			continue
		}
		seen := make(map[string]bool)
		for _, word := range strings.FieldsFunc(item.Title, func(char rune) bool {
			return !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '_')
		}) {
			token := strings.ToLower(word)
			name := byWord[token]
			if name == "" || seen[name] || token == "mu" && word != "MU" {
				continue
			}
			seen[name] = true
			data.stories[name] = append(data.stories[name], item)
		}
	}
	return data, nil
}
