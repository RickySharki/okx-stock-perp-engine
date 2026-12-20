package catalyst

import (
	"cmp"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"trade/shadow/internal/contextfeed"
)

type story struct {
	key, title, link    string
	sourceMS, published int64
	tickers             []string
	number              int64
}

var invalid = errors.New("invalid news payload")
var statusPath = regexp.MustCompile(`^/(?:[^/]+|i/web)/status(?:es)?/([0-9]{15,20})(?:/|$)`)
var eqnPath = regexp.MustCompile(`^/(?:main|tradfi|monitor)/([0-9]+)/?$`)

func snowflake(link string) (string, int64) {
	parsed, err := url.Parse(link)
	if err != nil || parsed.User != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return "", 0
	}
	switch strings.TrimPrefix(strings.ToLower(parsed.Hostname()), "www.") {
	case "twitter.com", "x.com", "mobile.twitter.com", "mobile.x.com":
	default:
		return "", 0
	}
	match := statusPath.FindStringSubmatch(parsed.Path)
	if match == nil {
		return "", 0
	}
	id, err := strconv.ParseUint(match[1], 10, 63)
	if err != nil || id == 0 {
		return "", 0
	}
	return "x:" + match[1], int64(id>>22) + 1288834974657
}

func clean(text string) string {
	text = strings.Join(strings.Fields(strings.Map(func(char rune) rune {
		if unicode.IsControl(char) || unicode.In(char, unicode.Cf) {
			return ' '
		}
		return char
	}, text)), " ")
	if chars := []rune(text); len(chars) > 500 {
		return string(chars[:500])
	}
	return text
}

var names = map[string]string{
	"anthropic": "ANTHROPIC", "claude": "ANTHROPIC", "openai": "OPENAI", "chatgpt": "OPENAI",
	"nvidia": "NVDA", "英伟达": "NVDA", "blackwell": "NVDA", "rubin": "NVDA", "spacex": "SPCX", "starlink": "SPCX",
	"tesla": "TSLA", "特斯拉": "TSLA", "micron": "MU", "美光": "MU", "broadcom": "AVGO", "博通": "AVGO",
	"tsmc": "TSM", "台积电": "TSM", "amazon": "AMZN", "亚马逊": "AMZN", "apple": "AAPL", "苹果": "AAPL",
	"microsoft": "MSFT", "微软": "MSFT", "alphabet": "GOOGL", "google": "GOOGL", "谷歌": "GOOGL",
	"meta": "META", "amd": "AMD", "sandisk": "SNDK", "intel": "INTC", "英特尔": "INTC",
}
var words = regexp.MustCompile(`\$?[A-Za-z][A-Za-z0-9.]*`)
var macro = regexp.MustCompile(`(?i)\b(fed|fomc|cpi|pce|nonfarm|tariffs?|nasdaq|s&p 500|treasur(?:y|ies)|powell)\b|美联储|通胀|关税|非农|纳指|美债`)
var sector = regexp.MustCompile(`(?i)\b(ai|semiconductors?|chips?|gpu|llm|artificial intelligence)\b|人工智能|半导体|芯片`)

func targets(text string) []string {
	var symbols []string
	for _, word := range words.FindAllString(text, -1) {
		word = strings.TrimSuffix(word, ".")
		ticker := names[strings.ToLower(word)]
		if strings.HasPrefix(word, "$") {
			ticker = strings.ToUpper(word[1:])
		}
		switch strings.ToUpper(word) {
		case "NVDA", "SPCX", "TSLA", "AVGO", "AAPL", "GOOGL", "MSFT", "AMZN", "SOXL", "SOXS", "TSM", "QQQ", "SPY", "SNDK", "MU", "INTC":
			ticker = strings.ToUpper(word)
		case "$ANT":
			ticker = "ANTHROPIC"
		}
		if ticker != "" && !slices.Contains(symbols, ticker) {
			symbols = append(symbols, ticker)
		}
	}
	for name, ticker := range names {
		if name[0] >= 128 && strings.Contains(text, name) && !slices.Contains(symbols, ticker) {
			symbols = append(symbols, ticker)
		}
	}
	if len(symbols) == 0 {
		if macro.MatchString(text) {
			return []string{"QQQ", "SPY"}
		}
		if sector.MatchString(text) {
			return []string{"QQQ"}
		}
	}
	return symbols
}

type wire struct {
	No, Timestamp     int64
	Time, Zh, En, URL string
	Original          string `json:"source_url"`
	Headline          string `json:"news_title"`
}

func (item wire) decode() story {
	published := item.Timestamp * 1000
	if item.Time != "" {
		stamp, err := time.Parse(time.RFC3339Nano, item.Time)
		if err != nil {
			return story{}
		}
		published = stamp.UnixMilli()
	}
	title := clean(cmp.Or(item.Zh, item.En, item.Headline))
	link := cmp.Or(item.Original, item.URL)
	key, sourceMS := snowflake(link)
	if sourceMS > published+1000 {
		sourceMS = 0
	}
	if item.No == 0 {
		if parsed, err := url.Parse(item.URL); err == nil && parsed.Hostname() == "eqn.news" {
			if match := eqnPath.FindStringSubmatch(parsed.Path); match != nil {
				item.No, _ = strconv.ParseInt(match[1], 10, 64)
			}
		}
	}
	if key == "" {
		if item.Original != "" {
			key = "eqn:" + item.Original
		} else if item.No > 0 {
			key = "eqn:" + strconv.FormatInt(item.No, 10)
		} else {
			key = "eqn:" + cmp.Or(link, title)
		}
	}
	return story{key: key, title: title, link: link, sourceMS: sourceMS, published: published, tickers: targets(title + " " + item.En), number: item.No}
}

func tradfi(body []byte) ([]story, error) {
	var payload struct{ Items []wire }
	if json.Unmarshal(body, &payload) != nil || payload.Items == nil {
		return nil, invalid
	}
	var result []story
	for _, item := range payload.Items {
		result = append(result, item.decode())
	}
	return result, nil
}

func incidents(body []byte) ([]story, error) {
	var payload struct {
		Incidents []struct {
			ID, Name, Status, Shortlink string
			Updated                     string `json:"updated_at"`
			Updates                     []struct {
				ID, Status, Body string
				Created          string `json:"created_at"`
			} `json:"incident_updates"`
		}
	}
	if json.Unmarshal(body, &payload) != nil || payload.Incidents == nil {
		return nil, invalid
	}
	var result []story
	for _, incident := range payload.Incidents {
		add := func(id, stamp, status, detail string) {
			when, err := time.Parse(time.RFC3339Nano, stamp)
			if err != nil || id == "" {
				return
			}
			result = append(result, story{key: "claude:" + id, title: clean(incident.Name + " [" + status + "] " + detail), link: incident.Shortlink,
				sourceMS: when.UnixMilli(), published: when.UnixMilli(), tickers: []string{"ANTHROPIC"}})
		}
		if len(incident.Updates) == 0 {
			add(incident.ID+":"+incident.Updated, incident.Updated, incident.Status, "")
		}
		for _, update := range incident.Updates {
			add(update.ID, update.Created, update.Status, update.Body)
		}
	}
	return result, nil
}

func official(items []contextfeed.Article, ticker string) []story {
	var result []story
	for _, item := range items {
		tickers := []string{ticker}
		if ticker == "AWS" {
			text := strings.ToLower(item.Title)
			tickers = nil
			if strings.Contains(text, "claude") || strings.Contains(text, "bedrock") {
				tickers = append(tickers, "ANTHROPIC")
			}
			if strings.Contains(text, "trainium") {
				tickers = append(tickers, "NVDA")
			}
			if len(tickers) == 0 {
				continue
			}
		}
		result = append(result, story{key: cmp.Or(item.URL, ticker+":"+item.Title), title: clean(item.Title), link: item.URL,
			sourceMS: item.Unix * 1000, published: item.Unix * 1000, tickers: tickers})
	}
	return result
}
