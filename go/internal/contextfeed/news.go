package contextfeed

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/mail"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"
)

type Article struct {
	Unix       int64
	Title, URL string
}

var target = regexp.MustCompile(`(?i)\b(nvda|nvidia|anthropic|claude|soxl|semiconductors?|chips?|tsmc?|amd|broadcom|avgo|ai|fed|fomc|cpi|tariffs?|nasdaq|blackwell|rubin)\b`)

func newsSources() []source {
	var feeds []source
	for _, feed := range []struct{ name, address string }{
		{"FOMC", "https://www.federalreserve.gov/feeds/press_monetary.xml"},
		{"NVIDIA_IR", "https://investor.nvidia.com/rss/pressrelease.aspx"},
		{"YAHOO_SEMI", "https://feeds.finance.yahoo.com/rss/2.0/headline?s=NVDA,SOXL,TSM,AMD,AVGO&region=US&lang=en-US"},
		{"CNBC_TECH", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=19854910"},
		{"CNBC_MARKETS", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114"},
	} {
		feeds = append(feeds, source{feed.name, feed.address, 90 * time.Second, func(body []byte) (batch, error) {
			return rss(body, strings.HasPrefix(feed.name, "CNBC"))
		}})
	}
	return feeds
}

func published(values ...string) int64 {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if parsed, err := mail.ParseDate(value); err == nil {
			return parsed.Unix()
		}
		for _, layout := range []string{time.RFC3339, time.DateOnly} {
			if parsed, err := time.Parse(layout, value); err == nil {
				return parsed.Unix()
			}
		}
	}
	return 0
}

func (data *batch) add(ts int64, title, link string) {
	if ts <= 0 {
		return
	}
	title = strings.Join(strings.Fields(strings.Map(func(char rune) rune {
		if unicode.IsControl(char) {
			return ' '
		}
		return char
	}, title)), " ")
	if title == "" {
		return
	}
	if chars := []rune(title); len(chars) > 500 {
		title = string(chars[:500])
	}
	link = strings.TrimSpace(link)
	if parsed, err := url.Parse(link); err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		link = ""
	}
	data.items = append(data.items, Article{ts, title, link})
}

type entry struct {
	Title     string `xml:"title"`
	Published string `xml:"published"`
	Updated   string `xml:"updated"`
	Date      string `xml:"pubDate"`
	Links     []struct {
		Href string `xml:"href,attr"`
		Rel  string `xml:"rel,attr"`
		Text string `xml:",chardata"`
	} `xml:"link"`
}

func rss(body []byte, filter bool) (batch, error) {
	return parseFeed(body, filter, 30)
}

func parseFeed(body []byte, filter bool, limit int) (batch, error) {
	var payload struct {
		Items   []entry `xml:"channel>item"`
		Entries []entry `xml:"entry"`
	}
	if xml.Unmarshal(body, &payload) != nil || len(payload.Items)+len(payload.Entries) == 0 {
		return batch{}, invalid
	}
	var data batch
	for _, item := range append(payload.Items, payload.Entries...) {
		if filter && !target.MatchString(item.Title) {
			continue
		}
		var link string
		for _, candidate := range item.Links {
			if candidate.Rel != "" && candidate.Rel != "alternate" {
				continue
			}
			link = candidate.Href
			if link == "" {
				link = candidate.Text
			}
			if link != "" {
				break
			}
		}
		data.add(published(item.Date, item.Published, item.Updated), item.Title, link)
		if len(data.items) >= limit {
			break
		}
	}
	return data, nil
}

func RSS(body []byte) ([]Article, error) {
	data, err := parseFeed(body, false, 100)
	return data.items, err
}

var accession = regexp.MustCompile(`^\d{10}-\d{2}-\d{6}$`)

func Filings(body []byte, symbol, cik string) ([]Article, error) {
	var payload struct {
		Filings struct {
			Recent struct {
				AccessionNumber, Form, FilingDate, AcceptanceDateTime, PrimaryDocDescription []string
			}
		}
	}
	if json.Unmarshal(body, &payload) != nil {
		return nil, invalid
	}
	recent := payload.Filings.Recent
	if recent.Form == nil || recent.AccessionNumber == nil {
		return nil, invalid
	}
	var data batch
	for index := range min(len(recent.Form), len(recent.AccessionNumber)) {
		number := recent.AccessionNumber[index]
		form := recent.Form[index]
		switch strings.TrimSuffix(form, "/A") {
		case "8-K", "6-K", "4":
		default:
			continue
		}
		if !accession.MatchString(number) {
			continue
		}
		get := func(values []string) string {
			if index >= len(values) {
				return ""
			}
			return values[index]
		}
		link := fmt.Sprintf("https://www.sec.gov/Archives/edgar/data/%s/%s/%s-index.html", strings.TrimLeft(cik, "0"), strings.ReplaceAll(number, "-", ""), number)
		if strings.HasPrefix(form, "4") {
			form = "Form " + form
		}
		data.add(published(get(recent.AcceptanceDateTime), get(recent.FilingDate)), symbol+" "+form+" "+get(recent.PrimaryDocDescription), link)
		if len(data.items) == 30 {
			break
		}
	}
	return data.items, nil
}
