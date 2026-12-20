package live

import (
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"trade/shadow/internal/rules"
	"trade/shadow/internal/sentiment"
)

func buzzCount(value *int64) string {
	if value == nil {
		return "--"
	}
	return strconv.FormatInt(*value, 10)
}

func Buzz(tx *sql.Tx, symbol string, limit int) error {
	now := time.Now()
	items, err := sentiment.Latest(tx, now, symbol)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		if symbol != "" {
			return errors.New("当前 OKX 股票永续池没有这个标的")
		}
		fmt.Println("暂无新鲜热度数据")
		return nil
	}
	market := rules.NewMarket(tx, now.UnixMilli(), nil)
	fmt.Println("OKX 股票永续  * 重点池   Ape 排名/提及/较昨日变化   Tradestie 情绪分   HN 近 6h   OI 单位为张   -- 缺失或过期")
	fmt.Printf("  %-14s %4s %8s %8s %9s %8s %4s %9s %12s %10s\n", "Ticker", "Rank", "Mentions", "Delta", "Delta%", "Mood", "HN", "24h", "OI", "Funding")
	for _, item := range items[:min(limit, len(items))] {
		var active bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM active WHERE symbol=?)`, item.Symbol).Scan(&active); err != nil {
			return err
		}
		pool := " "
		if active {
			pool = "*"
		}
		resolve := market.Resolver(item.Symbol)
		quote := func(name, format string, scale float64) string {
			value, ok := resolve(rules.Input{Name: name})
			if !ok {
				return "--"
			}
			return fmt.Sprintf(format, value*scale)
		}
		change, score := "--", "--"
		if value, ok := item.Value("buzz_delta_pct"); ok {
			change = fmt.Sprintf("%+.1f%%", value)
		}
		if item.Score != nil {
			score = fmt.Sprintf("%+.3f", *item.Score)
		}
		fmt.Printf("%s %-14s %4s %8s %8s %9s %8s %4s %9s %12s %10s\n", pool, strings.TrimSuffix(item.Symbol, "-USDT-SWAP"),
			buzzCount(item.Rank), buzzCount(item.Mentions), buzzCount(item.Delta), change, score, buzzCount(item.Hits),
			quote("chg24h_pct", "%+.2f%%", 1), quote("oi", "%.3f", 1), quote("funding_rate", "%+.4f%%", 100))
	}
	if symbol == "" {
		return nil
	}
	item := items[0]
	label := "--"
	if item.Label != "" {
		label = strconv.QuoteToGraphic(item.Label)
	}
	fmt.Printf("Ape 24h 前提及 %s  赞 %s   Tradestie 评论 %s  情绪 %s\n",
		buzzCount(item.Previous), buzzCount(item.Upvotes), buzzCount(item.Comments), label)
	if item.Hits == nil || *item.Hits == 0 {
		return nil
	}
	rows, err := tx.Query(`SELECT created,points,comments,title FROM catalyst_items
		WHERE symbol=? AND received=? AND created>? AND created<=? ORDER BY created DESC,story_id LIMIT ?`,
		symbol, *item.HNStamp, now.Add(-6*time.Hour).UnixMilli(), now.UnixMilli(), limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var created int64
		var points, comments int
		var title string
		if err := rows.Scan(&created, &points, &comments, &title); err != nil {
			return err
		}
		fmt.Printf("HN %s  %d 分 %d 评论  %s\n", time.UnixMilli(created).Format("01-02 15:04"), points, comments, strconv.QuoteToGraphic(title))
	}
	return rows.Err()
}
