package live

import (
	"context"
	"log"
	"slices"
	"strings"
	"sync"
	"time"
)

func pause(ctx context.Context, delay time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return true
	}
}

func (api *client) follow(ctx context.Context, source feed) {
	delay := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := api.connect(ctx, source)
		if ctx.Err() != nil {
			return
		}
		log.Printf("%s retry: %v", source.name, err)
		_ = api.status(source.name, "offline")
		if time.Since(start) > time.Minute {
			delay = time.Second
		}
		if !pause(ctx, delay) {
			return
		}
		delay = min(delay*2, 30*time.Second)
	}
}

func (api *client) setActive(hot []string) error {
	tx, err := api.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`DELETE FROM active`); err != nil {
		return err
	}
	for _, symbol := range hot {
		if _, err = tx.Exec(`INSERT INTO active VALUES(?)`, symbol); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(`DELETE FROM live WHERE channel IN ('books5','tickers','funding-rate','mark-price','open-interest','price-limit','index-tickers') AND symbol NOT IN (SELECT symbol FROM active)`); err != nil {
		return err
	}
	return tx.Commit()
}

func (api *client) rotate(ctx context.Context) {
	var previous []string
	var workers sync.WaitGroup
	var stop context.CancelFunc
	defer func() {
		if stop != nil {
			stop()
		}
		workers.Wait()
	}()
	for ctx.Err() == nil {
		hot, err := api.refreshUniverse(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Print("universe: ", err)
			}
			if !pause(ctx, 30*time.Second) {
				return
			}
			continue
		}
		slices.Sort(hot)
		if !slices.Equal(hot, previous) {
			if stop != nil {
				stop()
				workers.Wait()
			}
			previous = slices.Clone(hot)
			if err := api.setActive(hot); err != nil {
				log.Print(err)
				previous = nil
				if !pause(ctx, 10*time.Second) {
					return
				}
				continue
			}
			derivative := feed{name: "reference", endpoint: "public"}
			for _, symbol := range hot {
				derivative.args = append(derivative.args,
					map[string]string{"channel": "price-limit", "instId": symbol},
					map[string]string{"channel": "index-tickers", "instId": strings.TrimSuffix(symbol, "-USDT-SWAP") + "-USD"})
			}
			sources := []feed{
				derivative,
				{name: "liquidations", endpoint: "public", args: []map[string]string{{"channel": "liquidation-orders", "instType": "SWAP"}}},
			}
			sources = append(sources, marketFeeds(hot, "-pool")...)
			sub, cancel := context.WithCancel(ctx)
			stop = cancel
			workers.Go(func() {
				for sub.Err() == nil {
					api.enrich(sub, hot)
					if !pause(sub, 5*time.Minute) {
						return
					}
				}
			})
			for _, source := range sources {
				source := source
				workers.Go(func() { api.follow(sub, source) })
				if !pause(ctx, 250*time.Millisecond) {
					cancel()
					return
				}
			}
			log.Printf("stock pool %d", len(hot))
		}
		if !pause(ctx, 5*time.Minute) {
			return
		}
	}
}
