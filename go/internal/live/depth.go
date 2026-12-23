package live

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"
)

const depthSchema = `
CREATE TABLE IF NOT EXISTS depth(symbol TEXT PRIMARY KEY,ts INTEGER,received INTEGER,seq INTEGER,bids TEXT,asks TEXT);
`

type depthUpdate struct {
	Bids, Asks       [][]string
	Ts               string
	PrevSeqID, SeqID *int64
}

type depthLevel struct {
	price float64
	raw   []string
}

type depthSide []depthLevel

func (side *depthSide) merge(rows [][]string, direction float64) error {
	for _, row := range rows {
		if len(row) != 4 || row[2] != "0" {
			return errors.New("invalid depth level")
		}
		price, priceErr := strconv.ParseFloat(row[0], 64)
		size, sizeErr := strconv.ParseFloat(row[1], 64)
		_, countErr := strconv.ParseUint(row[3], 10, 64)
		if priceErr != nil || sizeErr != nil || countErr != nil || !(price > 0 && price <= math.MaxFloat64 && size >= 0 && size <= math.MaxFloat64) {
			return errors.New("invalid depth numbers")
		}
		index, found := slices.BinarySearchFunc(*side, price, func(level depthLevel, target float64) int {
			return cmp.Compare(direction*level.price, direction*target)
		})
		switch {
		case size == 0 && found:
			*side = slices.Delete(*side, index, index+1)
		case size == 0:
			continue
		case found:
			(*side)[index] = depthLevel{price, row}
		default:
			*side = slices.Insert(*side, index, depthLevel{price, row})
		}
	}
	if len(*side) > 400 {
		*side = (*side)[:400]
	}
	return nil
}

func (side depthSide) topJSON() string {
	var levels [20][]string
	for index := range levels {
		levels[index] = side[index].raw
	}
	raw, _ := json.Marshal(levels)
	return string(raw)
}

type depthBook struct {
	bids, asks        depthSide
	ts, received, seq int64
	dirty, published  bool
}

func (book *depthBook) apply(action string, update depthUpdate, received int64) (err error) {
	defer func() {
		if err != nil {
			*book = depthBook{published: book.published}
		}
	}()
	stamp := millis(update.Ts)
	if update.PrevSeqID == nil || update.SeqID == nil || *update.SeqID < 0 || update.Bids == nil || update.Asks == nil || stamp <= 0 || stamp > received+1000 {
		return errors.New("invalid depth frame")
	}
	prev, seq := *update.PrevSeqID, *update.SeqID
	switch action {
	case "snapshot":
		if prev != -1 || stamp < book.ts {
			return errors.New("invalid depth snapshot")
		}
		book.bids, book.asks = nil, nil
	case "update":
		if book.received == 0 || prev != book.seq || seq < prev || stamp < book.ts {
			return errors.New("depth sequence gap")
		}
		if seq == prev {
			if len(update.Bids)+len(update.Asks) != 0 {
				return errors.New("duplicate depth sequence")
			}
			return nil
		}
	default:
		return errors.New("unknown depth action")
	}
	if err := book.bids.merge(update.Bids, -1); err != nil {
		return err
	}
	if err := book.asks.merge(update.Asks, 1); err != nil {
		return err
	}
	if len(book.bids) > 0 && len(book.asks) > 0 && book.bids[0].price >= book.asks[0].price {
		return errors.New("crossed depth")
	}
	book.ts, book.received, book.seq, book.dirty = stamp, received, seq, true
	return nil
}

func (book *depthBook) ready(now int64) bool {
	return len(book.bids) >= 20 && len(book.asks) >= 20 &&
		now-book.ts <= 15000 && now-book.received <= 15000 && book.ts <= now+1000 && book.received <= now+1000
}

func (api *client) flushDepth(ctx context.Context, books map[string]*depthBook, now time.Time) (bool, error) {
	ready := len(books) > 0
	changed := false
	for _, book := range books {
		valid := book.ready(now.UnixMilli())
		ready = ready && valid
		changed = changed || valid != book.published || valid && book.dirty
	}
	if !changed {
		return ready, nil
	}
	tx, err := api.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	for symbol, book := range books {
		if !book.ready(now.UnixMilli()) {
			if book.published {
				_, err = tx.ExecContext(ctx, `DELETE FROM depth WHERE symbol=?`, symbol)
			}
		} else if book.dirty || !book.published {
			_, err = tx.ExecContext(ctx, `INSERT OR REPLACE INTO depth(symbol,ts,received,seq,bids,asks) VALUES(?,?,?,?,?,?)`,
				symbol, book.ts, book.received, book.seq, book.bids.topJSON(), book.asks.topJSON())
		}
		if err != nil {
			return false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	for _, book := range books {
		book.published, book.dirty = book.ready(now.UnixMilli()), false
	}
	return ready, nil
}
