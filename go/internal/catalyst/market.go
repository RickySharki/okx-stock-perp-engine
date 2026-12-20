package catalyst

import (
	"math"
	"sync"
)

type Engine struct {
	mu      sync.Mutex
	specs   map[string]float64
	market  map[string]*tape
	pending chan job
}

func New() *Engine {
	return &Engine{market: make(map[string]*tape), pending: make(chan job, 256)}
}

type Tick struct {
	Received, Stamp, TradeID            int64
	Last, Bid, Ask, OI, Price, Quantity float64
}

type point struct {
	At, LastTS, BookTS, OITS      int64
	Last, Bid, Ask, OI, Buy, Sell float64
}

type tape struct {
	current   point
	lastTrade int64
	buckets   [200][]point
}

func valid(value float64) bool {
	return value > 0 && !math.IsInf(value, 0)
}

func (engine *Engine) Reset(symbols []string) {
	engine.mu.Lock()
	defer engine.mu.Unlock()
	for _, symbol := range symbols {
		delete(engine.market, symbol)
	}
}

func (engine *Engine) Observe(symbol string, tick Tick) {
	if tick.Stamp <= 0 || tick.Received <= 0 || tick.Stamp > tick.Received+1000 {
		return
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	multiplier := engine.specs[symbol]
	if !valid(multiplier) {
		return
	}
	history := engine.market[symbol]
	if history == nil {
		history = &tape{}
		engine.market[symbol] = history
	}
	current := &history.current
	if tick.Received < current.At {
		return
	}
	switch {
	case valid(tick.Last) && tick.Stamp >= current.LastTS:
		current.Last, current.LastTS = tick.Last, tick.Stamp
	case valid(tick.Bid) && valid(tick.Ask) && tick.Ask >= tick.Bid && tick.Stamp >= current.BookTS:
		current.Bid, current.Ask, current.BookTS = tick.Bid, tick.Ask, tick.Stamp
	case valid(tick.OI) && tick.Stamp > current.OITS:
		current.OI, current.OITS = tick.OI, tick.Stamp
	case valid(tick.Price) && tick.TradeID > history.lastTrade:
		usd := tick.Price * tick.Quantity * multiplier
		if !valid(math.Abs(usd)) {
			return
		}
		if tick.Received-tick.Stamp > 3000 {
			delete(engine.market, symbol)
			return
		}
		history.lastTrade = tick.TradeID
		if usd > 0 {
			current.Buy += usd
		} else {
			current.Sell -= usd
		}
	default:
		return
	}
	current.At = tick.Received
	second := tick.Received / 1000
	bucket := &history.buckets[second%int64(len(history.buckets))]
	if len(*bucket) > 0 && (*bucket)[0].At/1000 != second {
		*bucket = (*bucket)[:0]
	}
	*bucket = append(*bucket, *current)
}

func (history *tape) at(at int64) (point, bool) {
	if history == nil {
		return point{}, false
	}
	for second := at / 1000; second >= max(0, at/1000-5); second-- {
		bucket := history.buckets[second%int64(len(history.buckets))]
		for index := len(bucket) - 1; index >= 0; index-- {
			sample := bucket[index]
			if sample.At > at || sample.At/1000 != second {
				continue
			}
			return sample, sample.LastTS > 0 && sample.BookTS > 0 && sample.OITS > 0 &&
				at-sample.LastTS <= 5000 && at-sample.BookTS <= 5000 && at-sample.OITS <= 30000
		}
	}
	return point{}, false
}

func (sample point) spread() float64 {
	return 20000 * (sample.Ask - sample.Bid) / (sample.Ask + sample.Bid)
}

type window struct {
	ReturnBP, BuyUSD, SellUSD float64
}

func movement(from, to point) (window, bool) {
	buy, sell := to.Buy-from.Buy, to.Sell-from.Sell
	if buy < 0 || sell < 0 || !valid(buy+sell) || !valid(from.Last) || !valid(to.Last) {
		return window{}, false
	}
	return window{(to.Last/from.Last - 1) * 10000, buy, sell}, true
}

func (span window) bias() float64 {
	return (span.BuyUSD - span.SellUSD) / (span.BuyUSD + span.SellUSD)
}

type baseline struct {
	Prepriced *int
	Arrival   point
	Windows   [3]*window
	Direction float64
}

func clamp(value float64) float64 { return min(1, max(0, value)) }

func score(value float64) *int {
	result := int(math.Round(clamp(value) * 100))
	return &result
}

func (engine *Engine) before(symbol string, at int64) baseline {
	engine.mu.Lock()
	defer engine.mu.Unlock()
	history := engine.market[symbol]
	current, ok := history.at(at)
	base := baseline{Arrival: current}
	if !ok {
		return base
	}
	var strength, trend float64
	for index, duration := range []int64{15, 60, 180} {
		start, ready := history.at(at - duration*1000)
		span, present := movement(start, current)
		if !ready || !present {
			continue
		}
		base.Windows[index] = &span
		direction := math.Copysign(1, span.ReturnBP)
		scale := max(3*current.spread(), []float64{12, 24, 40}[index])
		move := clamp(math.Abs(span.ReturnBP) / scale)
		weight := []float64{.5, .3, .2}[index]
		strength += weight * move * (.7 + .3*clamp(direction*span.bias()))
		trend += direction * weight * move
	}
	for _, span := range base.Windows {
		if span == nil {
			return base
		}
	}
	base.Prepriced = score(strength)
	if trend != 0 {
		base.Direction = math.Copysign(1, trend)
	}
	return base
}

type assessment struct {
	Status              string
	Impulse, Exhaustion *int
	Flow                *window
	Efficiency          *float64
	PeakBP, Direction   float64
	End                 point
}

func (engine *Engine) after(symbol string, start, end int64, base baseline) assessment {
	engine.mu.Lock()
	defer engine.mu.Unlock()
	history := engine.market[symbol]
	current, ready := history.at(end)
	result := assessment{Status: "UNCERTAIN", End: current}
	initial, ok := history.at(start)
	if !ok || !ready || initial != base.Arrival || base.Prepriced == nil ||
		current.LastTS <= initial.LastTS || current.BookTS <= initial.BookTS {
		return result
	}
	span, present := movement(initial, current)
	if !present {
		return result
	}
	result.Flow = &span
	direction := base.Direction
	if *base.Prepriced < 60 || direction == 0 {
		direction = 0
	}
	floor := max(2, initial.spread())
	var high, low float64
	for second := start / 1000; second <= end/1000; second++ {
		for _, sample := range history.buckets[second%int64(len(history.buckets))] {
			if sample.At <= start || sample.At > end {
				continue
			}
			move := (sample.Last/initial.Last - 1) * 10000
			high, low = max(high, move), min(low, move)
			if direction == 0 && math.Abs(move) >= floor {
				direction = math.Copysign(1, move)
			}
		}
	}
	if direction == 0 {
		direction = math.Copysign(1, span.BuyUSD-span.SellUSD)
	}
	result.Direction = direction
	result.PeakBP = max(high*direction, low*direction)
	net := span.BuyUSD - span.SellUSD
	signed := direction * span.ReturnBP
	efficiency := signed / max(math.Abs(net), 10000)
	result.Efficiency = &efficiency
	strength := clamp(signed / max(8, 3*floor))
	aligned := clamp(direction * span.bias())
	prior := base.Windows[1]
	normal := max(10000, (prior.BuyUSD+prior.SellUSD)*float64(end-start)/60000)
	volume := clamp(math.Abs(net) / normal)
	result.Impulse = score(.5*strength + .3*aligned + .2*volume*aligned)
	giveback := clamp((result.PeakBP - signed) / max(result.PeakBP, 2*floor))
	stall := aligned * volume * (1 - clamp(efficiency*10000/floor))
	widen := clamp(current.spread()/max(initial.spread(), 1) - 1)
	result.Exhaustion = score(max(.8*giveback, .75*stall) + .2*widen)
	switch {
	case signed <= -floor:
		result.Status = "PULLBACK"
	case *result.Exhaustion >= 65:
		result.Status = "EXHAUSTED"
	case *result.Impulse >= 60 && signed >= floor && current.OITS > initial.OITS && current.OI < initial.OI*.999:
		result.Status = "SQUEEZE"
	case *base.Prepriced >= 60:
		result.Status = "PREPRICED"
	case *result.Impulse >= 60 && signed >= floor:
		result.Status = "FRESH"
	}
	return result
}
