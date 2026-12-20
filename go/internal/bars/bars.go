package bars

import "fmt"

var Periods = [...]int{1, 5, 15, 60, 240}

type Bar struct {
	TS                             int64
	Open, High, Low, Close, Volume float64
	Closed                         bool
}

func Aggregate(input []Bar, minutes int) ([]Bar, error) {
	if minutes <= 0 {
		return nil, fmt.Errorf("invalid period")
	}
	width := int64(minutes) * 60
	var result []Bar
	for index, bar := range input {
		if bar.TS < 0 || bar.TS%60 != 0 || bar.Low <= 0 || bar.Low > min(bar.Open, bar.Close) || bar.High < max(bar.Open, bar.Close) || bar.Volume < 0 {
			return nil, fmt.Errorf("bars[%d] invalid OHLCV or timestamp", index)
		}
		if index > 0 && (!input[index-1].Closed || bar.TS != input[index-1].TS+60) {
			return nil, fmt.Errorf("bars[%d] gap or unclosed predecessor", index)
		}
		start := bar.TS / width * width
		if start < input[0].TS {
			continue
		}
		if start == bar.TS {
			result = append(result, bar)
		} else {
			current := &result[len(result)-1]
			current.High = max(current.High, bar.High)
			current.Low = min(current.Low, bar.Low)
			current.Close = bar.Close
			current.Volume += bar.Volume
		}
		result[len(result)-1].Closed = bar.Closed && bar.TS+60 == start+width
	}
	return result, nil
}
