package bars

import "testing"

func TestPeriods(t *testing.T) {
	var input []Bar
	for index := 0; index <= 240; index++ {
		input = append(input, Bar{int64(index * 60), 1, 3, 1, 2, 1, index < 240})
	}
	for _, period := range Periods {
		output, err := Aggregate(input, period)
		if err != nil || len(output) != 240/period+1 || !output[0].Closed || output[0].Volume != float64(period) || output[len(output)-1].Closed {
			t.Fatal(period, err)
		}
	}
	partial, err := Aggregate(input[1:], 5)
	if err != nil || partial[0].TS != 300 {
		t.Fatal("partial prefix")
	}
	input[1].Closed = false
	if _, err = Aggregate(input, 5); err == nil {
		t.Fatal("open predecessor")
	}
	if _, err = Aggregate(input[2:4:4], 5); err != nil {
		t.Fatal(err)
	}
	if _, err = Aggregate([]Bar{input[0], input[2]}, 1); err == nil {
		t.Fatal("gap")
	}
}
