package main

import (
	"slices"
	"testing"
)

func TestNormalizeArgs(t *testing.T) {
	cases := []struct {
		in   []string
		want []string
	}{
		{[]string{"tff"}, []string{"tff"}},
		{[]string{"tff", "account"}, []string{"tff", "account"}},
		{[]string{"tff", "events --pending"}, []string{"tff", "events", "--pending"}},
		{[]string{"tff", "news -n 10"}, []string{"tff", "news", "-n", "10"}},
		{[]string{"tff", "decide --all-pending", "--reason", "with spaces"}, []string{"tff", "decide", "--all-pending", "--reason", "with spaces"}},
	}
	for _, tc := range cases {
		got := normalizeArgs(tc.in)
		if !slices.Equal(got, tc.want) {
			t.Fatalf("normalizeArgs(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestIntelSchema(t *testing.T) {
	for _, item := range schemas {
		if item.Command == "intel" {
			if !item.ReadOnly || len(item.Flags) != 1 || item.Flags[0].Name != "symbol" || !item.Flags[0].Required {
				t.Fatalf("intel schema = %+v", item)
			}
			return
		}
	}
	t.Fatal("intel schema missing")
}
