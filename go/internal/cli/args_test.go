package cli

import (
	"slices"
	"testing"
)

func TestInterspersed(t *testing.T) {
	tests := []struct {
		name string
		in   []string
		want []string
	}{
		{"event id after flag", []string{"event-1", "--route"}, []string{"--route", "event-1"}},
		{"value flag after symbol", []string{"SOXL", "--limit", "10"}, []string{"--limit", "10", "SOXL"}},
		{"negative value", []string{"--price", "-1.25", "SOXL"}, []string{"--price", "-1.25", "SOXL"}},
		{"equals value", []string{"SOXL", "--limit=10"}, []string{"--limit=10", "SOXL"}},
		{"boolean flag", []string{"SOXL", "--pending"}, []string{"--pending", "SOXL"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := Interspersed(test.in, map[string]bool{"--route": true, "--pending": true})
			if !slices.Equal(got, test.want) {
				t.Fatalf("Interspersed(%q) = %q, want %q", test.in, got, test.want)
			}
		})
	}
}
