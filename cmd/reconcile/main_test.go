package main

import "testing"

func TestPct(t *testing.T) {
	cases := []struct {
		xs   []float64
		p    float64
		want float64
	}{
		{nil, 0.5, 0},
		{[]float64{1, 2, 3, 4, 5}, 0.0, 1},
		{[]float64{1, 2, 3, 4, 5}, 1.0, 5},
		{[]float64{5, 1, 3}, 0.5, 3},
	}
	for _, c := range cases {
		got := pct(append([]float64(nil), c.xs...), c.p)
		if got != c.want {
			t.Errorf("pct(%v, %v) = %v, want %v", c.xs, c.p, got, c.want)
		}
	}
}
