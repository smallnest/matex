package lottery

import (
	"math"
	"testing"
)

func TestOddsExtremes(t *testing.T) {
	cases := []struct {
		name    string
		l       Lottery
		wantWin bool
	}{
		{"zero value", Lottery{}, false},
		{"no wins", Odds(0, 100), false},
		{"negative wins", Odds(-1, 100), false},
		{"no events", Odds(1, 0), false},
		{"all win", Odds(100, 100), true},
		{"more wins than events", Odds(200, 100), true},
		{"negative events", Odds(1, -5), false},
	}
	for _, c := range cases {
		for range 1000 {
			if got := c.l.Win(); got != c.wantWin {
				t.Fatalf("%s: Win() = %v, want %v", c.name, got, c.wantWin)
			}
		}
	}
}

func TestPercentExtremes(t *testing.T) {
	for range 1000 {
		if Percent(0).Win() || Percent(-3).Win() || Percent(math.NaN()).Win() {
			t.Fatal("Percent(<=0 or NaN) won")
		}
		if !Percent(100).Win() || !Percent(150).Win() {
			t.Fatal("Percent(>=100) lost")
		}
	}
	if l := Percent(29.9); !l.byProb || l.prob != 0.299 {
		t.Fatalf("Percent(29.9) = %+v, want byProb with prob=0.299", l)
	}
	if l := Percent(0.00001); !l.byProb || l.prob <= 0 {
		t.Fatalf("Percent(0.00001) lost sub-step precision: %+v", l)
	}
}

// TestWinRate checks the long-run rate against the configured odds. The
// bound is six standard deviations, so a correct implementation fails
// about once in 500 million runs.
func TestWinRate(t *testing.T) {
	cases := []struct {
		l    Lottery
		want float64
	}{
		{Odds(1, 100), 0.01},
		{Odds(1, 4), 0.25},
		{Odds(3, 4), 0.75},
		{Percent(1), 0.01},
		{Percent(0.1), 0.001},
		{Percent(50), 0.5},
	}
	const n = 200_000
	for _, c := range cases {
		wins := 0
		for range n {
			if c.l.Win() {
				wins++
			}
		}
		got := float64(wins) / n
		sigma := math.Sqrt(c.want * (1 - c.want) / n)
		if math.Abs(got-c.want) > 6*sigma {
			t.Errorf("win rate = %.5f, want %.5f ± %.5f", got, c.want, 6*sigma)
		}
	}
}
