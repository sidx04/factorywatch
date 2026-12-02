package state

import (
	"testing"
	"time"
)

func TestReconnectDelay(t *testing.T) {
	fast := 250 * time.Millisecond
	backoff := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second}
	half := func() float64 { return 0.5 } // no jitter at the midpoint
	cases := []struct {
		name         string
		disconnected bool
		n            int
		jitter       float64
		rnd          func() float64
		want         time.Duration
	}{
		{"fast retry inside the grace", false, 0, 0.2, half, fast},
		{"fast retry ignores the failure count", false, 5, 0.2, half, fast},
		{"first backoff", true, 0, 0, half, 1 * time.Second},
		{"last backoff", true, 3, 0, half, 8 * time.Second},
		{"cap repeats the last value", true, 9, 0, half, 8 * time.Second},
		{"jitter low end", true, 0, 0.2, func() float64 { return 0 }, 800 * time.Millisecond},
		{"jitter high end", true, 0, 0.2, func() float64 { return 1 }, 1200 * time.Millisecond},
		{"fast retry never jittered", false, 0, 0.2, func() float64 { return 0 }, fast},
	}
	for _, c := range cases {
		got := reconnectDelay(c.disconnected, c.n, fast, backoff, c.jitter, c.rnd)
		if got != c.want {
			t.Errorf("%s: reconnectDelay(%v, %d) = %v, want %v", c.name, c.disconnected, c.n, got, c.want)
		}
	}
}
