// Package health decides a camera's health state from what its reader sees.
//
// It has no goroutines and no clock: the caller feeds it inputs with explicit
// times and gets back the state transitions they cause. That keeps the rules
// in one place and lets tests drive them second by second without sleeping.
package health

import "fmt"

// Diff is the mean absolute difference between two equally sized gray frames,
// on the 0-255 pixel scale. Real reels never go below 0.11 between samples;
// the simulator's frozen still gives exactly 0 (see the measurements doc).
func Diff(a, b []byte) float64 {
	if len(a) != len(b) {
		panic(fmt.Sprintf("health.Diff: frame sizes differ (%d vs %d)", len(a), len(b)))
	}
	if len(a) == 0 {
		return 0
	}
	var sum int
	for i := range a {
		d := int(a[i]) - int(b[i])
		if d < 0 {
			d = -d
		}
		sum += d
	}
	return float64(sum) / float64(len(a))
}
