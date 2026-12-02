// Package state runs one watcher goroutine per camera. A watcher owns the
// camera's health state machine, its FFmpeg reader process and its timers,
// and publishes immutable snapshots for the API.
package state

import "time"

// reconnectDelay is how long to wait before starting the next reader.
//
//   - Not DISCONNECTED yet (the link has been down for less than the grace):
//     retry after fast, never jittered. A publisher swap (~1.7 s, measured)
//     must be bridged before the grace runs out.
//   - DISCONNECTED: backoff[n] (the last value repeats), where n counts the
//     failures since entering DISCONNECTED, with +/- jitter. rnd returns a
//     value in [0, 1): 0 gives -jitter, 0.5 none, 1 +jitter.
func reconnectDelay(disconnected bool, n int, fast time.Duration, backoff []time.Duration, jitter float64, rnd func() float64) time.Duration {
	if !disconnected {
		return fast
	}
	base := backoff[min(n, len(backoff)-1)]
	return time.Duration(float64(base) * (1 + jitter*(2*rnd()-1)))
}
