package camera

import (
	"math"
	"time"

	"factorywatch/simulator/internal/config"
)

// Backoff is the delay before automatic restart number retries+1:
// min(initial × 2^retries, max). Exponential backoff keeps a publisher that
// dies at once (e.g. MediaMTX not running) from hot-looping, while the cap
// keeps a long outage from pushing the next attempt out indefinitely.
func Backoff(p config.RestartPolicy, retries int) time.Duration {
	retries = max(retries, 0)
	// Computed in float seconds and capped before converting: 2^retries in
	// integer Durations would overflow int64 after ~30 doublings.
	secs := math.Min(p.InitialBackoffSeconds*math.Pow(2, float64(retries)), p.MaxBackoffSeconds)
	return time.Duration(secs * float64(time.Second))
}

// scheduleRestart applies the restart policy after the publisher died or
// could not be launched. It must run before the failed state is published, so
// the snapshot (and a held Start reply) already shows next_restart_at.
func (l *loop) scheduleRestart() {
	p := l.c.opts.Restart
	switch {
	case !p.Enabled:
		return
	case l.st.ActiveFailure != nil:
		// An injected failure suspends auto-restart until it ends (Task 5).
		return
	case l.retries >= p.MaxRetries:
		l.log.Warn("restart retries exhausted; camera stays failed", "op", "restart",
			"retries", l.retries, "max_retries", p.MaxRetries)
		return
	}
	d := Backoff(p, l.retries)
	at := time.Now().Add(d)
	l.st.NextRestartAt = &at
	l.backoff = time.NewTimer(d)
	l.log.Info("restart scheduled", "op", "restart", "retry", l.retries+1,
		"max_retries", p.MaxRetries, "backoff", d)
}

// onBackoffElapsed performs the scheduled automatic restart: the reel starts
// over at offset 0, and nobody waits for the reply (reply nil).
func (l *loop) onBackoffElapsed() {
	l.backoff = nil
	l.st.NextRestartAt = nil
	l.retries++
	l.st.RestartCount++
	l.c.opts.Counters.AutoRestarts.Add(1)
	l.log.Info("automatic restart", "op", "restart", "retry", l.retries, "restart_count", l.st.RestartCount)
	l.startReel(nil)
}

// cancelRestart drops a pending automatic restart, if any. It reports
// whether one was pending.
func (l *loop) cancelRestart() bool {
	if l.backoff == nil {
		return false
	}
	l.backoff.Stop() // Go >= 1.23: no stale tick can be received after Stop
	l.backoff = nil
	l.st.NextRestartAt = nil
	return true
}

// noteStableRun resets the retry counter if the publisher that just ended
// had been running for reset_after_running_seconds. Checking at exit time
// gives the same result as a separate timer while running, without another
// select case: the counter is only read when deciding on a restart.
func (l *loop) noteStableRun() {
	if l.runningSince.IsZero() {
		return
	}
	reset := time.Duration(l.c.opts.Restart.ResetAfterRunningSeconds * float64(time.Second))
	if time.Since(l.runningSince) >= reset {
		l.retries = 0
	}
}
