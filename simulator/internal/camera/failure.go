package camera

import (
	"context"
	"fmt"
	"time"
)

// FailureType names an injectable failure (POST /cameras/{id}/failures).
type FailureType string

const (
	FailurePublisherDisconnect FailureType = "publisher_disconnect"
	FailurePublisherCrash      FailureType = "publisher_crash"
	FailureTimedInterruption   FailureType = "timed_interruption"
	FailureRestart             FailureType = "restart"
	FailureFrozenVideo         FailureType = "frozen_video"
)

// FailureRequest is the API body for injecting a failure. Optional fields
// are pointers so "absent" (nil) and "zero" can be told apart: a duration
// of 0 is invalid, a missing one may be fine.
type FailureRequest struct {
	Type            FailureType `json:"type"`
	DurationSeconds *float64    `json:"duration_seconds,omitempty"`
	RestartAfter    *bool       `json:"restart_after,omitempty"`
}

// Valid durations for timed_interruption and frozen_video, in seconds.
const minFailureSeconds, maxFailureSeconds = 1, 300

// durationScale is how long one duration_seconds unit lasts. It is a
// variable only so tests can shrink it to 100 ms without changing what
// validation accepts; production code never changes it.
var durationScale = time.Second

// Validate checks the request on its own (no camera state). Every error
// wraps ErrInvalid (HTTP 422). Fields that do not apply to the type are
// rejected rather than ignored, like unknown JSON fields are.
func (r FailureRequest) Validate() error {
	switch r.Type {
	case FailurePublisherDisconnect, FailurePublisherCrash, FailureRestart:
		if r.DurationSeconds != nil {
			return fmt.Errorf("%w: %s takes no duration_seconds", ErrInvalid, r.Type)
		}
		if r.RestartAfter != nil {
			return fmt.Errorf("%w: %s takes no restart_after", ErrInvalid, r.Type)
		}
	case FailureTimedInterruption, FailureFrozenVideo:
		d := r.DurationSeconds
		if d == nil {
			return fmt.Errorf("%w: %s requires duration_seconds", ErrInvalid, r.Type)
		}
		// Written as !(in range) so NaN, which fails every comparison, is
		// rejected too.
		if !(*d >= minFailureSeconds && *d <= maxFailureSeconds) {
			return fmt.Errorf("%w: duration_seconds must be between %d and %d, got %v",
				ErrInvalid, minFailureSeconds, maxFailureSeconds, *d)
		}
		if r.Type == FailureFrozenVideo && r.RestartAfter != nil {
			return fmt.Errorf("%w: %s takes no restart_after", ErrInvalid, r.Type)
		}
	default:
		return fmt.Errorf("%w: unknown failure type %q", ErrInvalid, r.Type)
	}
	return nil
}

// InjectFailure starts a failure on a running camera. It returns ErrInvalid
// for a bad request (checked first, without bothering the loop) and
// ErrConflict if the camera is not running or a failure is already active.
// Like Start, it replies once the camera has settled into the failure's
// state (e.g. stopped for a disconnect, running again for restart).
func (c *Camera) InjectFailure(ctx context.Context, r FailureRequest) (State, error) {
	if err := r.Validate(); err != nil {
		return c.State(), err
	}
	return c.do(ctx, command{kind: cmdInject, failure: r})
}

// ClearFailure ends the active failure now, exactly as if its time had run
// out (disconnect/crash: restart the reel; interruption: restart if
// restart_after). With no active failure it returns ErrConflict.
func (c *Camera) ClearFailure(ctx context.Context) (State, error) {
	return c.do(ctx, command{kind: cmdClearFailure})
}

// handleInject runs in the loop. Validation already happened in
// InjectFailure; here only the camera's state can refuse the request.
func (l *loop) handleInject(r FailureRequest, reply chan result) {
	switch {
	case l.st.ActiveFailure != nil:
		reply <- l.result(fmt.Errorf("%w: failure %s already active", ErrConflict, l.st.ActiveFailure.Type))
		return
	case l.st.Status != Running:
		reply <- l.result(fmt.Errorf("%w: camera is %s; failures need a running camera", ErrConflict, l.st.Status))
		return
	}

	switch r.Type {
	case FailureFrozenVideo:
		l.injectFreeze(r, reply) // freeze.go
		return
	case FailureRestart:
		l.injectRestart(reply)
		return
	}

	now := time.Now()
	f := &ActiveFailure{Type: r.Type, StartedAt: now}
	if r.Type == FailureTimedInterruption {
		// Copy the values: the failure is shared by published snapshots and
		// must not alias memory the caller still owns.
		secs := *r.DurationSeconds
		restartAfter := r.RestartAfter == nil || *r.RestartAfter // default true
		d := time.Duration(secs * float64(durationScale))
		end := now.Add(d)
		f.DurationSeconds, f.EndsAt, f.RestartAfter = &secs, &end, &restartAfter
		// The duration counts from the request, so ends_at is exact; the
		// stop below eats into it (normally a few ms, at most
		// shutdown_timeout).
		l.failureEnd = time.NewTimer(d)
	}
	// Set before stopping, so the stopping/stopped snapshots already show
	// the failure, and so scheduleRestart (crash) sees it and stands down.
	l.st.ActiveFailure = f
	attrs := []any{"op", "failure_start", "type", f.Type, "pid", *l.st.PID}
	if f.EndsAt != nil {
		attrs = append(attrs, "duration_seconds", *f.DurationSeconds, "ends_at", *f.EndsAt,
			"restart_after", *f.RestartAfter)
	}
	l.log.Info("failure injected", attrs...)
	// The publisher ends here like at any exit, so a long stable run still
	// resets the retry counter (Task 4 stable-run clock). Must run before
	// the process fields are cleared.
	l.noteStableRun()

	if r.Type == FailurePublisherCrash {
		l.crash()
	} else {
		l.halt() // disconnect and interruption: SIGTERM -> stopped
	}
	reply <- l.result(nil)
}

// crash SIGKILLs the publisher on purpose. It records the exit itself (and
// clears l.proc before the loop's next select), so the exit never reaches
// onExit and is not counted as unexpected. It counts as a Stop because the
// simulator ended the process deliberately.
func (l *loop) crash() {
	p := l.proc
	l.proc = nil
	p.Kill() // SIGKILL to the process group, then waits until reaped
	// Always -1 ("killed by a signal"), even in the unlikely case the
	// publisher exited by itself just before: the injected kill wins, like
	// Stop wins over a racing crash.
	code := -1
	msg := "killed by injected publisher_crash"
	l.st.LastExitCode = &code
	l.st.LastError = &msg
	l.c.opts.Counters.Stops.Add(1)
	l.clearProcess()
	l.st.Status = Failed
	l.log.Warn("publisher killed by injected failure", "op", "stop", "pid", p.PID(),
		"exit_code", code, "status", l.st.Status)
	// Consulted like after any crash; the active failure makes it a no-op,
	// which is exactly the "auto-restart suspended" rule.
	l.scheduleRestart()
	l.publish()
}

// injectRestart is the Restart operation recorded as a failure: the failure
// is visible while the old publisher stops and ends just before the new
// one launches. Like Restart, it replies once the camera is running or
// failed, and it starts a fresh supervision cycle (retries, last_error).
func (l *loop) injectRestart(reply chan result) {
	l.st.ActiveFailure = &ActiveFailure{Type: FailureRestart, StartedAt: time.Now()}
	l.log.Info("failure injected", "op", "failure_start", "type", FailureRestart, "pid", *l.st.PID)
	l.log.Info("restart requested", "op", "restart")
	l.cancelTimers()
	l.halt()
	l.dropFailure("restarting")
	l.settle(nil)
	l.resetForManualStart()
	l.startReel(reply)
}

// handleClearFailure is DELETE /failures: end the failure now, as if its
// time had run out.
func (l *loop) handleClearFailure(reply chan result) {
	if l.st.ActiveFailure == nil {
		reply <- l.result(fmt.Errorf("%w: no active failure", ErrConflict))
		return
	}
	l.endFailure(reasonCleared, reply)
}

// onFailureEnd fires when a timed failure's duration has run out.
func (l *loop) onFailureEnd() {
	l.failureEnd = nil
	if l.st.ActiveFailure == nil {
		return // defensive: every path that drops a failure stops the timer
	}
	l.endFailure("duration elapsed", nil)
}

// endFailure ends the active failure and applies its end action: restart
// the reel (disconnect, crash, interruption with restart_after), stay
// stopped (interruption without it), or switch a freeze back to the reel
// mid-way (freeze.go). reply, if not nil, is answered once the camera has
// settled.
//
// The restart here starts the reel at offset 0 but is deliberately not an
// automatic restart: RestartCount, Counters.AutoRestarts and the retry
// counter belong to the crash policy and are left alone (neither counted
// nor reset), since nothing crashed.
func (l *loop) endFailure(reason string, reply chan result) {
	f := l.st.ActiveFailure
	l.dropFailure(reason)
	restart := true
	switch f.Type {
	case FailurePublisherCrash:
		// The only error since the failure began is the injected one, and
		// it is over: a running camera must not show it.
		l.st.LastError = nil
	case FailureTimedInterruption:
		restart = *f.RestartAfter
	case FailureFrozenVideo:
		l.resumeFreeze(f, reason, reply)
		return
	}
	if !restart {
		l.publish()
		if reply != nil {
			reply <- l.result(nil)
		}
		return
	}
	l.startReel(reply)
}

// dropFailure clears the active failure and its end timer without running
// its end action: Stop, Start and Restart override a failure. It reports
// whether there was one, and logs its end.
func (l *loop) dropFailure(reason string) bool {
	l.stopFailureTimer()
	f := l.st.ActiveFailure
	if f == nil {
		return false
	}
	l.st.ActiveFailure = nil
	l.log.Info("failure ended", "op", "failure_end", "type", f.Type, "reason", reason)
	return true
}

func (l *loop) stopFailureTimer() {
	if l.failureEnd != nil {
		l.failureEnd.Stop() // Go >= 1.23: no stale tick after Stop
		l.failureEnd = nil
	}
}
