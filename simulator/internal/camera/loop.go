package camera

import (
	"context"
	"fmt"
	"strings"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/publisher"
)

type cmdKind int

const (
	cmdStart cmdKind = iota
	cmdStop
	cmdRestart
	cmdInject       // InjectFailure (failure.go)
	cmdClearFailure // ClearFailure (failure.go)
)

// command is a request to the loop. reply always has buffer 1 (set by
// Camera.do) so the loop can answer without blocking on a caller that left.
type command struct {
	kind    cmdKind
	failure FailureRequest // cmdInject only
	reply   chan result
}

type result struct {
	state State
	err   error
}

// loop is the state owned by the Run goroutine. Nothing else reads or
// writes these fields, which is why they need no mutex: the select loop
// serialises every event (command, process exit, timer, shutdown).
type loop struct {
	c   *Camera
	log *log.Logger
	// ctx is Run's context. Only the frame grab uses it (freeze.go), so
	// shutdown can cancel a grab in progress; publishers never get a context.
	ctx context.Context

	st   State              // working copy; readers see it via publish()
	proc *publisher.Process // current publisher, nil when none

	grace   *time.Timer // armed while starting; fires -> running
	backoff *time.Timer // armed while an automatic restart is pending (restart.go)
	// failureEnd is armed while a timed failure runs (failure.go). One timer
	// is enough: at most one failure is active at a time.
	failureEnd *time.Timer

	// retries counts automatic restarts since the last reset (manual
	// Start/Restart, or a run of reset_after_running_seconds). It is not in
	// State; RestartCount is the lifetime total shown to users.
	retries int
	// runningSince is when the current publisher reached running; zero when
	// there is none or it is still starting.
	runningSince time.Time

	// stillPNG is the frozen frame the current (still) publisher shows, ""
	// otherwise. It is deleted once that publisher is gone (removeStill).
	stillPNG string

	// waiters are command replies held until the camera settles (running
	// or failed), e.g. Start's reply waits for the startup grace.
	waiters []chan result
}

// Run is the camera's goroutine. It returns after ctx is done and any
// process has been stopped.
func (c *Camera) Run(ctx context.Context) {
	defer close(c.runDone)
	l := &loop{c: c, log: c.log, ctx: ctx, st: *c.snap.Load()}
	for {
		select {
		case <-ctx.Done():
			l.shutdown()
			return
		case cmd := <-c.cmds:
			l.handle(cmd)
		case <-procDone(l.proc):
			l.onExit()
		case <-timerC(l.grace):
			l.onGraceElapsed()
		case <-timerC(l.backoff):
			l.onBackoffElapsed()
		case <-timerC(l.failureEnd):
			l.onFailureEnd()
		}
	}
}

// procDone and timerC return nil channels when there is nothing to wait
// for. Receiving from a nil channel blocks forever, so in a select a nil
// channel simply disables that case: one fixed select covers every state.
func procDone(p *publisher.Process) <-chan struct{} {
	if p == nil {
		return nil
	}
	return p.Done()
}

func timerC(t *time.Timer) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C
}

func (l *loop) handle(cmd command) {
	switch cmd.kind {
	case cmdStart:
		l.handleStart(cmd.reply)
	case cmdStop:
		l.stop()
		l.settle(nil)
		cmd.reply <- l.result(nil)
	case cmdRestart:
		l.log.Info("restart requested", "op", "restart")
		l.stop()
		l.settle(nil)
		l.resetForManualStart()
		l.startReel(cmd.reply)
	case cmdInject:
		l.handleInject(cmd.failure, cmd.reply)
	case cmdClearFailure:
		l.handleClearFailure(cmd.reply)
	}
}

func (l *loop) handleStart(reply chan result) {
	switch l.st.Status {
	case Starting, Running, Stopping:
		reply <- l.result(fmt.Errorf("%w: already running", ErrConflict))
		return
	}
	l.resetForManualStart()
	l.startReel(reply)
}

// resetForManualStart begins a fresh supervision cycle for a manual Start or
// Restart: drop any pending automatic restart, reset the retry counter, and
// clear the last error so a healthy camera never shows a stale one.
// LastExitCode is kept: it is history ("last exit of any publisher").
func (l *loop) resetForManualStart() {
	l.cancelRestart()
	l.retries = 0
	l.st.LastError = nil
	l.dropFailure("start") // also cancels the failure-end timer
}

// startReel publishes the reel from its start (offset 0).
func (l *loop) startReel(reply chan result) {
	o := l.c.opts
	args := publisher.ReelArgs(l.c.cfg.VideoPath, l.c.cfg.Loop, o.RTSPURL, o.Transport)
	l.launch(args, 0, reply)
}

// launch starts a publisher with args and enters starting. reply (may be
// nil, e.g. for an automatic restart) is answered once the camera settles.
func (l *loop) launch(args []string, reelOffset int, reply chan result) {
	if reply != nil {
		l.waiters = append(l.waiters, reply)
	}
	p, err := publisher.Start(l.c.opts.FFmpegPath, args)
	if err != nil {
		msg := "start publisher: " + err.Error()
		l.st.Status = Failed
		l.st.LastError = &msg
		l.log.Error("publisher failed to launch", "op", "start", "error", err)
		// Treated like a crash: a missing binary or exhausted resources
		// must not hot-loop either, and it counts against max_retries.
		l.scheduleRestart()
		l.publish()
		l.settle(nil)
		return
	}
	l.c.opts.Counters.Starts.Add(1)
	l.proc = p
	now := time.Now()
	pid := p.PID()
	l.st.Status = Starting
	l.st.PID = &pid
	l.st.StartedAt = &now
	l.st.ReelStartedAt = &now
	l.st.ReelOffsetSeconds = &reelOffset
	l.grace = time.NewTimer(l.c.opts.StartupGrace)
	l.log.Info("publisher launched", "op", "start", "pid", pid, "status", l.st.Status, "reel_offset", reelOffset)
	l.publish()
}

func (l *loop) onGraceElapsed() {
	l.grace = nil
	l.st.Status = Running
	l.runningSince = time.Now()
	l.log.Info("camera running", "op", "start", "pid", *l.st.PID, "status", l.st.Status)
	l.publish()
	l.settle(nil)
}

// onExit handles a process exit the camera did not ask for. Intentional
// stops never reach here: stop() waits for the exit itself and clears
// l.proc first, which disables the procDone case.
func (l *loop) onExit() {
	p := l.proc
	l.proc = nil
	l.stopGrace()
	code, tail := p.ExitCode(), p.Tail()
	l.st.LastExitCode = &code
	l.noteStableRun() // before clearProcess, which forgets runningSince
	resumed := l.st.ReelOffsetSeconds != nil && *l.st.ReelOffsetSeconds > 0
	l.clearProcess()
	l.removeStill()

	// The still publisher of a freeze died: the freeze ends here, before
	// the restart decision, so the normal crash policy applies (restarting
	// at offset 0) instead of being suspended by the failure. Any exit of the
	// still is unexpected, even code 0: it was meant to run until stopped.
	still := false
	if f := l.st.ActiveFailure; f != nil && f.Type == FailureFrozenVideo {
		l.dropFailure("still publisher exited")
		still = true
	}

	switch {
	case still:
		// Nothing here: Go cases never fall through, so this only skips the
		// normal-finish cases below and goes on to the crash path.
	case code == 0 && !l.c.cfg.Loop:
		// A non-looping reel reached its end: a normal finish, not a crash.
		l.st.Status = Stopped
		l.log.Info("reel finished", "op", "exit", "pid", p.PID(), "exit_code", code, "status", l.st.Status)
		l.publish()
		l.settle(nil)
		return
	case code == 0 && resumed: // looping camera: !Loop was handled above
		// A resume list (after a freeze) played its 7 days to the end: start
		// the reel over at offset 0. Not a crash, not an automatic restart.
		l.log.Info("resume list finished; restarting reel at offset 0", "op", "exit",
			"pid", p.PID(), "exit_code", code)
		l.startReel(nil)
		return
	}

	who := "publisher"
	if still {
		who = "still publisher"
	}
	msg := fmt.Sprintf("%s exited unexpectedly with code %d", who, code)
	if code == -1 {
		msg = who + " was killed by a signal"
	}
	if len(tail) > 0 {
		msg += ": " + tail[len(tail)-1]
	}
	l.st.Status = Failed
	l.st.LastError = &msg
	l.c.opts.Counters.UnexpectedExits.Add(1)
	l.log.Warn("publisher exited unexpectedly", "op", "exit", "pid", p.PID(),
		"exit_code", code, "status", l.st.Status, "stderr_tail", strings.Join(tail, "\n"))
	l.scheduleRestart() // sets NextRestartAt, so it goes before publish
	l.publish()
	l.settle(nil)
}

// stop implements "Stop always wins": cancel every timer, drop any active
// failure (without its end action, so nothing comes back by itself), then
// stop the process if there is one, ending in stopped. It blocks the loop for up to
// ShutdownTimeout; later commands queue on the channel meanwhile, and
// readers still get snapshots (showing stopping) through the atomic pointer.
// It does not answer waiters; callers decide how (settle).
func (l *loop) stop() {
	l.cancelTimers()
	if l.dropFailure("stop") && l.proc == nil {
		// Published now: a camera already stopped (e.g. disconnected) has
		// no transition below that would publish the cleared failure. With
		// a process alive (a freeze), halt's stopping snapshot carries it
		// instead: publishing here would show running + the still's PID +
		// no failure, i.e. claim the reel is live.
		l.publish()
	}
	l.halt()
}

// halt stops the publisher, if any, and ends in stopped. Unlike stop it
// leaves timers and the active failure alone, so an injected disconnect or
// interruption can use it while its failure stays in place.
func (l *loop) halt() {
	if p := l.proc; p != nil {
		l.st.Status = Stopping
		l.log.Info("stopping publisher", "op", "stop", "pid", p.PID(), "status", l.st.Status)
		l.publish()
		l.stopProcess()
	}
	if l.st.Status != Stopped {
		l.clearProcess()
		l.st.Status = Stopped
		l.log.Info("camera stopped", "op", "stop", "status", l.st.Status)
		l.publish()
	}
}

// cancelTimers stops every pending timer: startup grace, restart backoff
// and failure end.
func (l *loop) cancelTimers() {
	l.stopGrace()
	l.stopFailureTimer()
	if l.cancelRestart() {
		l.log.Info("pending restart cancelled", "op", "stop")
	}
}

// stopProcess stops and reaps the current publisher, if any (SIGTERM, wait,
// SIGKILL), records its exit code and deletes a still's frozen frame. It
// deliberately changes no status, so a publisher swap (freeze.go) can use it
// while the camera stays running; stop() wraps it in stopping -> stopped.
func (l *loop) stopProcess() {
	p := l.proc
	if p == nil {
		return
	}
	p.Stop(l.c.opts.ShutdownTimeout) // returns only after the child is reaped
	// Clearing l.proc before the next select disables the procDone case, so
	// this exit is never mistaken for a crash.
	l.proc = nil
	code := p.ExitCode()
	l.st.LastExitCode = &code
	l.c.opts.Counters.Stops.Add(1)
	l.removeStill()
	l.log.Info("publisher stopped", "op", "stop", "pid", p.PID(), "exit_code", code)
}

// shutdown runs when Run's context ends: stop like a Stop command, and tell
// anyone still waiting on a Start that the loop is going away.
func (l *loop) shutdown() {
	l.stop()
	l.settle(ErrClosed)
}

func (l *loop) stopGrace() {
	if l.grace != nil {
		// Since Go 1.23 (module go >= 1.23), Stop guarantees no stale value
		// is received from t.C afterwards, so no drain dance is needed.
		l.grace.Stop()
		l.grace = nil
	}
}

// clearProcess resets the fields that only make sense while a process lives.
func (l *loop) clearProcess() {
	l.runningSince = time.Time{}
	l.st.PID = nil
	l.st.StartedAt = nil
	l.st.ReelStartedAt = nil
	l.st.ReelOffsetSeconds = nil
}

// settle answers every held reply with the current state.
func (l *loop) settle(err error) {
	for _, w := range l.waiters {
		w <- l.result(err) // never blocks: buffer 1, one send per reply
	}
	l.waiters = nil
}

func (l *loop) result(err error) result {
	return result{state: l.st.At(time.Now()), err: err}
}

// publish stores a copy of the working state as the new snapshot. Copying
// the struct is enough because pointer fields are only ever replaced, never
// written through (see State).
func (l *loop) publish() {
	s := l.st
	l.c.snap.Store(&s)
	if l.c.onPublish != nil {
		l.c.onPublish(s)
	}
}
