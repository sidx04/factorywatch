package camera

import (
	"context"
	"strings"
	"testing"
	"time"

	"factorywatch/simulator/internal/config"
)

func TestBackoff(t *testing.T) {
	p := config.RestartPolicy{InitialBackoffSeconds: 2, MaxBackoffSeconds: 30}
	want := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for retries, w := range want {
		if got := Backoff(p, retries); got != w {
			t.Errorf("Backoff(retries=%d) = %v, want %v", retries, got, w)
		}
	}
	// 2^retries must not overflow into a tiny or negative duration.
	if got := Backoff(p, 200); got != 30*time.Second {
		t.Errorf("Backoff(retries=200) = %v, want 30s", got)
	}
}

func TestAutoRestartAfterCrash(t *testing.T) {
	c := newTestCamera(t, "run",
		withPolicy(true, 3, 0.05, 1, 30),
		withModeFile(t, "exit-after:300:1", "run"))
	mustRunning(t)(c.Start(t.Context()))

	waitFor(t, time.Second, "failed with a restart scheduled", func() bool {
		s := c.State()
		return s.Status == Failed && s.NextRestartAt != nil
	})
	waitFor(t, time.Second, "running again", func() bool { return c.State().Status == Running })

	s := c.State()
	if s.RestartCount != 1 {
		t.Errorf("RestartCount = %d, want 1", s.RestartCount)
	}
	if n := c.opts.Counters.AutoRestarts.Load(); n != 1 {
		t.Errorf("Counters.AutoRestarts = %d, want 1", n)
	}
	if s.ReelOffsetSeconds == nil || *s.ReelOffsetSeconds != 0 {
		t.Errorf("ReelOffsetSeconds = %v, want 0", s.ReelOffsetSeconds)
	}
	if s.NextRestartAt != nil {
		t.Errorf("NextRestartAt = %v while running, want nil", s.NextRestartAt)
	}
}

// Review Focus 1: a publisher that keeps dying at once (e.g. MediaMTX down)
// is retried with growing backoff, then left failed. No hot loop.
func TestRetriesExhausted(t *testing.T) {
	c := newTestCamera(t, "exit:1", withPolicy(true, 3, 0.05, 0.2, 30))
	s, err := c.Start(t.Context())
	if err != nil {
		t.Fatalf("Start err = %v, want nil (failed is a valid outcome)", err)
	}
	if s.Status != Failed || s.NextRestartAt == nil || s.LastError == nil {
		t.Fatalf("Start reply: status=%q next_restart_at=%v last_error=%v, want failed with both set",
			s.Status, s.NextRestartAt, s.LastError)
	}

	waitFor(t, 2*time.Second, "retries exhausted", func() bool {
		s := c.State()
		return s.Status == Failed && s.NextRestartAt == nil && s.RestartCount == 3
	})
	waitStarts(t, 4)
	if n := startsLogged(t); n != 4 {
		t.Fatalf("startsLogged = %d, want 4 (1 + 3 retries)", n)
	}
	ts := startTimes(t)
	for i, b := range []int64{50, 100, 200} {
		if gap := ts[i+1] - ts[i]; gap < b {
			t.Errorf("gap before retry %d = %d ms, want >= %d ms", i+1, gap, b)
		}
	}

	time.Sleep(500 * time.Millisecond)
	if n := startsLogged(t); n != 4 {
		t.Errorf("startsLogged = %d after exhaustion, want still 4", n)
	}
	s = c.State()
	if s.Status != Failed || s.LastError == nil {
		t.Errorf("final: status=%q last_error=%v, want failed with an error", s.Status, s.LastError)
	}
	if n := c.opts.Counters.AutoRestarts.Load(); n != 3 {
		t.Errorf("Counters.AutoRestarts = %d, want 3", n)
	}
	if n := c.opts.Counters.UnexpectedExits.Load(); n != 4 {
		t.Errorf("Counters.UnexpectedExits = %d, want 4", n)
	}
}

// A publisher that cannot even be launched (binary missing) is retried like
// a crash and also stops at max_retries.
func TestLaunchFailureIsRetried(t *testing.T) {
	c := newTestCamera(t, "run", withPolicy(true, 2, 0.05, 0.2, 30), func(_ *config.Camera, co *CameraOptions) {
		co.FFmpegPath = "/nonexistent/ffmpeg"
	})
	t0 := time.Now()
	s, err := c.Start(t.Context())
	if err != nil {
		t.Fatalf("Start err = %v", err)
	}
	if s.Status != Failed || s.NextRestartAt == nil {
		t.Fatalf("Start reply: status=%q next_restart_at=%v, want failed with a retry scheduled", s.Status, s.NextRestartAt)
	}
	if s.LastError == nil || !strings.HasPrefix(*s.LastError, "start publisher: ") {
		t.Errorf("LastError = %v, want \"start publisher: ...\"", s.LastError)
	}
	waitFor(t, 2*time.Second, "retries exhausted", func() bool {
		s := c.State()
		return s.Status == Failed && s.NextRestartAt == nil && s.RestartCount == 2
	})
	if d := time.Since(t0); d < 150*time.Millisecond {
		t.Errorf("2 retries took %v, want >= 150ms (50 + 100 ms backoff)", d)
	}
	time.Sleep(300 * time.Millisecond)
	if s := c.State(); s.RestartCount != 2 {
		t.Errorf("RestartCount = %d after exhaustion, want 2", s.RestartCount)
	}
}

func TestRestartDisabled(t *testing.T) {
	c := newTestCamera(t, "exit-after:300:1", withPolicy(false, 3, 0.05, 1, 30))
	mustRunning(t)(c.Start(t.Context()))
	waitFor(t, time.Second, "failed", func() bool { return c.State().Status == Failed })
	if s := c.State(); s.NextRestartAt != nil {
		t.Errorf("NextRestartAt = %v with restarts disabled, want nil", s.NextRestartAt)
	}
	time.Sleep(500 * time.Millisecond)
	if n := startsLogged(t); n != 1 {
		t.Errorf("startsLogged = %d, want 1", n)
	}
	if s := c.State(); s.Status != Failed || s.RestartCount != 0 {
		t.Errorf("status=%q restart_count=%d, want failed/0", s.Status, s.RestartCount)
	}
}

func TestStopCancelsPendingRestart(t *testing.T) {
	// 300 ms backoff: long enough to Stop first, short enough that a timer
	// that was not cancelled would start a process inside the 500 ms check.
	c := newTestCamera(t, "exit:1", withPolicy(true, 3, 0.3, 1, 30))
	if s, _ := c.Start(t.Context()); s.Status != Failed || s.NextRestartAt == nil {
		t.Fatalf("Start reply: status=%q next_restart_at=%v, want failed with a retry scheduled", s.Status, s.NextRestartAt)
	}
	s, err := c.Stop(t.Context())
	if err != nil || s.Status != Stopped || s.NextRestartAt != nil {
		t.Fatalf("Stop: status=%q next_restart_at=%v err=%v, want stopped/nil/nil", s.Status, s.NextRestartAt, err)
	}
	time.Sleep(500 * time.Millisecond)
	waitStarts(t, 1)
	if n := startsLogged(t); n != 1 {
		t.Errorf("startsLogged = %d, want 1", n)
	}
	if s := c.State(); s.Status != Stopped || s.RestartCount != 0 {
		t.Errorf("status=%q restart_count=%d, want stopped/0", s.Status, s.RestartCount)
	}
}

func TestRetriesResetAfterStableRun(t *testing.T) {
	// max_retries 1: only the reset makes a second automatic restart legal.
	// Start 2 runs ~600 ms past the 100 ms grace, beyond the 0.3 s reset.
	c := newTestCamera(t, "run",
		withPolicy(true, 1, 0.05, 1, 0.3),
		withModeFile(t, "exit-after:300:1", "exit-after:700:1", "run"))
	mustRunning(t)(c.Start(t.Context()))

	waitFor(t, 3*time.Second, "second automatic restart running", func() bool {
		s := c.State()
		return s.Status == Running && s.RestartCount == 2
	})
	waitStarts(t, 3)
	if n := startsLogged(t); n != 3 {
		t.Errorf("startsLogged = %d, want 3", n)
	}
}

func TestManualStartResetsRetries(t *testing.T) {
	c := newTestCamera(t, "run",
		withPolicy(true, 1, 0.05, 1, 30),
		withModeFile(t, "exit:1", "exit:1", "exit-after:300:1", "run"))
	c.Start(t.Context())
	waitFor(t, 2*time.Second, "retries exhausted", func() bool {
		s := c.State()
		return s.Status == Failed && s.NextRestartAt == nil && s.RestartCount == 1
	})

	s := mustRunning(t)(c.Start(t.Context()))
	if s.LastError != nil {
		t.Errorf("LastError = %q after manual Start, want nil", *s.LastError)
	}
	waitFor(t, 2*time.Second, "crash after manual start retried and running", func() bool {
		s := c.State()
		return s.Status == Running && s.RestartCount == 2
	})
	waitStarts(t, 4)
	if n := startsLogged(t); n != 4 {
		t.Errorf("startsLogged = %d, want 4", n)
	}
}

// Ruling: LastExitCode is the last exit of any publisher, LastError the last
// unexpected problem; a manual Start or Restart clears LastError so a healthy
// camera never shows a stale error.
func TestManualStartAndRestartClearLastError(t *testing.T) {
	// Restarts disabled (helper default): each crash stays failed.
	c := newTestCamera(t, "run", withModeFile(t, "exit-after:300:1", "exit-after:300:1"))
	crash := func() {
		t.Helper()
		waitFor(t, time.Second, "crash", func() bool { return c.State().Status == Failed })
		if s := c.State(); s.LastError == nil {
			t.Fatal("LastError nil after crash")
		}
	}

	mustRunning(t)(c.Start(t.Context()))
	crash()
	s := mustRunning(t)(c.Start(t.Context()))
	if s.LastError != nil {
		t.Errorf("LastError = %q after Start, want nil", *s.LastError)
	}
	if s.LastExitCode == nil || *s.LastExitCode != 1 {
		t.Errorf("LastExitCode = %v after Start, want 1 (kept from the crash)", s.LastExitCode)
	}

	crash()
	if s := mustRunning(t)(c.Restart(t.Context())); s.LastError != nil {
		t.Errorf("LastError = %q after Restart, want nil", *s.LastError)
	}
}

func TestLoopFalseExitZeroIsStopped(t *testing.T) {
	c := newTestCamera(t, "exit-after:300:0", withLoop(false), withPolicy(true, 3, 0.05, 1, 30))
	mustRunning(t)(c.Start(t.Context()))
	waitFor(t, time.Second, "stopped at end of file", func() bool { return c.State().Status == Stopped })
	s := c.State()
	if s.LastExitCode == nil || *s.LastExitCode != 0 {
		t.Errorf("LastExitCode = %v, want 0", s.LastExitCode)
	}
	if s.LastError != nil || s.NextRestartAt != nil || s.PID != nil {
		t.Errorf("last_error=%v next_restart_at=%v pid=%v, want all nil", s.LastError, s.NextRestartAt, s.PID)
	}
	time.Sleep(300 * time.Millisecond)
	if n := startsLogged(t); n != 1 {
		t.Errorf("startsLogged = %d, want 1", n)
	}
	if n := c.opts.Counters.UnexpectedExits.Load(); n != 0 {
		t.Errorf("UnexpectedExits = %d, want 0", n)
	}
}

// Stop while a Start is still in its startup grace: Stop wins, and the held
// Start is answered with the stopped state and no error.
func TestStopDuringStartingAnswersStart(t *testing.T) {
	c := newTestCamera(t, "run", withGrace(2*time.Second))
	type reply struct {
		s   State
		err error
	}
	started := make(chan reply, 1)
	go func() {
		s, err := c.Start(context.Background())
		started <- reply{s, err}
	}()
	waitFor(t, time.Second, "starting", func() bool { return c.State().Status == Starting })
	waitStarts(t, 1)

	if s, err := c.Stop(t.Context()); err != nil || s.Status != Stopped {
		t.Fatalf("Stop: status=%q err=%v", s.Status, err)
	}
	select {
	case r := <-started:
		if r.err != nil || r.s.Status != Stopped {
			t.Errorf("held Start: status=%q err=%v, want stopped/nil", r.s.Status, r.err)
		}
	case <-time.After(time.Second):
		t.Fatal("held Start not answered after Stop")
	}
}
