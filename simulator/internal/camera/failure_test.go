package camera

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/config"
)

func ptrF(v float64) *float64 { return &v }
func ptrB(v bool) *bool       { return &v }

// withScale makes duration_seconds count in 100 ms units, so a "3 second"
// interruption lasts 300 ms. Call it before newTestCamera: cleanups run
// last-registered-first, so the restore then runs only after the camera's
// loop has returned, and the loop never reads the variable while a test
// writes it (the race detector would flag that).
func withScale(t *testing.T) {
	t.Helper()
	old := durationScale
	durationScale = 100 * time.Millisecond
	t.Cleanup(func() { durationScale = old })
}

// policyOn is the restart policy every failure test runs with: enabled, so
// a test that sees no restart proves the failure suspended it.
var policyOn = withPolicy(true, 3, 0.05, 1, 30)

func inject(t *testing.T, c *Camera, r FailureRequest) State {
	t.Helper()
	s, err := c.InjectFailure(t.Context(), r)
	if err != nil {
		t.Fatalf("InjectFailure(%+v): %v", r, err)
	}
	return s
}

func failureType(s State) FailureType {
	if s.ActiveFailure == nil {
		return ""
	}
	return s.ActiveFailure.Type
}

func TestFailureValidate(t *testing.T) {
	tests := []struct {
		name  string
		req   FailureRequest
		valid bool
	}{
		{"unknown type", FailureRequest{Type: "nope"}, false},
		{"empty type", FailureRequest{}, false},
		{"interruption without duration", FailureRequest{Type: FailureTimedInterruption}, false},
		{"duration 0", FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(0)}, false},
		{"duration 301", FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(301)}, false},
		{"frozen without duration", FailureRequest{Type: FailureFrozenVideo}, false},
		{"crash with duration", FailureRequest{Type: FailurePublisherCrash, DurationSeconds: ptrF(5)}, false},
		{"disconnect with restart_after", FailureRequest{Type: FailurePublisherDisconnect, RestartAfter: ptrB(true)}, false},
		{"frozen with restart_after", FailureRequest{Type: FailureFrozenVideo, DurationSeconds: ptrF(5), RestartAfter: ptrB(false)}, false},

		{"interruption 1", FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(1)}, true},
		{"interruption 300", FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(300)}, true},
		{"interruption restart_after false", FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(2.5), RestartAfter: ptrB(false)}, true},
		{"disconnect", FailureRequest{Type: FailurePublisherDisconnect}, true},
		{"crash", FailureRequest{Type: FailurePublisherCrash}, true},
		{"restart", FailureRequest{Type: FailureRestart}, true},
		{"frozen 10", FailureRequest{Type: FailureFrozenVideo, DurationSeconds: ptrF(10)}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.req.Validate()
			if tt.valid && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
			if !tt.valid && !errors.Is(err, ErrInvalid) {
				t.Fatalf("Validate() = %v, want an ErrInvalid", err)
			}
		})
	}
}

func TestInjectRequiresRunning(t *testing.T) {
	c := newTestCamera(t, "run", policyOn)
	_, err := c.InjectFailure(t.Context(), FailureRequest{Type: FailurePublisherDisconnect})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("inject on stopped camera: err = %v, want ErrConflict", err)
	}
	// Validation comes first: an invalid body is ErrInvalid (422) whatever
	// the camera's status.
	_, err = c.InjectFailure(t.Context(), FailureRequest{Type: "nope"})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid request on stopped camera: err = %v, want ErrInvalid", err)
	}

	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 1)
	inject(t, c, FailureRequest{Type: FailurePublisherCrash})
	_, err = c.InjectFailure(t.Context(), FailureRequest{Type: FailurePublisherDisconnect})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("second failure: err = %v, want ErrConflict", err)
	}
	if got := failureType(c.State()); got != FailurePublisherCrash {
		t.Errorf("active failure = %q after rejected second one, want the first", got)
	}
}

func TestDisconnect(t *testing.T) {
	c := newTestCamera(t, "run", policyOn)
	pid := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)

	s := inject(t, c, FailureRequest{Type: FailurePublisherDisconnect})
	if s.Status != Stopped || s.PID != nil || failureType(s) != FailurePublisherDisconnect {
		t.Fatalf("after disconnect: status=%q pid=%v failure=%q, want stopped/nil/disconnect",
			s.Status, s.PID, failureType(s))
	}
	if s.ActiveFailure.StartedAt.IsZero() || s.ActiveFailure.EndsAt != nil || s.ActiveFailure.DurationSeconds != nil {
		t.Errorf("active failure = %+v, want started_at set, no duration/ends_at", *s.ActiveFailure)
	}
	if pidAlive(pid) {
		t.Errorf("publisher %d still alive after disconnect", pid)
	}

	time.Sleep(500 * time.Millisecond) // longer than the 50 ms backoff
	if n := startsLogged(t); n != 1 {
		t.Errorf("starts = %d within 500 ms of disconnect, want 1 (no restart)", n)
	}
	if s := c.State(); s.Status != Stopped || failureType(s) != FailurePublisherDisconnect || s.NextRestartAt != nil {
		t.Errorf("later: status=%q failure=%q next_restart_at=%v, want stopped/disconnect/nil",
			s.Status, failureType(s), s.NextRestartAt)
	}
	if n := c.opts.Counters.UnexpectedExits.Load(); n != 0 {
		t.Errorf("UnexpectedExits = %d, want 0", n)
	}
}

func TestCrash(t *testing.T) {
	c := newTestCamera(t, "run", policyOn)
	pid := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)
	before := c.opts.Counters.UnexpectedExits.Load()

	s := inject(t, c, FailureRequest{Type: FailurePublisherCrash})
	if s.Status != Failed || s.PID != nil || failureType(s) != FailurePublisherCrash {
		t.Fatalf("after crash: status=%q pid=%v failure=%q, want failed/nil/crash",
			s.Status, s.PID, failureType(s))
	}
	if s.LastExitCode == nil || *s.LastExitCode != -1 {
		t.Errorf("LastExitCode = %v, want -1", s.LastExitCode)
	}
	if s.LastError == nil || *s.LastError != "killed by injected publisher_crash" {
		t.Errorf("LastError = %v, want %q", s.LastError, "killed by injected publisher_crash")
	}
	if pidAlive(pid) {
		t.Errorf("publisher %d still alive after crash", pid)
	}

	// The restart policy is on with a 50 ms backoff: only the active
	// failure keeps it from bringing the camera back.
	time.Sleep(500 * time.Millisecond)
	s = c.State()
	if s.Status != Failed || s.NextRestartAt != nil || s.RestartCount != 0 {
		t.Errorf("later: status=%q next_restart_at=%v restart_count=%d, want failed/nil/0",
			s.Status, s.NextRestartAt, s.RestartCount)
	}
	if n := startsLogged(t); n != 1 {
		t.Errorf("starts = %d, want 1 (no auto-restart)", n)
	}
	if n := c.opts.Counters.AutoRestarts.Load(); n != 0 {
		t.Errorf("AutoRestarts = %d, want 0", n)
	}
	if n := c.opts.Counters.UnexpectedExits.Load(); n != before {
		t.Errorf("UnexpectedExits = %d, want unchanged %d", n, before)
	}
}

func TestTimedInterruption(t *testing.T) {
	t.Run("restart_after default true", func(t *testing.T) {
		withScale(t)
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)

		injected := time.Now()
		s := inject(t, c, FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(3)})
		f := s.ActiveFailure
		if s.Status != Stopped || failureType(s) != FailureTimedInterruption || f.EndsAt == nil {
			t.Fatalf("after inject: status=%q failure=%+v, want stopped interruption with ends_at", s.Status, f)
		}
		if f.DurationSeconds == nil || *f.DurationSeconds != 3 || f.RestartAfter == nil || !*f.RestartAfter {
			t.Errorf("failure duration=%v restart_after=%v, want 3 and true (the default)", f.DurationSeconds, f.RestartAfter)
		}
		if d := f.EndsAt.Sub(f.StartedAt); d < 250*time.Millisecond || d > 350*time.Millisecond {
			t.Errorf("ends_at - started_at = %v, want ~300ms (scaled)", d)
		}

		waitFor(t, 2*time.Second, "running again", func() bool { return c.State().Status == Running })
		if el := time.Since(injected); el < 300*time.Millisecond {
			t.Errorf("running again after %v, want >= 300ms", el)
		}
		s = c.State()
		if s.ActiveFailure != nil {
			t.Errorf("ActiveFailure = %+v after the interruption ended, want nil", *s.ActiveFailure)
		}
		if s.ReelOffsetSeconds == nil || *s.ReelOffsetSeconds != 0 {
			t.Errorf("ReelOffsetSeconds = %v, want 0", s.ReelOffsetSeconds)
		}
		// The end of an interruption is not a crash restart.
		if s.RestartCount != 0 || c.opts.Counters.AutoRestarts.Load() != 0 {
			t.Errorf("RestartCount=%d AutoRestarts=%d, want 0/0", s.RestartCount, c.opts.Counters.AutoRestarts.Load())
		}
	})

	t.Run("restart_after false", func(t *testing.T) {
		withScale(t)
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)

		inject(t, c, FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(3), RestartAfter: ptrB(false)})
		waitFor(t, 2*time.Second, "failure cleared", func() bool { return c.State().ActiveFailure == nil })
		time.Sleep(200 * time.Millisecond)
		if s := c.State(); s.Status != Stopped || s.PID != nil {
			t.Errorf("status=%q pid=%v, want stopped/nil", s.Status, s.PID)
		}
		if n := startsLogged(t); n != 1 {
			t.Errorf("starts = %d, want 1", n)
		}
	})
}

func TestStopDuringInterruptionWins(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn)
	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 1)
	inject(t, c, FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(3)})

	s, err := c.Stop(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if s.Status != Stopped || s.ActiveFailure != nil {
		t.Fatalf("after Stop: status=%q failure=%v, want stopped/nil", s.Status, s.ActiveFailure)
	}
	time.Sleep(500 * time.Millisecond) // past the 300 ms the interruption would have lasted
	if s := c.State(); s.Status != Stopped || s.ActiveFailure != nil {
		t.Errorf("later: status=%q failure=%v, want stopped/nil", s.Status, s.ActiveFailure)
	}
	if n := startsLogged(t); n != 1 {
		t.Errorf("starts = %d, want 1 (nothing restarts after Stop)", n)
	}
}

func TestRestartFailure(t *testing.T) {
	c := newTestCamera(t, "run", policyOn)
	pid := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)

	s := mustRunning(t)(c.InjectFailure(t.Context(), FailureRequest{Type: FailureRestart}))
	if *s.PID == pid {
		t.Errorf("PID unchanged (%d) after restart failure", pid)
	}
	if s.ActiveFailure != nil {
		t.Errorf("ActiveFailure = %+v after restart, want nil", *s.ActiveFailure)
	}
	if s.ReelOffsetSeconds == nil || *s.ReelOffsetSeconds != 0 {
		t.Errorf("ReelOffsetSeconds = %v, want 0", s.ReelOffsetSeconds)
	}
	if pidAlive(pid) {
		t.Errorf("old publisher %d still alive", pid)
	}
}

func TestClearFailure(t *testing.T) {
	t.Run("disconnect", func(t *testing.T) {
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)
		inject(t, c, FailureRequest{Type: FailurePublisherDisconnect})

		s := mustRunning(t)(c.ClearFailure(t.Context()))
		if s.ActiveFailure != nil || s.ReelOffsetSeconds == nil || *s.ReelOffsetSeconds != 0 {
			t.Errorf("failure=%v offset=%v, want nil/0", s.ActiveFailure, s.ReelOffsetSeconds)
		}
		if s.RestartCount != 0 {
			t.Errorf("RestartCount = %d, want 0 (not a crash restart)", s.RestartCount)
		}
	})

	t.Run("crash", func(t *testing.T) {
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)
		inject(t, c, FailureRequest{Type: FailurePublisherCrash})

		s := mustRunning(t)(c.ClearFailure(t.Context()))
		if s.ActiveFailure != nil || s.LastError != nil {
			t.Errorf("failure=%v last_error=%v, want nil/nil", s.ActiveFailure, s.LastError)
		}
	})

	t.Run("interruption restart_after true", func(t *testing.T) {
		withScale(t)
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)
		inject(t, c, FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(3)})

		s := mustRunning(t)(c.ClearFailure(t.Context())) // running right away
		if s.ActiveFailure != nil {
			t.Errorf("ActiveFailure = %+v, want nil", *s.ActiveFailure)
		}
		pid := *s.PID
		// The failure-end timer must be cancelled: if it still fired it
		// would restart (or wrongly touch) the running camera.
		time.Sleep(500 * time.Millisecond)
		waitStarts(t, 2)
		if n := startsLogged(t); n != 2 {
			t.Errorf("starts = %d, want 2", n)
		}
		if s := c.State(); s.Status != Running || *s.PID != pid {
			t.Errorf("later: status=%q pid=%v, want running with pid %d", s.Status, s.PID, pid)
		}
	})

	t.Run("interruption restart_after false", func(t *testing.T) {
		withScale(t)
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)
		inject(t, c, FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(30), RestartAfter: ptrB(false)})

		s, err := c.ClearFailure(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if s.Status != Stopped || s.ActiveFailure != nil {
			t.Errorf("status=%q failure=%v, want stopped/nil", s.Status, s.ActiveFailure)
		}
	})

	t.Run("no failure", func(t *testing.T) {
		c := newTestCamera(t, "run", policyOn)
		if _, err := c.ClearFailure(t.Context()); !errors.Is(err, ErrConflict) {
			t.Errorf("clear on stopped camera: err = %v, want ErrConflict", err)
		}
		mustRunning(t)(c.Start(t.Context()))
		if _, err := c.ClearFailure(t.Context()); !errors.Is(err, ErrConflict) {
			t.Errorf("clear on running camera: err = %v, want ErrConflict", err)
		}
	})
}

func TestStartClearsFailure(t *testing.T) {
	t.Run("after crash", func(t *testing.T) {
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)
		inject(t, c, FailureRequest{Type: FailurePublisherCrash})

		s := mustRunning(t)(c.Start(t.Context()))
		if s.ActiveFailure != nil || s.LastError != nil {
			t.Errorf("failure=%v last_error=%v, want nil/nil", s.ActiveFailure, s.LastError)
		}
	})

	t.Run("during interruption", func(t *testing.T) {
		withScale(t)
		c := newTestCamera(t, "run", policyOn)
		mustRunning(t)(c.Start(t.Context()))
		waitStarts(t, 1)
		inject(t, c, FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(3)})

		pid := *mustRunning(t)(c.Start(t.Context())).PID
		time.Sleep(500 * time.Millisecond) // the cancelled end timer must not fire
		if s := c.State(); s.Status != Running || *s.PID != pid || s.ActiveFailure != nil {
			t.Errorf("later: status=%q pid=%v failure=%v, want running pid %d, no failure",
				s.Status, s.PID, s.ActiveFailure, pid)
		}
		if n := startsLogged(t); n != 2 {
			t.Errorf("starts = %d, want 2", n)
		}
	})
}

// Spec: failure cleanup on shutdown. Run's context ending during an
// interruption leaves the camera stopped with no failure and no process.
func TestShutdownClearsFailure(t *testing.T) {
	withScale(t)
	c := buildTestCamera(t, "run", policyOn)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 1)
	inject(t, c, FailureRequest{Type: FailureTimedInterruption, DurationSeconds: ptrF(30)})

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	if s := c.State(); s.Status != Stopped || s.ActiveFailure != nil || s.PID != nil {
		t.Errorf("after shutdown: status=%q failure=%v pid=%v, want stopped/nil/nil", s.Status, s.ActiveFailure, s.PID)
	}
}

func TestFailureLogs(t *testing.T) {
	var buf syncBuffer
	c := newTestCamera(t, "run", policyOn, func(_ *config.Camera, co *CameraOptions) {
		co.Logger = log.NewWithOptions(&buf, log.Options{Formatter: log.LogfmtFormatter})
	})
	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 1)
	inject(t, c, FailureRequest{Type: FailurePublisherDisconnect})
	mustRunning(t)(c.ClearFailure(t.Context()))

	out := buf.String()
	for _, want := range []string{"op=failure_start type=publisher_disconnect", "op=failure_end type=publisher_disconnect"} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
}
