package camera

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/config"
)

func TestStartBecomesRunning(t *testing.T) {
	c := newTestCamera(t, "run")
	s := mustRunning(t)(c.Start(t.Context()))
	if s.StartedAt == nil {
		t.Error("StartedAt is nil")
	}
	if s.ReelOffsetSeconds == nil || *s.ReelOffsetSeconds != 0 {
		t.Errorf("ReelOffsetSeconds = %v, want 0", s.ReelOffsetSeconds)
	}
	if s.UptimeSeconds == nil || *s.UptimeSeconds < 0 {
		t.Errorf("UptimeSeconds = %v, want >= 0", s.UptimeSeconds)
	}
	if n := c.opts.Counters.Starts.Load(); n != 1 {
		t.Errorf("Counters.Starts = %d, want 1", n)
	}
}

func TestStartTwiceConflict(t *testing.T) {
	c := newTestCamera(t, "run")
	mustRunning(t)(c.Start(t.Context()))
	if _, err := c.Start(t.Context()); !errors.Is(err, ErrConflict) {
		t.Fatalf("second Start err = %v, want ErrConflict", err)
	}
	// "running" only means the grace elapsed; the first exec of a freshly
	// built binary can take longer than that on macOS, so wait for the log.
	waitStarts(t, 1)
	if n := startsLogged(t); n != 1 {
		t.Errorf("processes started = %d, want 1", n)
	}
}

func TestConcurrentStartsOneProcess(t *testing.T) {
	c := newTestCamera(t, "run")
	const n = 20
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		ok, confl int
		other     []error
	)
	gate := make(chan struct{}) // released at once so all calls race
	for range n {
		wg.Go(func() {
			<-gate
			_, err := c.Start(t.Context())
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case errors.Is(err, ErrConflict):
				confl++
			default:
				other = append(other, err)
			}
		})
	}
	close(gate)
	wg.Wait()
	if ok != 1 || confl != n-1 || len(other) != 0 {
		t.Fatalf("ok=%d conflict=%d other=%v, want 1/%d/none", ok, confl, other, n-1)
	}
	waitStarts(t, 1)
	if got := startsLogged(t); got != 1 {
		t.Errorf("startsLogged = %d, want 1", got)
	}
	if got := c.opts.Counters.Starts.Load(); got != 1 {
		t.Errorf("Counters.Starts = %d, want 1", got)
	}
}

func TestStopIdempotent(t *testing.T) {
	c := newTestCamera(t, "run")
	s, err := c.Stop(t.Context())
	if err != nil || s.Status != Stopped {
		t.Fatalf("Stop on stopped: status=%q err=%v", s.Status, err)
	}

	pid := *mustRunning(t)(c.Start(t.Context())).PID
	s, err = c.Stop(t.Context())
	if err != nil || s.Status != Stopped {
		t.Fatalf("Stop on running: status=%q err=%v", s.Status, err)
	}
	if s.PID != nil {
		t.Errorf("PID = %d after stop, want nil", *s.PID)
	}
	if pidAlive(pid) {
		t.Errorf("fake pid %d still alive after Stop", pid)
	}
}

func TestExitDuringGraceIsFailed(t *testing.T) {
	c := newTestCamera(t, "exit:1")
	s, err := c.Start(t.Context())
	if err != nil {
		t.Fatalf("Start err = %v, want nil (failed is a valid outcome)", err)
	}
	if s.Status != Failed {
		t.Fatalf("status = %q, want failed", s.Status)
	}
	if s.LastExitCode == nil || *s.LastExitCode != 1 {
		t.Errorf("LastExitCode = %v, want 1", s.LastExitCode)
	}
	if s.PID != nil {
		t.Errorf("PID = %d, want nil", *s.PID)
	}
}

func TestUnexpectedExitWhileRunning(t *testing.T) {
	c := newTestCamera(t, "exit-after:300:1")
	mustRunning(t)(c.Start(t.Context()))
	waitFor(t, time.Second, "status failed", func() bool { return c.State().Status == Failed })
	if n := c.opts.Counters.UnexpectedExits.Load(); n != 1 {
		t.Errorf("UnexpectedExits = %d, want 1", n)
	}
	s := c.State()
	if s.LastError == nil {
		t.Error("LastError is nil")
	}
	if s.LastExitCode == nil || *s.LastExitCode != 1 {
		t.Errorf("LastExitCode = %v, want 1", s.LastExitCode)
	}
	if s.PID != nil || s.StartedAt != nil || s.ReelOffsetSeconds != nil {
		t.Errorf("process fields not cleared: pid=%v started=%v offset=%v", s.PID, s.StartedAt, s.ReelOffsetSeconds)
	}
}

func TestStopNeverCountsAsCrash(t *testing.T) {
	c := newTestCamera(t, "run")
	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 1)
	if _, err := c.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	// A wrongly handled exit would arrive as a separate loop event after
	// Stop replied, so give it time to show up (a negative check needs a wait).
	time.Sleep(150 * time.Millisecond)
	if s := c.State(); s.Status != Stopped {
		t.Errorf("status = %q after stop, want stopped", s.Status)
	}
	if n := c.opts.Counters.UnexpectedExits.Load(); n != 0 {
		t.Errorf("UnexpectedExits = %d, want 0", n)
	}
	if n := c.opts.Counters.Stops.Load(); n != 1 {
		t.Errorf("Stops = %d, want 1", n)
	}
}

func TestRestart(t *testing.T) {
	c := newTestCamera(t, "run")
	before := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)
	after := *mustRunning(t)(c.Restart(t.Context())).PID
	if before == after {
		t.Errorf("PID unchanged after restart: %d", before)
	}
	if pidAlive(before) {
		t.Errorf("old pid %d still alive", before)
	}
	if n := c.opts.Counters.UnexpectedExits.Load(); n != 0 {
		t.Errorf("UnexpectedExits = %d, want 0", n)
	}
}

// Review Focus 2: the HTTP client gives up mid-request.
func TestCallerCancelStillCompletes(t *testing.T) {
	c := newTestCamera(t, "ignore-term", withShutdown(500*time.Millisecond))
	pid := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop err = %v, want DeadlineExceeded", err)
	}
	waitFor(t, 1500*time.Millisecond, "stopped and pid gone", func() bool {
		return c.State().Status == Stopped && !pidAlive(pid)
	})

	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 2)
	if n := startsLogged(t); n != 2 {
		t.Errorf("startsLogged = %d, want 2", n)
	}
}

func TestRunStopsProcessOnCancel(t *testing.T) {
	c := buildTestCamera(t, "run")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	pid := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return within 1s of cancel")
	}
	if pidAlive(pid) {
		t.Errorf("pid %d alive after Run returned", pid)
	}
	if s := c.State(); s.Status != Stopped || s.PID != nil {
		t.Errorf("after Run: status=%q pid=%v, want stopped/nil", s.Status, s.PID)
	}
	// A call after the loop has gone must not hang.
	if _, err := c.Start(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("Start after Run returned: err = %v, want ErrClosed", err)
	}
}

func TestStateDoesNotBlockDuringStop(t *testing.T) {
	c := newTestCamera(t, "ignore-term", withShutdown(500*time.Millisecond))
	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 1)

	stopped := make(chan error, 1)
	go func() {
		_, err := c.Stop(context.Background())
		stopped <- err
	}()
	waitFor(t, time.Second, "status stopping", func() bool { return c.State().Status == Stopping })

	t0 := time.Now()
	s := c.State()
	if d := time.Since(t0); d > 10*time.Millisecond {
		t.Errorf("State() took %v during stop, want < 10ms", d)
	}
	if s.Status != Stopping {
		t.Errorf("status = %q, want stopping", s.Status)
	}
	if err := <-stopped; err != nil {
		t.Errorf("Stop err = %v", err)
	}
	if s := c.State(); s.Status != Stopped {
		t.Errorf("final status = %q, want stopped", s.Status)
	}
}

func TestStateAtComputesUptime(t *testing.T) {
	start := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	s := State{Status: Running, StartedAt: &start}
	got := s.At(start.Add(2500 * time.Millisecond))
	if got.UptimeSeconds == nil || *got.UptimeSeconds != 2.5 {
		t.Errorf("UptimeSeconds = %v, want 2.5", got.UptimeSeconds)
	}
	if s.UptimeSeconds != nil {
		t.Error("At mutated its receiver")
	}
	if (State{}).At(start).UptimeSeconds != nil {
		t.Error("UptimeSeconds should be nil without StartedAt")
	}
}

// syncBuffer is a bytes.Buffer safe for the loop goroutine to write while
// the test reads.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestLogsCarryCameraAndOp(t *testing.T) {
	var buf syncBuffer
	c := newTestCamera(t, "run", func(_ *config.Camera, co *CameraOptions) {
		co.Logger = log.NewWithOptions(&buf, log.Options{Formatter: log.LogfmtFormatter})
	})
	mustRunning(t)(c.Restart(t.Context()))
	waitStarts(t, 1)
	if _, err := c.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, op := range []string{"op=start", "op=restart", "op=stop"} {
		if !strings.Contains(out, op) {
			t.Errorf("log lacks %s:\n%s", op, out)
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if !strings.Contains(line, "camera=CAM_T") || !strings.Contains(line, "op=") {
			t.Errorf("log line without camera/op: %s", line)
		}
	}
}
