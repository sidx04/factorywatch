package camera

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/config"
)

// fakeRun is one line of FAKEFF_LOG: a publisher start or a frame grab.
type fakeRun struct {
	pid  int
	args string
}

func (r fakeRun) isGrab() bool  { return strings.Contains(r.args, "-frames:v") }
func (r fakeRun) isStill() bool { return strings.Contains(r.args, "-loop 1") }

func fakeRuns(t *testing.T) []fakeRun {
	t.Helper()
	data, err := os.ReadFile(os.Getenv("FAKEFF_LOG"))
	if err != nil {
		t.Fatalf("read fake log: %v", err)
	}
	var runs []fakeRun
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.SplitN(line, " ", 3)
		if len(f) < 3 {
			continue
		}
		pid, err := strconv.Atoi(f[1])
		if err != nil {
			t.Fatalf("bad fake log line %q", line)
		}
		runs = append(runs, fakeRun{pid: pid, args: f[2]})
	}
	return runs
}

func freeze(units float64) FailureRequest {
	return FailureRequest{Type: FailureFrozenVideo, DurationSeconds: ptrF(units)}
}

// startFrozen starts the camera, freezes it for units (100 ms each, see
// withScale) and checks the frozen state. It returns the reply and the PID
// of the reel publisher that the freeze replaced.
func startFrozen(t *testing.T, c *Camera, units float64) (State, int) {
	t.Helper()
	reelPID := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)
	s := inject(t, c, freeze(units))
	if s.Status != Running || s.PID == nil || *s.PID == reelPID {
		t.Fatalf("frozen: status=%q pid=%v, want running with a new pid (reel was %d)", s.Status, s.PID, reelPID)
	}
	if failureType(s) != FailureFrozenVideo || s.ActiveFailure.FrozenPositionSeconds == nil {
		t.Fatalf("frozen: active_failure = %+v, want frozen_video with a position", s.ActiveFailure)
	}
	if s.PositionSeconds != nil || s.ReelStartedAt != nil || s.ReelOffsetSeconds != nil {
		t.Errorf("frozen: position=%v reel_started_at=%v reel_offset=%v, want all nil (no reel publisher)",
			s.PositionSeconds, s.ReelStartedAt, s.ReelOffsetSeconds)
	}
	if pidAlive(reelPID) {
		t.Errorf("reel publisher %d still alive while frozen", reelPID)
	}
	waitStarts(t, 3) // reel, grab, still: the still is up (and handles SIGTERM)
	return s, reelPID
}

func pngPath(c *Camera) string  { return filepath.Join(c.opts.TempDir, c.cfg.ID+".png") }
func listPath(c *Camera) string { return filepath.Join(c.opts.TempDir, c.cfg.ID+".ffconcat") }

func TestFreeze(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn)
	t0 := time.Now()
	fs, _ := startFrozen(t, c, 3)
	stillPID := *fs.PID
	frozen := *fs.ActiveFailure.FrozenPositionSeconds
	if frozen < 0 || frozen > time.Since(t0).Seconds()+0.2 {
		t.Errorf("frozen position = %v, want about the time since start", frozen)
	}
	if fs.ActiveFailure.DurationSeconds == nil || *fs.ActiveFailure.DurationSeconds != 3 || fs.ActiveFailure.EndsAt == nil {
		t.Errorf("active_failure = %+v, want duration 3 and ends_at", *fs.ActiveFailure)
	}

	// Order: reel, then the grab at the frozen position, then the still
	// publisher (the one whose PID the camera shows).
	runs := fakeRuns(t)
	if len(runs) != 3 {
		t.Fatalf("fake runs = %d (%v), want reel, grab, still", len(runs), runs)
	}
	if !runs[1].isGrab() || !strings.Contains(runs[1].args, "-ss "+fmt.Sprintf("%.3f", frozen)+" ") {
		t.Errorf("run 2 = %q, want a grab at -ss %.3f", runs[1].args, frozen)
	}
	if !runs[2].isStill() || runs[2].pid != stillPID || !strings.Contains(runs[2].args, pngPath(c)) {
		t.Errorf("run 3 = %d %q, want the still publisher (pid %d) of %s", runs[2].pid, runs[2].args, stillPID, pngPath(c))
	}

	injectedAt := fs.ActiveFailure.StartedAt
	waitFor(t, 2*time.Second, "resume after the freeze", func() bool {
		s := c.State()
		return s.ActiveFailure == nil && s.PID != nil && *s.PID != stillPID
	})
	if d := time.Since(injectedAt); d < 290*time.Millisecond {
		t.Errorf("resumed %v after the freeze began, want about 300ms", d)
	}
	s := c.State()
	want := ResumeOffset(frozen, 3, 100)
	if s.Status != Running || s.ReelOffsetSeconds == nil || *s.ReelOffsetSeconds != want {
		t.Fatalf("resumed: status=%q reel_offset=%v, want running at %d", s.Status, s.ReelOffsetSeconds, want)
	}
	if s.PositionSeconds == nil || *s.PositionSeconds < float64(want) {
		t.Errorf("resumed: position = %v, want >= %d", s.PositionSeconds, want)
	}

	waitStarts(t, 4)
	runs = fakeRuns(t)
	resume := runs[3]
	if want > 0 {
		if !strings.Contains(resume.args, "-f concat -safe 0 -i "+listPath(c)) || strings.Contains(resume.args, "-stream_loop") {
			t.Errorf("resume args = %q, want the concat list publisher", resume.args)
		}
		list, err := os.ReadFile(listPath(c))
		if err != nil {
			t.Fatalf("read resume list: %v", err)
		}
		if !strings.Contains(string(list), fmt.Sprintf("inpoint %d\n", want)) {
			t.Errorf("resume list lacks inpoint %d:\n%.200s", want, list)
		}
	} else if !strings.Contains(resume.args, "-stream_loop -1 -i ") {
		t.Errorf("resume at 0: args = %q, want the offset-0 reel args", resume.args)
	}

	if pidAlive(stillPID) {
		t.Errorf("still publisher %d alive after resume", stillPID)
	}
	if _, err := os.Stat(pngPath(c)); !os.IsNotExist(err) {
		t.Errorf("frozen frame still on disk after resume (stat err %v)", err)
	}
	// The freeze is not a crash: no counters of the restart policy move.
	if s.RestartCount != 0 || c.opts.Counters.AutoRestarts.Load() != 0 || c.opts.Counters.UnexpectedExits.Load() != 0 {
		t.Errorf("restart_count=%d auto=%d unexpected=%d, want all 0", s.RestartCount,
			c.opts.Counters.AutoRestarts.Load(), c.opts.Counters.UnexpectedExits.Load())
	}
	if s.LastError != nil {
		t.Errorf("last_error = %q, want nil", *s.LastError)
	}
}

func TestFreezeEarlyClearUsesActualTime(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn)
	fs, _ := startFrozen(t, c, 30) // 3 s
	frozen := *fs.ActiveFailure.FrozenPositionSeconds

	time.Sleep(100 * time.Millisecond)
	s, err := c.ClearFailure(t.Context())
	if err != nil {
		t.Fatalf("ClearFailure: %v", err)
	}
	if s.Status != Running || s.ActiveFailure != nil || s.ReelOffsetSeconds == nil {
		t.Fatalf("after clear: status=%q failure=%v offset=%v, want running, no failure, an offset",
			s.Status, s.ActiveFailure, s.ReelOffsetSeconds)
	}
	// About 0.1 s frozen, not the requested 30 units: the same whole second
	// as the frozen position, or the next one.
	if off, lo := *s.ReelOffsetSeconds, int(math.Floor(frozen)); off != lo && off != lo+1 {
		t.Errorf("offset = %d after ~0.1s frozen at %v, want %d or %d", off, frozen, lo, lo+1)
	}
}

func TestFreezeGrabFails(t *testing.T) {
	for _, mode := range []string{"fail", "empty"} {
		t.Run("FAKEFF_GRAB="+mode, func(t *testing.T) {
			withScale(t)
			c := newTestCamera(t, "run", policyOn)
			t.Setenv("FAKEFF_GRAB", mode)
			reelPID := *mustRunning(t)(c.Start(t.Context())).PID
			waitStarts(t, 1)

			s, err := c.InjectFailure(t.Context(), freeze(3))
			if err == nil || errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want a grab error (neither conflict nor invalid)", err)
			}
			for _, s := range []State{s, c.State()} {
				if s.Status != Running || s.PID == nil || *s.PID != reelPID || s.ActiveFailure != nil || s.PositionSeconds == nil {
					t.Errorf("after failed grab: status=%q pid=%v failure=%v position=%v, want the reel (%d) untouched",
						s.Status, s.PID, s.ActiveFailure, s.PositionSeconds, reelPID)
				}
			}
			if !pidAlive(reelPID) {
				t.Errorf("reel publisher %d died", reelPID)
			}
			if runs := fakeRuns(t); len(runs) != 2 || !runs[1].isGrab() {
				t.Errorf("fake runs = %v, want reel and grab only", runs)
			}
		})
	}
}

func TestFreezeStillDiesUnexpectedly(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn, withModeFile(t, "run", "exit-after:200:1"))
	fs, _ := startFrozen(t, c, 5)
	stillPID := *fs.PID

	waitFor(t, 2*time.Second, "failed after the still died", func() bool { return c.State().Status == Failed })
	s := c.State()
	if s.ActiveFailure != nil || s.NextRestartAt == nil || s.LastError == nil || s.PID != nil {
		t.Errorf("failed: failure=%v next_restart_at=%v last_error=%v pid=%v, want no failure, a restart scheduled, an error, no pid",
			s.ActiveFailure, s.NextRestartAt, s.LastError, s.PID)
	}

	waitFor(t, 2*time.Second, "running after the restart", func() bool {
		s := c.State()
		return s.Status == Running && s.PID != nil && *s.PID != stillPID
	})
	s = c.State()
	if s.ReelOffsetSeconds == nil || *s.ReelOffsetSeconds != 0 || s.RestartCount != 1 {
		t.Errorf("restarted: reel_offset=%v restart_count=%d, want offset 0, 1 restart", s.ReelOffsetSeconds, s.RestartCount)
	}
	if n := c.opts.Counters.UnexpectedExits.Load(); n != 1 {
		t.Errorf("UnexpectedExits = %d, want 1", n)
	}
	waitStarts(t, 4) // reel, grab, still, restarted reel
	runs := fakeRuns(t)
	if last := runs[len(runs)-1]; !strings.Contains(last.args, "-stream_loop -1 -i ") {
		t.Errorf("restart args = %q, want the offset-0 reel", last.args)
	}
	if _, err := os.Stat(pngPath(c)); !os.IsNotExist(err) {
		t.Errorf("frozen frame left on disk (stat err %v)", err)
	}

	// The freeze's end timer (500 ms) must have been cancelled: no resume
	// swap replaces the restarted reel.
	pid := *s.PID
	time.Sleep(600 * time.Millisecond)
	if s := c.State(); s.PID == nil || *s.PID != pid || len(fakeRuns(t)) != len(runs) {
		t.Errorf("publisher changed after the restart (pid %v, runs %d->%d)", s.PID, len(runs), len(fakeRuns(t)))
	}
}

func TestStopDuringFreeze(t *testing.T) {
	withScale(t)
	// The still ignores SIGTERM, so stopping it takes the whole shutdown
	// timeout: a wide window to catch an inconsistent snapshot.
	c := buildTestCamera(t, "run", policyOn, withModeFile(t, "run", "ignore-term"))
	var mu sync.Mutex
	var published []State
	c.onPublish = func(s State) { mu.Lock(); published = append(published, s); mu.Unlock() }
	runTestCamera(t, c)
	fs, _ := startFrozen(t, c, 3)
	stillPID := *fs.PID

	s, err := c.Stop(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Every snapshot ever published, however briefly: none may show the
	// still's PID without the freeze unless it says stopping, or it would
	// claim the reel is live.
	mu.Lock()
	for _, p := range published {
		if p.ActiveFailure == nil && p.PID != nil && *p.PID == stillPID && p.Status != Stopping {
			t.Errorf("inconsistent snapshot published during stop: status=%q pid=%d active_failure=nil", p.Status, *p.PID)
		}
	}
	mu.Unlock()
	if s.Status != Stopped || s.PID != nil || s.ActiveFailure != nil {
		t.Fatalf("after stop: status=%q pid=%v failure=%v, want stopped/nil/nil", s.Status, s.PID, s.ActiveFailure)
	}
	if pidAlive(stillPID) {
		t.Errorf("still publisher %d alive after stop", stillPID)
	}
	if _, err := os.Stat(pngPath(c)); !os.IsNotExist(err) {
		t.Errorf("frozen frame left on disk (stat err %v)", err)
	}

	time.Sleep(500 * time.Millisecond) // past the 300 ms freeze end
	if s := c.State(); s.Status != Stopped || s.PID != nil {
		t.Errorf("later: status=%q pid=%v, want stopped (nothing resumes)", s.Status, s.PID)
	}
	if n := len(fakeRuns(t)); n != 3 {
		t.Errorf("fake runs = %d, want 3 (reel, grab, still)", n)
	}
}

// TestResumeListEndRestartsAtZero: a resume publisher that plays its whole
// list exits 0; on a looping camera that means "start the reel over", not a
// crash.
func TestResumeListEndRestartsAtZero(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn, withModeFile(t, "run", "run", "exit-after:200:0"))
	startFrozen(t, c, 3)
	waitFor(t, 2*time.Second, "resume", func() bool {
		s := c.State()
		return s.ActiveFailure == nil && s.ReelOffsetSeconds != nil && *s.ReelOffsetSeconds > 0
	})
	resumePID := *c.State().PID
	waitFor(t, 2*time.Second, "reel restarted at 0", func() bool {
		s := c.State()
		return s.Status == Running && s.PID != nil && *s.PID != resumePID
	})
	s := c.State()
	if *s.ReelOffsetSeconds != 0 || s.RestartCount != 0 || s.LastError != nil || s.LastExitCode == nil || *s.LastExitCode != 0 {
		t.Errorf("restarted: offset=%v restart_count=%d last_error=%v last_exit=%v, want 0/0/nil/0",
			*s.ReelOffsetSeconds, s.RestartCount, s.LastError, s.LastExitCode)
	}
	if u, a := c.opts.Counters.UnexpectedExits.Load(), c.opts.Counters.AutoRestarts.Load(); u != 0 || a != 0 {
		t.Errorf("UnexpectedExits=%d AutoRestarts=%d, want 0/0", u, a)
	}
	waitStarts(t, 5) // reel, grab, still, resume, restarted reel
	runs := fakeRuns(t)
	if last := runs[len(runs)-1]; !strings.Contains(last.args, "-stream_loop -1 -i ") {
		t.Errorf("restart args = %q, want the offset-0 reel", last.args)
	}
}

// TestFreezeKeepsStableRunClock: the publisher swaps of a freeze do not
// restart the "running for reset_after_running_seconds" clock (Task 4).
// The reel runs ~0.2 s, the freeze 0.3 s, the resume ~0.2 s before it
// crashes: only the whole run (~0.7 s) reaches the 0.6 s reset, so the
// crash is retried only if the clock survived both swaps.
func TestFreezeKeepsStableRunClock(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", withPolicy(true, 1, 0.05, 1, 0.6),
		withModeFile(t, "exit:1", "run", "run", "exit-after:200:1"))
	if s, _ := c.Start(t.Context()); s.Status != Failed {
		t.Fatalf("first start: status %q, want failed", s.Status)
	}
	waitFor(t, 2*time.Second, "auto-restarted", func() bool { return c.State().Status == Running })
	waitStarts(t, 2)
	time.Sleep(200 * time.Millisecond)
	inject(t, c, freeze(3))
	// Retries were used up (1 of 1); a stable run resets them, so the
	// resume's crash is retried and the camera runs again.
	waitFor(t, 3*time.Second, "restart after the resume crashed", func() bool {
		s := c.State()
		return s.Status == Running && s.RestartCount == 2
	})
}

func TestStateDuringGrabDoesNotBlock(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn)
	t.Setenv("FAKEFF_GRAB", "slow:300")
	reelPID := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)

	injected := make(chan error, 1)
	go func() {
		_, err := c.InjectFailure(context.Background(), freeze(3))
		injected <- err
	}()
	waitStarts(t, 2) // the grab is logged when it begins
	t0 := time.Now()
	s := c.State()
	if d := time.Since(t0); d > 10*time.Millisecond {
		t.Errorf("State() took %v during the grab, want < 10ms", d)
	}
	if s.Status != Running || *s.PID != reelPID || s.ActiveFailure != nil {
		t.Errorf("during grab: status=%q pid=%d failure=%v, want the running reel", s.Status, *s.PID, s.ActiveFailure)
	}
	if err := <-injected; err != nil {
		t.Fatalf("InjectFailure: %v", err)
	}
}

// TestShutdownDuringGrab: Ctrl-C while a grab runs must not wait out the
// grab's 10 s timeout; the grab is cancelled and every process stopped.
func TestShutdownDuringGrab(t *testing.T) {
	withScale(t)
	c := buildTestCamera(t, "run", policyOn)
	t.Setenv("FAKEFF_GRAB", "slow:5000")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	defer func() { cancel(); <-done }()
	reelPID := *mustRunning(t)(c.Start(t.Context())).PID
	waitStarts(t, 1)

	injected := make(chan error, 1)
	go func() {
		_, err := c.InjectFailure(context.Background(), freeze(3))
		injected <- err
	}()
	waitStarts(t, 2)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of cancel during a grab")
	}
	if err := <-injected; err == nil {
		t.Error("InjectFailure succeeded, want an error after shutdown")
	}
	if pidAlive(reelPID) {
		t.Errorf("reel publisher %d alive after shutdown", reelPID)
	}
}

// TestFreezeLoopFalse: a non-looping camera resumes from its list once
// through to the end, not for seven days.
func TestFreezeLoopFalse(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn, withLoop(false))
	startFrozen(t, c, 3)
	waitFor(t, 2*time.Second, "resume", func() bool { return c.State().ActiveFailure == nil })
	list, err := os.ReadFile(listPath(c))
	if err != nil {
		t.Fatalf("read resume list: %v", err)
	}
	if n := strings.Count(string(list), "file '"); n != 1 {
		t.Errorf("resume list has %d file entries, want 1 (no repeats without loop):\n%s", n, list)
	}
}

// The swap log line must show the reel offset as a number (resume) and
// omit it for the still, never a pointer address.
func TestFreezeSwapLogsReelOffset(t *testing.T) {
	withScale(t)
	var buf syncBuffer
	c := newTestCamera(t, "run", policyOn, func(_ *config.Camera, co *CameraOptions) {
		co.Logger = log.NewWithOptions(&buf, log.Options{Formatter: log.LogfmtFormatter})
	})
	startFrozen(t, c, 30)
	s, err := c.ClearFailure(t.Context())
	if err != nil || s.ReelOffsetSeconds == nil {
		t.Fatalf("ClearFailure: state %+v, err %v; want a reel offset", s, err)
	}
	var swaps []string
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.Contains(line, `msg="publisher swapped in"`) {
			swaps = append(swaps, line)
		}
	}
	if len(swaps) != 2 {
		t.Fatalf("want 2 swap lines (still, resume), got %d:\n%s", len(swaps), buf.String())
	}
	if strings.Contains(swaps[0], "reel_offset=") {
		t.Errorf("still swap line has a reel_offset: %s", swaps[0])
	}
	if want := fmt.Sprintf("reel_offset=%d", *s.ReelOffsetSeconds); !strings.Contains(swaps[1], want+" ") && !strings.HasSuffix(swaps[1], want) {
		t.Errorf("resume swap line lacks %s: %s", want, swaps[1])
	}
}

func TestGrabPosition(t *testing.T) {
	for _, c := range []struct{ pos, d, want float64 }{
		{12.3456, 100, 12.346}, // rounded to the ms the grab is given
		{2.990, 3, 2.96},       // inside the last frame: back to its start
		{2.9999, 3, 2.96},      // would round up to d itself
		{2.96, 3, 2.96},        // exactly the last frame's start
		{2.95, 3, 2.95},        // earlier frames are untouched
		{0.02, 0.04, 0},        // a one-frame reel: frame 0
		{5.5, 0, 5.5},          // unknown duration: no clamp
	} {
		if got := grabPosition(c.pos, c.d); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("grabPosition(%v, %v) = %v, want %v", c.pos, c.d, got, c.want)
		}
	}
}

// A one-frame (0.04 s at 25 fps) reel puts every position inside its last
// frame, so a freeze at any moment must grab frame 0, not -ss past it (real
// FFmpeg writes no image there and the freeze fails with a 500).
func TestFreezeInLastFrame(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn, func(cfg *config.Camera, _ *CameraOptions) {
		cfg.DurationSeconds = 0.04
	})
	time.Sleep(30 * time.Millisecond) // land somewhere inside the frame
	fs, _ := startFrozen(t, c, 3)
	if frozen := *fs.ActiveFailure.FrozenPositionSeconds; frozen != 0 {
		t.Errorf("frozen_position_seconds = %v, want 0 (start of the last frame)", frozen)
	}
	if runs := fakeRuns(t); len(runs) < 2 || !strings.Contains(runs[1].args, "-ss 0.000 ") {
		t.Errorf("grab = %v, want -ss 0.000", runs)
	}
}
