package camera

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/config"
	"factorywatch/simulator/internal/testutil"
)

// testOption tweaks the camera config or camera options before New.
// Later tasks add their own (restart policy, loop=false, ...).
type testOption func(*config.Camera, *CameraOptions)

func withShutdown(d time.Duration) testOption {
	return func(_ *config.Camera, co *CameraOptions) { co.ShutdownTimeout = d }
}

func withGrace(d time.Duration) testOption {
	return func(_ *config.Camera, co *CameraOptions) { co.StartupGrace = d }
}

func withLoop(loop bool) testOption {
	return func(c *config.Camera, _ *CameraOptions) { c.Loop = loop }
}

// withPolicy sets the restart policy. Arguments follow the field order of
// config.RestartPolicy so tests read like the brief: {enabled, max_retries,
// initial, max, reset_after} (seconds).
func withPolicy(enabled bool, maxRetries int, initial, maxB, resetAfter float64) testOption {
	return func(_ *config.Camera, co *CameraOptions) {
		co.Restart = config.RestartPolicy{
			Enabled: enabled, MaxRetries: maxRetries, InitialBackoffSeconds: initial,
			MaxBackoffSeconds: maxB, ResetAfterRunningSeconds: resetAfter,
		}
	}
}

// withModeFile gives successive fake starts the given modes, one line each;
// once they are used up the fake falls back to FAKEFF_MODE. CameraOptions run after
// buildTestCamera's own t.Setenv, so this overrides its empty default.
func withModeFile(t *testing.T, modes ...string) testOption {
	return func(*config.Camera, *CameraOptions) {
		path := filepath.Join(t.TempDir(), "modes")
		if err := os.WriteFile(path, []byte(strings.Join(modes, "\n")+"\n"), 0o644); err != nil {
			t.Fatalf("write mode file: %v", err)
		}
		t.Setenv("FAKEFF_MODE_FILE", path)
	}
}

// buildTestCamera returns a camera wired to the fake FFmpeg in the given
// FAKEFF_MODE, without starting its loop. The fake is configured through
// environment variables, which child processes inherit; t.Setenv also marks
// the test as non-parallel, which these process-spawning tests need anyway.
func buildTestCamera(t *testing.T, mode string, opts ...testOption) *Camera {
	t.Helper()
	ff := testutil.FakeFF(t)
	dir := t.TempDir()
	t.Setenv("FAKEFF_MODE", mode)
	t.Setenv("FAKEFF_MODE_FILE", "")
	t.Setenv("FAKEFF_LOG", filepath.Join(dir, "fakeff.log"))
	// Cleanups run last-registered-first, so this one runs after
	// newTestCamera's (registered later) has cancelled the loop: it only
	// finds something when the camera lost track of a process, e.g. a test
	// failed half-way or the code under test is broken. The fakes run in
	// their own process group (Setpgid), so without this they would outlive
	// `go test`.
	t.Cleanup(func() { killStrayFakes(dir, ff) })

	cfg := config.Camera{
		ID: "CAM_T", FactoryID: "F1", WorkstationID: "WS1",
		VideoPath: filepath.Join(dir, "reel 1.mp4"), RTSPPath: "cam_t",
		Loop: true, Enabled: true, DurationSeconds: 100,
	}
	co := CameraOptions{
		FFmpegPath:      ff,
		RTSPURL:         "rtsp://localhost:8554/cam_t",
		Transport:       "tcp",
		ShutdownTimeout: 300 * time.Millisecond,
		StartupGrace:    100 * time.Millisecond,
		Restart:         config.RestartPolicy{MaxRetries: 3, InitialBackoffSeconds: 0.05, MaxBackoffSeconds: 1, ResetAfterRunningSeconds: 30},
		TempDir:         dir,
		Counters:        &Counters{},
		Logger:          log.New(io.Discard), // keep test output pristine
	}
	for _, f := range opts {
		f(&cfg, &co)
	}
	return New(cfg, co)
}

// newTestCamera is buildTestCamera plus a running loop. Cleanup cancels the
// loop and waits for Run to return, so no fake process outlives the test
// (t.TempDir removal is registered earlier and therefore runs later).
func newTestCamera(t *testing.T, mode string, opts ...testOption) *Camera {
	t.Helper()
	c := buildTestCamera(t, mode, opts...)
	runTestCamera(t, c)
	return c
}

// runTestCamera starts c's loop, with the same cleanup as newTestCamera.
// Tests that must set unexported Camera fields (e.g. onPublish) before the
// loop starts use buildTestCamera + runTestCamera.
func runTestCamera(t *testing.T, c *Camera) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("camera Run did not return after cancel")
		}
	})
}

// startsLogged counts fake publisher starts recorded in FAKEFF_LOG.
func startsLogged(t *testing.T) int {
	t.Helper()
	data, err := os.ReadFile(os.Getenv("FAKEFF_LOG"))
	if os.IsNotExist(err) {
		return 0
	}
	if err != nil {
		t.Fatalf("read fake log: %v", err)
	}
	n := 0
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) != "" {
			n++
		}
	}
	return n
}

// waitStarts waits until the fake has logged n starts. The fake installs
// its SIGTERM handler before logging, so after this a SIGTERM is handled
// by the fake's own code (no fixed sleeps needed).
func waitStarts(t *testing.T, n int) {
	t.Helper()
	waitFor(t, 2*time.Second, "fake start logged", func() bool { return startsLogged(t) >= n })
}

// waitFor polls cond until it is true or the timeout expires.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", timeout, what)
		}
		// 1 ms because some states under test last only ~50 ms (a pending
		// backoff); cond is cheap (an atomic load or a small file read).
		time.Sleep(time.Millisecond)
	}
}

// killStrayFakes SIGKILLs every live fake whose command line mentions dir
// (the test's own temp dir, which holds the video and still paths). It
// matches the process table rather than FAKEFF_LOG because a freshly built
// fake can take longer than the startup grace to write its log line, and
// matching command lines (not remembered PIDs) never hits a reused PID.
func killStrayFakes(dir, ff string) {
	out, err := exec.Command("ps", "-A", "-o", "pid=,args=").Output()
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(out), "\n") {
		pidStr, args, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || !strings.HasPrefix(strings.TrimSpace(args), ff) || !strings.Contains(args, dir) {
			continue
		}
		if pid, err := strconv.Atoi(pidStr); err == nil {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
}

// startTimes returns the unix-ms timestamp of every logged fake start.
func startTimes(t *testing.T) []int64 {
	t.Helper()
	data, err := os.ReadFile(os.Getenv("FAKEFF_LOG"))
	if err != nil {
		t.Fatalf("read fake log: %v", err)
	}
	var ts []int64
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		ms, err := strconv.ParseInt(f[0], 10, 64)
		if err != nil {
			t.Fatalf("bad fake log line %q: %v", line, err)
		}
		ts = append(ts, ms)
	}
	return ts
}

// pidAlive uses signal 0, which checks existence without sending anything.
// The camera reaps its children, so a stopped publisher's PID is gone.
func pidAlive(pid int) bool { return syscall.Kill(pid, 0) == nil }

// mustRunning checks a (State, error) pair is a running camera with a PID.
// It returns a func because Go only lets f(g()) spread g's results when they
// are f's only arguments: write mustRunning(t)(c.Start(ctx)).
func mustRunning(t *testing.T) func(State, error) State {
	return func(s State, err error) State {
		t.Helper()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if s.Status != Running || s.PID == nil {
			t.Fatalf("want running with pid, got status=%q pid=%v", s.Status, s.PID)
		}
		return s
	}
}
