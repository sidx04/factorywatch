package state

import (
	"bufio"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"factorywatch/stream-monitor/internal/config"
	"factorywatch/stream-monitor/internal/events"
	"factorywatch/stream-monitor/internal/health"
	"factorywatch/stream-monitor/internal/testutil"
)

const ms = time.Millisecond

// fakeEnv points the fake reader at per-test files. Tests that use it must
// not run in parallel (t.Setenv).
type fakeEnv struct {
	path     string // fake reader binary
	modeFile string // one mode per line, popped by each reader start
	logFile  string // "<unix-ms> <pid> <url>" per reader start
}

func setupFake(t *testing.T, mode string) fakeEnv {
	t.Helper()
	dir := t.TempDir()
	env := fakeEnv{
		path:     testutil.FakeReader(t),
		modeFile: filepath.Join(dir, "modes"),
		logFile:  filepath.Join(dir, "starts.log"),
	}
	t.Setenv("FAKEREADER_MODE", mode)
	t.Setenv("FAKEREADER_MODE_FILE", env.modeFile)
	t.Setenv("FAKEREADER_MODE_DIR", "")
	t.Setenv("FAKEREADER_LOG", env.logFile)
	t.Setenv("FAKEREADER_INTERVAL_MS", "20")
	return env
}

func writeModes(t *testing.T, file string, modes ...string) {
	t.Helper()
	if err := os.WriteFile(file, []byte(strings.Join(modes, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func repeat(mode string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = mode
	}
	return out
}

// testOptions: the design's values scaled down about 10x so tests run fast.
func testOptions(path string) Options {
	return Options{
		Camera:     config.Camera{ID: "CAM-001", RTSPURL: "rtsp://test/CAM-001"},
		FFmpegPath: path,
		FPS:        2, Width: 32, Height: 18,
		Params: health.Params{
			Freshness:       400 * ms,
			Grace:           250 * ms,
			FrozenWindow:    400 * ms,
			Threshold:       0.05,
			RecoverySamples: 3,
		},
		FastRetry:   25 * ms,
		Backoff:     []time.Duration{50 * ms, 100 * ms},
		Jitter:      0,
		Tick:        10 * ms,
		StopTimeout: time.Second,
	}
}

// recorder collects emitted events. Emit must never block, so a full
// channel is a test failure, not a wait.
type recorder struct {
	t  *testing.T
	ch chan events.Event
}

func newRecorder(t *testing.T) *recorder { return &recorder{t: t, ch: make(chan events.Event, 1000)} }

func (r *recorder) emit(e events.Event) {
	select {
	case r.ch <- e:
	default:
		r.t.Error("event channel full")
	}
}

// startWatcher runs w until the returned stop is called (or the test ends).
// stop cancels, waits for Run to return, and reports how long that took.
func startWatcher(t *testing.T, o Options) (*Watcher, *recorder, func() time.Duration) {
	t.Helper()
	rec := newRecorder(t)
	o.Emit = rec.emit
	w := NewWatcher(o)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	stopped := false
	var took time.Duration
	stop := func() time.Duration {
		if stopped {
			return took
		}
		stopped = true
		t0 := time.Now()
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return")
		}
		took = time.Since(t0)
		return took
	}
	t.Cleanup(func() { stop() })
	return w, rec, stop
}

// expectStates reads events in order and requires exactly these states next.
func expectStates(t *testing.T, ch <-chan events.Event, timeout time.Duration, states ...health.State) []events.Event {
	t.Helper()
	var got []events.Event
	deadline := time.After(timeout)
	for _, want := range states {
		select {
		case e := <-ch:
			got = append(got, e)
			if e.HealthState != want {
				t.Fatalf("event %d: %s -> %s (%q), want %s; so far %v", len(got), e.PreviousState, e.HealthState, e.Reason, want, stateList(got))
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %s; got %v", want, stateList(got))
		}
	}
	return got
}

func stateList(es []events.Event) []health.State {
	var s []health.State
	for _, e := range es {
		s = append(s, e.HealthState)
	}
	return s
}

func waitUntil(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * ms)
	}
}

// starts reads the fake's start log: one unix-ms time per reader start.
func starts(t *testing.T, file string) []time.Time {
	t.Helper()
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []time.Time
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		err := sc.Err()
		if err != nil {
			t.Fatal(err)
		}
		ms, err := strconv.ParseInt(strings.Fields(sc.Text())[0], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, time.UnixMilli(ms))
	}
	return out
}

func processGone(pid int) bool {
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}

func TestWatcherHealthy(t *testing.T) {
	env := setupFake(t, "changing")
	w, rec, _ := startWatcher(t, testOptions(env.path))
	expectStates(t, rec.ch, 2*time.Second, health.Healthy)
	waitUntil(t, "HEALTHY snapshot", time.Second, func() bool { return w.Snapshot().HealthState == health.Healthy })
	s := w.Snapshot()
	if !s.Connected || s.ReaderPID <= 0 || s.LastFrameAt == nil {
		t.Fatalf("snapshot %+v: want connected, a reader PID and a last frame time", s)
	}
	if s.CameraID != "CAM-001" || s.RTSPURL != "rtsp://test/CAM-001" || s.PreviousState != health.Unknown {
		t.Fatalf("snapshot %+v", s)
	}
	if s.LastFrameAt.Location() != time.UTC || s.Since.Location() != time.UTC {
		t.Fatalf("snapshot times must be UTC: %+v", s)
	}
	if w.ReaderPID() != s.ReaderPID {
		t.Fatalf("ReaderPID() %d, snapshot %d", w.ReaderPID(), s.ReaderPID)
	}
}

func TestWatcherFrozenAndRecovery(t *testing.T) {
	env := setupFake(t, "changing")
	writeModes(t, env.modeFile, "still") // first reader still, the next ones changing
	w, rec, _ := startWatcher(t, testOptions(env.path))
	expectStates(t, rec.ch, 2*time.Second, health.Frozen)
	// End the freeze the way the simulator does: the still publisher is
	// replaced. The restart is inside the grace, so no DISCONNECTED.
	if err := syscall.Kill(w.ReaderPID(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	expectStates(t, rec.ch, 2*time.Second, health.Recovering, health.Healthy)
}

func TestWatcherDisconnectedBackoff(t *testing.T) {
	env := setupFake(t, "exit:1")
	o := testOptions(env.path)
	// Backoff well above a fast-retry gap (25 ms plus a process start), so
	// the two kinds of gap cannot be confused.
	o.Backoff = []time.Duration{150 * ms, 300 * ms}
	_, rec, stop := startWatcher(t, o)
	es := expectStates(t, rec.ch, 2*time.Second, health.Disconnected)
	if !strings.Contains(es[0].Reason, "404") {
		t.Fatalf("reason %q should carry the reader's last stderr line", es[0].Reason)
	}
	if es[0].Details.ConsecutiveFailures < 2 || es[0].Details.ReconnectAttempts < 1 {
		t.Fatalf("details %+v", es[0].Details)
	}
	disconnectedAt := es[0].OccurredAt
	time.Sleep(1200 * ms) // room for 150 + 300 + 300 ms of backoff
	stop()

	var before, after []time.Time
	for _, s := range starts(t, env.logFile) {
		if s.Before(disconnectedAt) {
			before = append(before, s)
		} else {
			after = append(after, s)
		}
	}
	if len(before) < 3 {
		t.Fatalf("%d starts inside the grace, want fast retries (>= 3)", len(before))
	}
	for i := 1; i < len(before); i++ {
		if g := before[i].Sub(before[i-1]); g < 25*ms || g >= 150*ms {
			t.Errorf("gap %d inside the grace %v, want fast retry (25 ms + start)", i, g)
		}
	}
	// after[0] may still be a fast retry scheduled before DISCONNECTED; the
	// reader it started exits while DISCONNECTED, so backoff applies from then.
	if len(after) < 3 {
		t.Fatalf("%d starts after DISCONNECTED, want >= 3", len(after))
	}
	if g := after[1].Sub(after[0]); g < 150*ms {
		t.Errorf("first gap after DISCONNECTED %v, want >= 150 ms", g)
	}
	if g := after[2].Sub(after[1]); g < 300*ms {
		t.Errorf("second gap after DISCONNECTED %v, want >= 300 ms", g)
	}
}

func TestWatcherStale(t *testing.T) {
	env := setupFake(t, "changing")
	w, rec, _ := startWatcher(t, testOptions(env.path))
	expectStates(t, rec.ch, 2*time.Second, health.Healthy)
	// kill -STOP: the reader stays connected but delivers nothing.
	pid := w.ReaderPID()
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	expectStates(t, rec.ch, 2*time.Second, health.Stale)
	// The stream is gone for good: the reader dies and every reconnect fails.
	writeModes(t, env.modeFile, repeat("exit:1", 50)...)
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	expectStates(t, rec.ch, 2*time.Second, health.Disconnected)
}

// Review Focus 1: the monitor starts before MediaMTX or the simulator.
func TestWatcherStartsBeforeStream(t *testing.T) {
	env := setupFake(t, "changing")
	writeModes(t, env.modeFile, repeat("exit:1", 10)...)
	w, rec, _ := startWatcher(t, testOptions(env.path))
	expectStates(t, rec.ch, 5*time.Second, health.Disconnected, health.Recovering, health.Healthy)
	waitUntil(t, "HEALTHY snapshot", time.Second, func() bool { return w.Snapshot().HealthState == health.Healthy })
	s := w.Snapshot()
	// A frame resets the failure count; attempts and the last error stay.
	if s.ConsecutiveFailures != 0 || s.ReconnectAttempts != 10 || !strings.Contains(s.LastError, "404") {
		t.Fatalf("snapshot %+v: want 0 consecutive failures, 10 reconnect attempts, last error with 404", s)
	}
}

// Review Focus 2: Ctrl-C while waiting in backoff.
func TestWatcherStopDuringBackoff(t *testing.T) {
	env := setupFake(t, "exit:1")
	o := testOptions(env.path)
	o.Backoff = []time.Duration{10 * time.Second}
	_, rec, stop := startWatcher(t, o)
	expectStates(t, rec.ch, 2*time.Second, health.Disconnected)
	time.Sleep(100 * ms) // the last reader has exited; now waiting 10 s
	if d := stop(); d > 200*ms {
		t.Fatalf("Run took %v to return during backoff", d)
	}
}

// Review Focus 2: a reader that ignores SIGTERM is killed.
func TestWatcherKillsStubbornReader(t *testing.T) {
	env := setupFake(t, "ignore-term")
	o := testOptions(env.path)
	o.StopTimeout = 200 * ms
	w, rec, stop := startWatcher(t, o)
	expectStates(t, rec.ch, 2*time.Second, health.Healthy)
	pid := w.ReaderPID()
	if d := stop(); d > time.Second {
		t.Fatalf("Run took %v to return", d)
	}
	if !processGone(pid) {
		t.Fatalf("reader %d still exists after Run returned", pid)
	}
	if w.ReaderPID() != 0 {
		t.Fatalf("ReaderPID() = %d after Run returned, want 0", w.ReaderPID())
	}
}

func TestEmitNeverCalledPerFrame(t *testing.T) {
	env := setupFake(t, "changing")
	_, rec, _ := startWatcher(t, testOptions(env.path))
	expectStates(t, rec.ch, 2*time.Second, health.Healthy)
	time.Sleep(2 * time.Second) // ~100 frames at 20 ms
	if n := len(rec.ch); n != 0 {
		t.Fatalf("%d more events after HEALTHY, want none", n)
	}
}
