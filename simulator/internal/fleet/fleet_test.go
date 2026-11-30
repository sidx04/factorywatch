package fleet

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/config"
	"factorywatch/simulator/internal/testutil"
)

// newTestFleet builds a fleet of 4 cameras (CAM-4 disabled) on the fake
// FFmpeg in the given mode. Run is NOT started; use run(t, f).
func newTestFleet(t *testing.T, mode string, grace, shutdown time.Duration, conc int, mut ...func(*config.Config)) *Fleet {
	t.Helper()
	ff := testutil.FakeFF(t)
	dir := t.TempDir()
	t.Setenv("FAKEFF_MODE", mode)
	t.Setenv("FAKEFF_MODE_FILE", "")
	t.Setenv("FAKEFF_LOG", filepath.Join(dir, "fakeff.log"))
	t.Cleanup(func() { killStrays(dir, ff) })

	cfg := &config.Config{
		MediaMTX: config.MediaMTX{Host: "localhost", RTSPPort: 8554, Transport: "tcp"},
		Simulator: config.Simulator{
			StartupConcurrency: conc, FFmpegPath: ff,
			ShutdownTimeoutSeconds: shutdown.Seconds(), StartupGraceSeconds: grace.Seconds(),
		},
	}
	for i := 1; i <= 4; i++ {
		id := "CAM-" + strconv.Itoa(i)
		cfg.Cameras = append(cfg.Cameras, config.Camera{
			ID: id, FactoryID: "F", WorkstationID: "W",
			VideoPath: filepath.Join(dir, "reel "+id+".mp4"), RTSPPath: id,
			Loop: true, Enabled: i != 4, DurationSeconds: 100,
		})
	}
	for _, m := range mut {
		m(cfg)
	}
	f, err := New(cfg, log.New(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// run starts f.Run and returns a cancel+wait func; also registered as cleanup.
func run(t *testing.T, f *Fleet) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.Run(ctx) }()
	var once bool
	stop = func() {
		if once {
			return
		}
		once = true
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("fleet Run did not return after cancel")
		}
	}
	t.Cleanup(stop)
	return stop
}

// killStrays SIGKILLs fakes whose command line mentions dir (see the camera
// tests' helper of the same name).
func killStrays(dir, ff string) {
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

func okCount(rs []Result) (ok, bad int) {
	for _, r := range rs {
		if r.OK {
			ok++
		} else {
			bad++
		}
	}
	return
}

func TestStartAllSkipsDisabled(t *testing.T) {
	f := newTestFleet(t, "run", 50*time.Millisecond, 300*time.Millisecond, 5)
	run(t, f)
	rs := f.StartAll(t.Context())
	if len(rs) != 3 {
		t.Fatalf("got %d results, want 3: %+v", len(rs), rs)
	}
	for _, r := range rs {
		if !r.OK || r.Status != "running" {
			t.Errorf("result %+v, want ok running", r)
		}
	}
	c, _ := f.Camera("CAM-4")
	if s := c.State(); s.Status != "stopped" {
		t.Errorf("disabled camera status %q, want stopped", s.Status)
	}
	if got := f.Cameras(); len(got) != 4 || got[0].Config().ID != "CAM-1" || got[3].Config().ID != "CAM-4" {
		t.Errorf("Cameras() not in config order")
	}
}

func enableAll(c *config.Config) {
	for i := range c.Cameras {
		c.Cameras[i].Enabled = true
	}
}

// fakeStartTimes returns the unix-ms start time of every logged fake start.
func fakeStartTimes(t *testing.T) []int64 {
	t.Helper()
	data, err := os.ReadFile(os.Getenv("FAKEFF_LOG"))
	if err != nil {
		t.Fatalf("read fake log: %v", err)
	}
	var ts []int64
	for _, line := range strings.Split(string(data), "\n") {
		if fl := strings.Fields(line); len(fl) > 0 {
			ms, err := strconv.ParseInt(fl[0], 10, 64)
			if err != nil {
				t.Fatalf("bad log line %q", line)
			}
			ts = append(ts, ms)
		}
	}
	sort.Slice(ts, func(i, j int) bool { return ts[i] < ts[j] })
	return ts
}

func TestStartAllConcurrencyLimit(t *testing.T) {
	const grace = 200 * time.Millisecond
	f := newTestFleet(t, "run", grace, 300*time.Millisecond, 2, enableAll)
	run(t, f)
	began := time.Now()
	rs := f.StartAll(t.Context())
	took := time.Since(began)
	if ok, bad := okCount(rs); ok != 4 || bad != 0 {
		t.Fatalf("results %+v", rs)
	}
	if took < 2*grace {
		t.Errorf("StartAll took %v, want >= %v (two batches of two)", took, 2*grace)
	}
	// Never more than 2 starts inside one grace window: the 3rd start after
	// any start must be at least a grace later. The fake logs its timestamp
	// slightly after exec, so allow 50 ms of jitter.
	ts := fakeStartTimes(t)
	if len(ts) != 4 {
		t.Fatalf("logged %d starts, want 4", len(ts))
	}
	for i := 0; i+2 < len(ts); i++ {
		if d := ts[i+2] - ts[i]; d < (grace - 50*time.Millisecond).Milliseconds() {
			t.Errorf("starts %d and %d only %d ms apart: more than 2 in one window", i, i+2, d)
		}
	}
}

func TestStartAllPartialFailure(t *testing.T) {
	f := newTestFleet(t, "run", 100*time.Millisecond, 300*time.Millisecond, 1)
	// First start (concurrency 1 makes "first" deterministic) exits at once.
	mf := filepath.Join(t.TempDir(), "modes")
	if err := os.WriteFile(mf, []byte("exit:1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKEFF_MODE_FILE", mf)
	run(t, f)
	rs := f.StartAll(t.Context())
	ok, bad := okCount(rs)
	if ok != 2 || bad != 1 {
		t.Fatalf("ok=%d bad=%d: %+v", ok, bad, rs)
	}
	for _, r := range rs {
		if !r.OK && (r.Status != "failed" || r.Error == "") {
			t.Errorf("failed result %+v, want status failed with error", r)
		}
	}
}

func TestStartAllAlreadyRunning(t *testing.T) {
	f := newTestFleet(t, "run", 50*time.Millisecond, 300*time.Millisecond, 5)
	run(t, f)
	f.StartAll(t.Context())
	before := len(fakeStartTimes(t))
	rs := f.StartAll(t.Context())
	if ok, bad := okCount(rs); ok != 3 || bad != 0 {
		t.Fatalf("second StartAll: %+v", rs)
	}
	for _, r := range rs {
		if r.Status != "running" {
			t.Errorf("%+v, want running", r)
		}
	}
	if after := len(fakeStartTimes(t)); after != before {
		t.Errorf("second StartAll launched processes: %d -> %d", before, after)
	}
}

func TestStopAll(t *testing.T) {
	// ignore-term: each stop takes the full 300 ms shutdown timeout, so
	// sequential stops would need ~900 ms.
	f := newTestFleet(t, "ignore-term", 50*time.Millisecond, 300*time.Millisecond, 5)
	run(t, f)
	f.StartAll(t.Context())
	began := time.Now()
	rs := f.StopAll(t.Context())
	took := time.Since(began)
	if took > 700*time.Millisecond {
		t.Errorf("StopAll took %v, want < 700ms (concurrent)", took)
	}
	if len(rs) != 4 {
		t.Fatalf("got %d results, want 4", len(rs))
	}
	for _, r := range rs {
		if !r.OK || r.Status != "stopped" {
			t.Errorf("%+v, want ok stopped", r)
		}
	}
	if h := f.Health(); h.Publishers.ActiveProcesses != 0 || h.Fleet.LastStopMS <= 0 {
		t.Errorf("health after StopAll: %+v", h)
	}
}

func TestHealthCounts(t *testing.T) {
	f := newTestFleet(t, "run", 100*time.Millisecond, 300*time.Millisecond, 5)
	run(t, f)
	f.StartAll(t.Context())
	h := f.Health()
	if h.Cameras.Configured != 4 || h.Cameras.Running != 3 || h.Cameras.Stopped != 1 ||
		h.Cameras.Starting != 0 || h.Cameras.Failed != 0 {
		t.Errorf("cameras: %+v", h.Cameras)
	}
	if h.Publishers.ActiveProcesses != 3 || h.Publishers.Starts != 3 || h.Publishers.Stops != 0 {
		t.Errorf("publishers: %+v", h.Publishers)
	}
	if h.Fleet.LastStartMS <= 0 {
		t.Errorf("last_start_ms = %d, want > 0", h.Fleet.LastStartMS)
	}
	b, _ := json.Marshal(h)
	for _, k := range []string{`"cameras":{"configured":4`, `"publishers":{"active_processes":3`, `"fleet":{"last_start_ms"`} {
		if !strings.Contains(string(b), k) {
			t.Errorf("JSON %s missing %s", b, k)
		}
	}
}

func TestRunRemovesTempDirAndProcesses(t *testing.T) {
	f := newTestFleet(t, "run", 50*time.Millisecond, 300*time.Millisecond, 5)
	stop := run(t, f)
	rs := f.StartAll(t.Context())
	var pids []int
	for _, c := range f.Cameras() {
		if p := c.State().PID; p != nil {
			pids = append(pids, *p)
		}
	}
	if len(pids) != 3 {
		t.Fatalf("pids %v from %+v", pids, rs)
	}
	if _, err := os.Stat(f.tempDir); err != nil {
		t.Fatalf("temp dir missing while running: %v", err)
	}
	began := time.Now()
	stop()
	if d := time.Since(began); d > 2*time.Second {
		t.Errorf("Run took %v to return after cancel", d)
	}
	if _, err := os.Stat(f.tempDir); !os.IsNotExist(err) {
		t.Errorf("temp dir still exists: %v", err)
	}
	for _, p := range pids {
		if syscall.Kill(p, 0) == nil {
			t.Errorf("pid %d still alive", p)
		}
	}
}

func TestHealthCountsFailed(t *testing.T) {
	f := newTestFleet(t, "run", 100*time.Millisecond, 300*time.Millisecond, 1)
	mf := filepath.Join(t.TempDir(), "modes")
	if err := os.WriteFile(mf, []byte("exit:1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKEFF_MODE_FILE", mf)
	run(t, f)
	f.StartAll(t.Context())
	h := f.Health()
	if h.Cameras.Failed != 1 || h.Cameras.Running != 2 || h.Cameras.Stopped != 1 {
		t.Errorf("cameras: %+v", h.Cameras)
	}
	if h.Publishers.ActiveProcesses != 2 || h.Publishers.UnexpectedExits != 1 {
		t.Errorf("publishers: %+v", h.Publishers)
	}
}

// A camera waiting out SIGTERM (status stopping) still owns a process, and
// /health files it under "stopped" (documented on Health).
func TestHealthStoppingCountsAsStopped(t *testing.T) {
	f := newTestFleet(t, "ignore-term", 50*time.Millisecond, 400*time.Millisecond, 5)
	run(t, f)
	f.StartAll(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); f.StopAll(t.Context()) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		c, _ := f.Camera("CAM-1")
		if c.State().Status == "stopping" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never saw stopping")
		}
		time.Sleep(time.Millisecond)
	}
	h := f.Health()
	if h.Cameras.Running != 0 || h.Cameras.Starting != 0 || h.Cameras.Failed != 0 || h.Cameras.Stopped != 4 {
		t.Errorf("cameras while stopping: %+v", h.Cameras)
	}
	if h.Publishers.ActiveProcesses == 0 {
		t.Errorf("active_processes = 0 while a process is still alive")
	}
	<-done
}
