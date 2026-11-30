package main

// These tests drive the real simulator binary from the outside, the way a
// user does: build it, run it with a temp config pointing at the fake FFmpeg,
// talk HTTP to it, and send it real signals. In-process tests could not
// check signal handling or exit codes.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"factorywatch/simulator/internal/testutil"
)

var (
	simOnce sync.Once
	simDir  string // holds the built binary; removed by TestMain
	simPath string
	simErr  error
)

// TestMain will remove the shared binary dir after all tests.
// Using os.MkdirTemp, not t.TempDir to outlives any all tests.
func TestMain(m *testing.M) {
	code := m.Run()
	if simDir != "" {
		os.RemoveAll(simDir)
	}
	os.Exit(code)
}

// simulatorBinary builds this package once per test process. The binary is
// warmed up with one run (bad config path, exits 1) because on macOS the
// first exec of a freshly written executable can take a second or more,
// which would otherwise land inside a timed test.
func simulatorBinary(t *testing.T) string {
	t.Helper()
	simOnce.Do(func() {
		dir, err := os.MkdirTemp("", "simulator-bin-")
		if err != nil {
			simErr = err
			return
		}
		simDir = dir
		out := filepath.Join(dir, "simulator")
		if b, err := exec.Command("go", "build", "-o", out, ".").CombinedOutput(); err != nil {
			simErr = fmt.Errorf("go build: %v\n%s", err, b)
			return
		}
		_ = exec.Command(out, "-config", filepath.Join(dir, "missing.yaml")).Run()
		simPath = out
	})
	if simErr != nil {
		t.Fatal(simErr)
	}
	return simPath
}

// freePort asks the kernel for an unused port. Another process could take
// it before the simulator binds it; for a local test run that is rare enough.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

type simConfig struct {
	apiPort  int
	rtspPort int
	grace    float64 // startup_grace_seconds
	stopWait float64 // shutdown_timeout_seconds
}

// writeConfig writes a 3-camera config into dir, with placeholder video
// files (the fake ffprobe reports them as 12.5 s of H.264).
func writeConfig(t *testing.T, dir, ff string, sc simConfig) string {
	t.Helper()
	var cams strings.Builder
	for i := 1; i <= 3; i++ {
		video := filepath.Join(dir, fmt.Sprintf("reel-%d.mp4", i))
		if err := os.WriteFile(video, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&cams, `
  - id: CAM-T%d
    factory_id: F1
    workstation_id: WS-%d
    video_path: %s
    rtsp_path: CAM-T%d
`, i, i, strconv.Quote(video), i)
	}
	cfg := fmt.Sprintf(`mediamtx:
  host: localhost
  rtsp_port: %d
  transport: tcp
simulator:
  api_host: 127.0.0.1
  api_port: %d
  startup_concurrency: 5
  shutdown_timeout_seconds: %v
  startup_grace_seconds: %v
  ffmpeg_path: %s
  ffprobe_path: %s
restart_policy:
  enabled: false
  max_retries: 3
  initial_backoff_seconds: 1
  max_backoff_seconds: 2
  reset_after_running_seconds: 30
cameras:%s`, sc.rtspPort, sc.apiPort, sc.stopWait, sc.grace, strconv.Quote(ff), strconv.Quote(ff), cams.String())
	path := filepath.Join(dir, "cameras.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// sim is one running simulator process under test.
type sim struct {
	t      *testing.T
	cmd    *exec.Cmd
	base   string // http://127.0.0.1:<port>
	fflog  string // FAKEFF_LOG path
	ff     string // fake binary path
	dir    string
	stderr *syncBuffer
	exited chan struct{} // closed when cmd.Wait returns
	err    error         // cmd.Wait result, valid after exited is closed
}

// syncBuffer is a bytes.Buffer safe for the exec copier goroutine to write
// while the test reads it.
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

// startSim runs the simulator with mode as the fake's FAKEFF_MODE and waits
// for /health to answer.
func startSim(t *testing.T, mode string, grace, stopWait float64) *sim {
	t.Helper()
	bin := simulatorBinary(t)
	ff := testutil.FakeFF(t)
	dir := t.TempDir()
	port := freePort(t)
	cfgPath := writeConfig(t, dir, ff, simConfig{apiPort: port, rtspPort: 18554, grace: grace, stopWait: stopWait})

	s := &sim{
		t: t, base: fmt.Sprintf("http://127.0.0.1:%d", port),
		fflog: filepath.Join(dir, "fakeff.log"), ff: ff, dir: dir,
		stderr: &syncBuffer{}, exited: make(chan struct{}),
	}
	s.cmd = exec.Command(bin, "-config", cfgPath)
	// Children inherit the simulator's environment, so the fake publishers
	// see FAKEFF_MODE / FAKEFF_LOG.
	s.cmd.Env = append(os.Environ(), "FAKEFF_MODE="+mode, "FAKEFF_LOG="+s.fflog)
	s.cmd.Stderr = s.stderr
	if err := s.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { s.err = s.cmd.Wait(); close(s.exited) }()

	// Cleanup order is LIFO: this runs before t.TempDir removal.
	t.Cleanup(func() {
		select {
		case <-s.exited:
		default:
			_ = s.cmd.Process.Kill()
			<-s.exited
		}
		killStrayFakes(dir, ff)
		if t.Failed() {
			t.Logf("simulator stderr:\n%s", s.stderr.String())
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(s.base + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return s
			}
		}
		select {
		case <-s.exited:
			t.Fatalf("simulator exited before /health answered: %v", s.err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for /health")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (s *sim) post(path string) {
	s.t.Helper()
	resp, err := http.Post(s.base+path, "application/json", nil)
	if err != nil {
		s.t.Fatalf("POST %s: %v", path, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		s.t.Fatalf("POST %s: status %d", path, resp.StatusCode)
	}
}

// cameraPIDs returns the PIDs the API reports for live publishers.
func (s *sim) cameraPIDs() []int {
	s.t.Helper()
	resp, err := http.Get(s.base + "/api/v1/cameras")
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	var states []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		PID    *int   `json:"pid"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&states); err != nil {
		s.t.Fatal(err)
	}
	var pids []int
	for _, st := range states {
		if st.PID != nil {
			pids = append(pids, *st.PID)
		}
	}
	return pids
}

// loggedPIDs returns every PID the fake wrote to FAKEFF_LOG
// ("<unix-ms> <pid> <args>"), i.e. every publisher ever started.
func (s *sim) loggedPIDs() []int {
	s.t.Helper()
	data, err := os.ReadFile(s.fflog)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		s.t.Fatal(err)
	}
	var pids []int
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		if pid, err := strconv.Atoi(f[1]); err == nil {
			pids = append(pids, pid)
		}
	}
	return pids
}

func (s *sim) signal(sig syscall.Signal) {
	s.t.Helper()
	if err := s.cmd.Process.Signal(sig); err != nil {
		s.t.Fatalf("send %v: %v", sig, err)
	}
}

// waitExit waits up to d for the simulator to exit and returns its code.
func (s *sim) waitExit(d time.Duration) int {
	s.t.Helper()
	select {
	case <-s.exited:
	case <-time.After(d):
		s.t.Fatalf("simulator did not exit within %v", d)
	}
	var ee *exec.ExitError
	switch {
	case s.err == nil:
		return 0
	case errors.As(s.err, &ee):
		return ee.ExitCode()
	default:
		s.t.Fatalf("wait: %v", s.err)
		return -1
	}
}

// assertGone checks that no process with these PIDs is left. A killed child
// can linger briefly as a zombie until launchd reaps it after its parent
// exits, so poll for a short while.
func assertGone(t *testing.T, pids []int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for _, pid := range pids {
		for syscall.Kill(pid, 0) == nil { // nil = the process still exists
			if time.Now().After(deadline) {
				t.Errorf("pid %d still exists", pid)
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// killStrayFakes SIGKILLs any fake still running whose command line mentions
// dir, so a failing test leaves no orphans (publishers are in their own
// process groups and outlive the simulator). Matching on the command line
// rather than remembered PIDs never hits a reused PID.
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

func TestBadConfigExits1(t *testing.T) {
	bin := simulatorBinary(t)
	ff := testutil.FakeFF(t)
	dir := t.TempDir()
	// Two problems: an out-of-range RTSP port and a missing video file.
	cfg := fmt.Sprintf(`mediamtx:
  rtsp_port: 70000
simulator:
  ffmpeg_path: %s
  ffprobe_path: %s
cameras:
  - id: CAM-X
    factory_id: F1
    workstation_id: WS-1
    video_path: no-such-reel.mp4
    rtsp_path: CAM-X
`, strconv.Quote(ff), strconv.Quote(ff))
	path := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd := exec.Command(bin, "-config", path)
	cmd.Stderr = &stderr
	err := cmd.Run()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 1 {
		t.Fatalf("want exit 1, got %v\nstderr:\n%s", err, stderr.String())
	}
	for _, want := range []string{"rtsp_port", "no-such-reel.mp4"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr does not mention %q:\n%s", want, stderr.String())
		}
	}
}

func TestSigintStopsEverything(t *testing.T) {
	s := startSim(t, "run", 0.2, 2)
	s.post("/api/v1/fleet/start")
	pids := s.cameraPIDs()
	if len(pids) != 3 {
		t.Fatalf("want 3 publisher pids, got %v", pids)
	}
	s.signal(syscall.SIGINT)
	if code := s.waitExit(5 * time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
	assertGone(t, pids)
}

// Review Focus 3: Ctrl-C while cameras are still starting.
func TestSigintWhileStarting(t *testing.T) {
	s := startSim(t, "run", 2, 2)
	go func() {
		// The response may never come (the server shuts down); ignore it.
		resp, err := http.Post(s.base+"/api/v1/fleet/start", "application/json", nil)
		if err == nil {
			resp.Body.Close()
		}
	}()
	time.Sleep(300 * time.Millisecond) // publishers launched, still in the 2 s grace
	s.signal(syscall.SIGINT)
	if code := s.waitExit(5 * time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
	pids := s.loggedPIDs()
	if len(pids) == 0 {
		t.Fatal("no publisher was started; the test did not exercise the starting state")
	}
	assertGone(t, pids)
}

func TestSecondSigintForcesExit(t *testing.T) {
	// ignore-term publishers keep StopAll busy for the full 10 s timeout,
	// so only the second signal can end the run quickly.
	s := startSim(t, "ignore-term", 0.2, 10)
	s.post("/api/v1/fleet/start")
	pids := s.cameraPIDs()
	if len(pids) != 3 {
		t.Fatalf("want 3 publisher pids, got %v", pids)
	}
	s.signal(syscall.SIGINT)
	time.Sleep(300 * time.Millisecond)
	s.signal(syscall.SIGINT)
	if code := s.waitExit(2 * time.Second); code != 1 {
		t.Fatalf("exit code %d, want 1", code)
	}
	assertGone(t, pids)
}

// A client connection that never sends a request (HTTP clients open spare
// ones) must not hold up shutdown: plain http.Server.Shutdown waits 5 s for
// such StateNew connections.
func TestSigintWithSilentConnection(t *testing.T) {
	s := startSim(t, "run", 0.2, 2)
	conn, err := net.Dial("tcp", strings.TrimPrefix(s.base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	time.Sleep(100 * time.Millisecond) // let the server accept it
	s.signal(syscall.SIGINT)
	if code := s.waitExit(2 * time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
}
