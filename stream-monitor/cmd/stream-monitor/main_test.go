package main

// Startup errors are tested in-process through run(). Everything involving
// signals runs the real binary, the way a user does: build it, start it with
// a temp config whose ffmpeg_path is the fake reader, talk HTTP to it, send
// it real signals.

import (
	"bufio"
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

	"factorywatch/stream-monitor/internal/testutil"
)

var (
	binOnce sync.Once
	binDir  string // removed by TestMain
	binPath string
	binErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		os.RemoveAll(binDir)
	}
	os.Exit(code)
}

// monitorBinary builds this package once per test process, with one warm-up
// run (macOS can take a second on the first exec of a new binary).
func monitorBinary(t *testing.T) string {
	t.Helper()
	binOnce.Do(func() {
		dir, err := os.MkdirTemp("", "stream-monitor-bin-")
		if err != nil {
			binErr = err
			return
		}
		binDir = dir
		out := filepath.Join(dir, "stream-monitor")
		if b, err := exec.Command("go", "build", "-o", out, ".").CombinedOutput(); err != nil {
			binErr = fmt.Errorf("go build: %v\n%s", err, b)
			return
		}
		_ = exec.Command(out, "-config", filepath.Join(dir, "missing.yaml")).Run()
		binPath = out
	})
	if binErr != nil {
		t.Fatal(binErr)
	}
	return binPath
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func writeConfig(t *testing.T, dir string, port int, ffmpeg string, stopWait float64, extra string) string {
	t.Helper()
	cfg := fmt.Sprintf(`monitor:
  api_host: 127.0.0.1
  api_port: %d
  ffmpeg_path: %s
  shutdown_timeout_seconds: %v
%scameras:
  - id: CAM-T1
    rtsp_url: rtsp://127.0.0.1:1/CAM-T1
`, port, strconv.Quote(ffmpeg), stopWait, extra)
	path := filepath.Join(dir, "monitor.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func noenv(string) string { return "" }

func TestBadFlagExit2(t *testing.T) {
	var stderr bytes.Buffer
	if code := run([]string{"-nope"}, noenv, &stderr); code != 2 {
		t.Fatalf("exit %d, want 2; stderr %q", code, stderr.String())
	}
	stderr.Reset()
	if code := run([]string{"-log-level", "loud"}, noenv, &stderr); code != 2 {
		t.Fatalf("bad -log-level: exit %d, want 2; stderr %q", code, stderr.String())
	}
}

func TestBadConfigExit1(t *testing.T) {
	dir := t.TempDir()
	path := writeConfig(t, dir, freePort(t), "/nonexistent/ffmpeg", 5, "sampling:\n  fps: 7\n")
	var stderr bytes.Buffer
	if code := run([]string{"-config", path}, noenv, &stderr); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	out := stderr.String()
	// Every problem is reported, one line each.
	for _, want := range []string{"config error:", "fps", "/nonexistent/ffmpeg"} {
		if !strings.Contains(out, want) {
			t.Errorf("stderr lacks %q:\n%s", want, out)
		}
	}
}

func TestPortInUseExit1(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	port := l.Addr().(*net.TCPAddr).Port
	path := writeConfig(t, t.TempDir(), port, testutil.FakeReader(t), 5, "")
	var stderr bytes.Buffer
	if code := run([]string{"-config", path}, noenv, &stderr); code != 1 {
		t.Fatalf("exit %d, want 1; stderr %q", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "cannot listen") {
		t.Fatalf("stderr %q should say it cannot listen", stderr.String())
	}
}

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

// monitor is one running stream-monitor process under test.
type monitor struct {
	t      *testing.T
	cmd    *exec.Cmd
	base   string
	log    string // FAKEREADER_LOG: one line per reader start
	stderr *syncBuffer
	exited chan struct{}
	err    error // valid after exited is closed
}

// startMonitor runs the binary with the fake reader in mode and waits for
// /health to answer.
func startMonitor(t *testing.T, mode string, stopWait float64) *monitor {
	t.Helper()
	bin := monitorBinary(t)
	fake := testutil.FakeReader(t)
	dir := t.TempDir()
	port := freePort(t)
	cfg := writeConfig(t, dir, port, fake, stopWait, "")
	m := &monitor{
		t: t, base: fmt.Sprintf("http://127.0.0.1:%d", port),
		log: filepath.Join(dir, "starts.log"), stderr: &syncBuffer{}, exited: make(chan struct{}),
	}
	m.cmd = exec.Command(bin, "-config", cfg)
	// Readers inherit the monitor's environment.
	m.cmd.Env = append(os.Environ(),
		"FAKEREADER_MODE="+mode, "FAKEREADER_MODE_FILE=", "FAKEREADER_MODE_DIR=",
		"FAKEREADER_LOG="+m.log, "FAKEREADER_INTERVAL_MS=100", "FACTORYWATCH_BACKEND_URL=")
	m.cmd.Stderr = m.stderr
	if err := m.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { m.err = m.cmd.Wait(); close(m.exited) }()
	t.Cleanup(func() {
		select {
		case <-m.exited:
		default:
			_ = m.cmd.Process.Kill()
			<-m.exited
		}
		for _, pid := range m.readerPIDs() { // never leave a fake behind
			_ = syscall.Kill(-pid, syscall.SIGKILL)
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
		if t.Failed() {
			t.Logf("monitor stderr:\n%s", m.stderr.String())
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		if resp, err := http.Get(m.base + "/health"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return m
			}
		}
		select {
		case <-m.exited:
			t.Fatalf("monitor exited before /health answered: %v", m.err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for /health")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// readerPIDs lists every reader the monitor started (from the fake's log).
// pgrep would also see readers of other packages' tests running in parallel.
func (m *monitor) readerPIDs() []int {
	f, err := os.Open(m.log)
	if err != nil {
		return nil
	}
	defer f.Close()
	var pids []int
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if fs := strings.Fields(sc.Text()); len(fs) >= 2 {
			if pid, err := strconv.Atoi(fs[1]); err == nil {
				pids = append(pids, pid)
			}
		}
	}
	return pids
}

func (m *monitor) cameras() []map[string]any {
	m.t.Helper()
	resp, err := http.Get(m.base + "/api/v1/cameras")
	if err != nil {
		m.t.Fatal(err)
	}
	defer resp.Body.Close()
	var list []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		m.t.Fatal(err)
	}
	return list
}

func (m *monitor) waitHealthy(timeout time.Duration) {
	m.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		list := m.cameras()
		if len(list) == 1 && list[0]["health_state"] == "HEALTHY" {
			return
		}
		if time.Now().After(deadline) {
			m.t.Fatalf("not HEALTHY within %v: %v", timeout, list)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (m *monitor) signal(sig syscall.Signal) {
	m.t.Helper()
	if err := m.cmd.Process.Signal(sig); err != nil {
		m.t.Fatal(err)
	}
}

// waitExit waits for the process and returns its exit code.
func (m *monitor) waitExit(timeout time.Duration) int {
	m.t.Helper()
	select {
	case <-m.exited:
	case <-time.After(timeout):
		m.t.Fatalf("monitor did not exit within %v", timeout)
	}
	var ee *exec.ExitError
	if errors.As(m.err, &ee) {
		return ee.ExitCode()
	}
	if m.err != nil {
		m.t.Fatal(m.err)
	}
	return 0
}

func (m *monitor) requireReadersGone() {
	m.t.Helper()
	pids := m.readerPIDs()
	if len(pids) == 0 {
		m.t.Fatal("no reader was ever started")
	}
	for _, pid := range pids {
		if !errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			m.t.Errorf("reader %d still exists", pid)
		}
	}
}

func TestServesStatus(t *testing.T) {
	m := startMonitor(t, "changing", 5)
	list := m.cameras()
	if len(list) != 1 || list[0]["camera_id"] != "CAM-T1" {
		t.Fatalf("cameras %v", list)
	}
	m.waitHealthy(3 * time.Second)
	if !strings.Contains(m.stderr.String(), "log only") {
		t.Errorf("startup line should say events are log only:\n%s", m.stderr.String())
	}
}

// Review Focus 2: Ctrl-C leaves no reader process.
func TestShutdownLeavesNoReader(t *testing.T) {
	m := startMonitor(t, "changing", 5)
	m.waitHealthy(3 * time.Second)
	m.signal(syscall.SIGINT)
	if code := m.waitExit(3 * time.Second); code != 0 {
		t.Fatalf("exit %d, want 0", code)
	}
	m.requireReadersGone()
}

func TestSecondSignalForceKills(t *testing.T) {
	m := startMonitor(t, "ignore-term", 10)
	m.waitHealthy(3 * time.Second)
	m.signal(syscall.SIGINT)
	time.Sleep(200 * time.Millisecond) // the reader ignores SIGTERM; shutdown waits up to 10 s
	m.signal(syscall.SIGINT)
	if code := m.waitExit(2 * time.Second); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	m.requireReadersGone()
}

func TestEventsLoggedWithoutBackend(t *testing.T) {
	m := startMonitor(t, "changing", 5)
	m.waitHealthy(3 * time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(m.stderr.String(), "CAMERA_HEALTHY") {
		if time.Now().After(deadline) {
			t.Fatalf("no CAMERA_HEALTHY event line in stderr:\n%s", m.stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
