package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/config"
	"factorywatch/simulator/internal/fleet"
	"factorywatch/simulator/internal/testutil"
)

// newServer builds a real fleet (3 enabled cameras CAM-1..3) on the fake
// FFmpeg in the given mode, runs its loops, and serves the API on httptest.
func newServer(t *testing.T, mode string) *httptest.Server {
	t.Helper()
	return newServerWith(t, mode, nil, nil)
}

// newServerWith is newServer with a config tweak (applied before the fleet is
// built; may be nil) and the API's logger (nil discards).
func newServerWith(t *testing.T, mode string, mut func(*config.Config), apiLog *log.Logger) *httptest.Server {
	t.Helper()
	if apiLog == nil {
		apiLog = log.New(io.Discard)
	}
	ff := testutil.FakeFF(t)
	dir := t.TempDir()
	t.Setenv("FAKEFF_MODE", mode)
	t.Setenv("FAKEFF_MODE_FILE", "")
	t.Setenv("FAKEFF_LOG", filepath.Join(dir, "fakeff.log"))
	t.Cleanup(func() { killStrays(dir, ff) }) // safety net only

	cfg := &config.Config{
		MediaMTX: config.MediaMTX{Host: "localhost", RTSPPort: 8554, Transport: "tcp"},
		Simulator: config.Simulator{
			StartupConcurrency: 5, FFmpegPath: ff,
			ShutdownTimeoutSeconds: 0.3, StartupGraceSeconds: 0.05,
		},
	}
	for i := 1; i <= 3; i++ {
		id := "CAM-" + strconv.Itoa(i)
		cfg.Cameras = append(cfg.Cameras, config.Camera{
			ID: id, FactoryID: "F", WorkstationID: "W",
			VideoPath: filepath.Join(dir, "reel "+id+".mp4"), RTSPPath: id,
			Loop: true, Enabled: true, DurationSeconds: 100,
		})
	}
	if mut != nil {
		mut(cfg)
	}
	f, err := fleet.New(cfg, log.New(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.Run(ctx) }()
	srv := httptest.NewServer(NewHandler(f, time.Now(), apiLog))
	t.Cleanup(func() {
		srv.Close()
		cancel() // each camera loop stops its own process on the way out
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("fleet Run did not return")
		}
	})
	return srv
}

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

// call performs a request and decodes the JSON body into a generic value.
func call(t *testing.T, srv *httptest.Server, method, path, body string) (int, any) {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("%s %s: Content-Type %q", method, path, ct)
	}
	raw, _ := io.ReadAll(resp.Body)
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("%s %s: body not JSON: %q", method, path, raw)
	}
	return resp.StatusCode, v
}

func obj(t *testing.T, v any) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("not an object: %v", v)
	}
	return m
}

func wantStatus(t *testing.T, srv *httptest.Server, method, path, body string, code int) map[string]any {
	t.Helper()
	got, v := call(t, srv, method, path, body)
	if got != code {
		t.Fatalf("%s %s %q: status %d, want %d (%v)", method, path, body, got, code, v)
	}
	return obj(t, v)
}

func wantError(t *testing.T, srv *httptest.Server, method, path, body string, code int) {
	t.Helper()
	m := wantStatus(t, srv, method, path, body, code)
	if s, _ := m["error"].(string); s == "" {
		t.Errorf("%s %s: no error message in %v", method, path, m)
	}
}

const cam = "/api/v1/cameras/CAM-1"

func TestListAndGet(t *testing.T) {
	srv := newServer(t, "run")
	code, v := call(t, srv, "GET", "/api/v1/cameras", "")
	list, ok := v.([]any)
	if code != 200 || !ok || len(list) != 3 {
		t.Fatalf("list: %d %v", code, v)
	}
	for i, want := range []string{"CAM-1", "CAM-2", "CAM-3"} {
		if id := obj(t, list[i])["id"]; id != want {
			t.Errorf("list[%d] id %v, want %s", i, id, want)
		}
	}
	if m := wantStatus(t, srv, "GET", cam, "", 200); m["id"] != "CAM-1" || m["status"] != "stopped" {
		t.Errorf("get: %v", m)
	}
	wantError(t, srv, "GET", "/api/v1/cameras/CAM-X", "", 404)
}

func TestStartStopRestart(t *testing.T) {
	srv := newServer(t, "run")
	if m := wantStatus(t, srv, "POST", cam+"/start", "", 200); m["status"] != "running" {
		t.Errorf("start: %v", m)
	}
	wantError(t, srv, "POST", cam+"/start", "", 409)
	if m := wantStatus(t, srv, "POST", cam+"/stop", "", 200); m["status"] != "stopped" {
		t.Errorf("stop: %v", m)
	}
	wantStatus(t, srv, "POST", cam+"/stop", "", 200)
	wantStatus(t, srv, "POST", cam+"/restart", "", 200)
	for _, op := range []string{"start", "stop", "restart"} {
		wantError(t, srv, "POST", "/api/v1/cameras/CAM-X/"+op, "", 404)
	}
}

func TestStartFailedReturns200(t *testing.T) {
	srv := newServer(t, "exit:1")
	m := wantStatus(t, srv, "POST", cam+"/start", "", 200)
	if m["status"] != "failed" || m["last_exit_code"] != float64(1) {
		t.Errorf("state: %v", m)
	}
}

func TestFleet(t *testing.T) {
	srv := newServer(t, "run")
	m := wantStatus(t, srv, "POST", "/api/v1/fleet/start", "", 200)
	if m["ok"] != true || len(m["results"].([]any)) != 3 {
		t.Errorf("fleet start: %v", m)
	}
	m = wantStatus(t, srv, "POST", "/api/v1/fleet/stop", "", 200)
	if m["ok"] != true {
		t.Errorf("fleet stop: %v", m)
	}
}

func TestFleetStartFailureNotOK(t *testing.T) {
	srv := newServer(t, "exit:1")
	m := wantStatus(t, srv, "POST", "/api/v1/fleet/start", "", 200)
	if m["ok"] != false {
		t.Errorf("fleet start with failures: %v", m)
	}
	wantStatus(t, srv, "POST", "/api/v1/fleet/stop", "", 200)
}

func TestFailures(t *testing.T) {
	srv := newServer(t, "run")
	fp := cam + "/failures"
	for _, body := range []string{
		`{"type":"nope"}`, `{"type":"timed_interruption"}`,
		`{"type":"publisher_crash","extra":1}`, `not json`, ``,
		`{"type":"publisher_crash"} {"type":"publisher_crash"}`,
		`{"type":"publisher_crash"} junk`,
		`{"type":"publisher_crash","path":"/etc/passwd"}`,
	} {
		wantError(t, srv, "POST", fp, body, 422)
	}
	wantError(t, srv, "POST", fp, `{"type":"publisher_crash"}`, 409) // stopped camera
	wantError(t, srv, "POST", "/api/v1/cameras/CAM-X/failures", `{"type":"restart"}`, 404)

	wantStatus(t, srv, "POST", cam+"/start", "", 200)
	m := wantStatus(t, srv, "POST", fp, `{"type":"publisher_disconnect"}`, 200)
	if af := obj(t, m["active_failure"]); af["type"] != "publisher_disconnect" {
		t.Errorf("active_failure: %v", af)
	}
	m = wantStatus(t, srv, "DELETE", fp, "", 200)
	if m["status"] != "running" {
		t.Errorf("after clear: %v", m)
	}
	wantError(t, srv, "DELETE", fp, "", 409)
}

func TestHealth(t *testing.T) {
	srv := newServer(t, "run")
	m := wantStatus(t, srv, "GET", "/health", "", 200)
	if m["status"] != "ok" {
		t.Errorf("status: %v", m)
	}
	if _, ok := m["uptime_seconds"].(float64); !ok {
		t.Errorf("uptime_seconds: %v", m)
	}
	if c := obj(t, m["cameras"]); c["configured"] != float64(3) {
		t.Errorf("cameras: %v", c)
	}
	obj(t, m["publishers"])
	obj(t, m["fleet"])
}

func TestUnknownRouteJSON(t *testing.T) {
	srv := newServer(t, "run")
	wantError(t, srv, "GET", "/nope", "", 404)
}

func TestWrongMethod405(t *testing.T) {
	srv := newServer(t, "run")
	for _, c := range []struct{ method, path, allow string }{
		{"POST", "/api/v1/cameras", "GET"},
		{"GET", cam + "/start", "POST"},
		{"PUT", cam + "/failures", "POST"},
		{"POST", "/health", "GET"},
	} {
		req, _ := http.NewRequest(c.method, srv.URL+c.path, nil)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var m map[string]any
		if resp.StatusCode != 405 || !strings.Contains(resp.Header.Get("Allow"), c.allow) ||
			resp.Header.Get("Content-Type") != "application/json" ||
			json.Unmarshal(raw, &m) != nil || m["error"] == nil {
			t.Errorf("%s %s: status %d Allow %q CT %q body %q", c.method, c.path,
				resp.StatusCode, resp.Header.Get("Allow"), resp.Header.Get("Content-Type"), raw)
		}
	}
}

// cancelledPOST sends a POST whose client context is cancelled after
// `after`, i.e. the client hangs up mid-request (like Ctrl-C on curl).
func cancelledPOST(t *testing.T, srv *httptest.Server, path string, after time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), after)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := srv.Client().Do(req); err == nil {
		resp.Body.Close()
		t.Fatalf("POST %s finished before the client hung up", path)
	}
}

// slowStart makes each start take ~200 ms (startup grace) one at a time, so a
// 3-camera fleet start lasts ~600 ms.
func slowStart(c *config.Config) {
	c.Simulator.StartupConcurrency = 1
	c.Simulator.StartupGraceSeconds = 0.2
}

func TestFleetStartSurvivesClientHangup(t *testing.T) {
	srv := newServerWith(t, "run", slowStart, nil)
	cancelledPOST(t, srv, "/api/v1/fleet/start", 100*time.Millisecond)

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, v := call(t, srv, "GET", "/api/v1/cameras", "")
		running := 0
		for _, c := range v.([]any) {
			if obj(t, c)["status"] == "running" {
				running++
			}
		}
		if running == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/3 cameras running after the client hung up: %v", running, v)
		}
		time.Sleep(50 * time.Millisecond)
	}
	data, err := os.ReadFile(os.Getenv("FAKEFF_LOG"))
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(data), "\n"); n != 3 {
		t.Errorf("%d fake starts logged, want 3:\n%s", n, data)
	}
}

// syncBuffer is a bytes.Buffer safe for the server goroutines to write while
// the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestClientHangupNotLoggedAsError(t *testing.T) {
	var logs syncBuffer
	srv := newServerWith(t, "run", slowStart, log.NewWithOptions(&logs, log.Options{Formatter: log.LogfmtFormatter}))
	cancelledPOST(t, srv, cam+"/start", 100*time.Millisecond)

	// logRequests writes its "request" line after the handler returns.
	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(logs.String(), "msg=request") {
		if time.Now().After(deadline) {
			t.Fatalf("no request line logged:\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if out := logs.String(); strings.Contains(out, "level=error") {
		t.Errorf("client hang-up logged at ERROR:\n%s", out)
	}
}
