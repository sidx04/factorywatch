package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/log"

	"factorywatch/stream-monitor/internal/events"
	"factorywatch/stream-monitor/internal/health"
	"factorywatch/stream-monitor/internal/state"
)

// The real types main wires in must satisfy the interfaces.
var (
	_ Source      = (*state.Monitor)(nil)
	_ StatsSource = (*events.Sender)(nil)
)

type fakeSource struct{ snaps []state.Snapshot }

func (f fakeSource) Snapshots() []state.Snapshot { return f.snaps }

func (f fakeSource) Get(id string) (state.Snapshot, bool) {
	for _, s := range f.snaps {
		if s.CameraID == id {
			return s, true
		}
	}
	return state.Snapshot{}, false
}

// ByState lists only states that have cameras: the API itself must add the
// zeros, whatever the source does.
func (f fakeSource) ByState() map[health.State]int {
	m := map[health.State]int{}
	for _, s := range f.snaps {
		m[s.HealthState]++
	}
	return m
}

type fakeStats struct{ s events.Stats }

func (f fakeStats) Stats() events.Stats { return f.s }

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	lf := time.Date(2026, 11, 30, 10, 30, 0, 512_000_000, time.UTC)
	src := fakeSource{snaps: []state.Snapshot{
		{CameraID: "CAM-001", RTSPURL: "rtsp://localhost:8554/CAM-001", HealthState: health.Healthy,
			PreviousState: health.Recovering, Reason: "3 consecutive changed frames",
			Since: lf, LastFrameAt: &lf, ObservedFPS: 2, Connected: true, ReaderPID: 4242},
		{CameraID: "CAM-002", RTSPURL: "rtsp://localhost:8554/CAM-002", HealthState: health.Frozen,
			PreviousState: health.Healthy, Reason: "image unchanged for 5s", Since: lf, LastFrameAt: &lf},
	}}
	stats := fakeStats{events.Stats{Sent: 7, Pending: 1, Dropped: 2, Rejected: 3, BackendURLSet: true}}
	srv := httptest.NewServer(NewHandler(src, stats, log.New(io.Discard)))
	t.Cleanup(srv.Close)
	return srv
}

// call does one request and decodes the JSON body.
func call(t *testing.T, srv *httptest.Server, method, path string) (*http.Response, any) {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("%s %s: Content-Type %q, want application/json", method, path, ct)
	}
	var v any
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		t.Fatalf("%s %s: body is not JSON: %v", method, path, err)
	}
	return resp, v
}

func wantError(t *testing.T, srv *httptest.Server, method, path string, code int) *http.Response {
	t.Helper()
	resp, v := call(t, srv, method, path)
	if resp.StatusCode != code {
		t.Fatalf("%s %s: status %d, want %d (%v)", method, path, resp.StatusCode, code, v)
	}
	m, _ := v.(map[string]any)
	if msg, _ := m["error"].(string); msg == "" || len(m) != 1 {
		t.Fatalf("%s %s: body %v, want {\"error\": \"...\"}", method, path, v)
	}
	return resp
}

var snapshotKeys = []string{"camera_id", "rtsp_url", "health_state", "previous_state", "reason", "since",
	"last_frame_at", "observed_fps", "connected", "reader_pid", "consecutive_failures",
	"reconnect_attempts", "frames_dropped", "last_error"}

func TestListCameras(t *testing.T) {
	srv := newServer(t)
	resp, v := call(t, srv, "GET", "/api/v1/cameras")
	list, ok := v.([]any)
	if resp.StatusCode != 200 || !ok || len(list) != 2 {
		t.Fatalf("status %d body %v", resp.StatusCode, v)
	}
	for i, want := range []string{"CAM-001", "CAM-002"} {
		m := list[i].(map[string]any)
		if m["camera_id"] != want {
			t.Errorf("item %d camera_id %v, want %s", i, m["camera_id"], want)
		}
		if len(m) != len(snapshotKeys) {
			t.Errorf("item %d has %d keys, want %d: %v", i, len(m), len(snapshotKeys), m)
		}
		for _, k := range snapshotKeys {
			if _, ok := m[k]; !ok {
				t.Errorf("item %d lacks %q", i, k)
			}
		}
	}
}

func TestGetCamera(t *testing.T) {
	srv := newServer(t)
	resp, v := call(t, srv, "GET", "/api/v1/cameras/CAM-002")
	m, _ := v.(map[string]any)
	if resp.StatusCode != 200 || m["camera_id"] != "CAM-002" || m["health_state"] != "FROZEN" ||
		m["last_frame_at"] != "2026-11-30T10:30:00.512Z" {
		t.Fatalf("status %d body %v", resp.StatusCode, v)
	}
}

func TestGetUnknownCamera(t *testing.T) {
	srv := newServer(t)
	wantError(t, srv, "GET", "/api/v1/cameras/CAM-999", 404)
}

func TestWrongMethod405(t *testing.T) {
	srv := newServer(t)
	for _, path := range []string{"/api/v1/cameras", "/api/v1/cameras/CAM-001", "/health"} {
		resp := wantError(t, srv, "POST", path, 405)
		if allow := resp.Header.Get("Allow"); allow != "GET, HEAD" {
			t.Errorf("POST %s: Allow %q, want \"GET, HEAD\"", path, allow)
		}
	}
}

func TestUnknownPath404(t *testing.T) {
	srv := newServer(t)
	wantError(t, srv, "GET", "/api/v1/nope", 404)
	wantError(t, srv, "GET", "/", 404)
}

func TestHealth(t *testing.T) {
	srv := newServer(t)
	resp, v := call(t, srv, "GET", "/health")
	m, _ := v.(map[string]any)
	if resp.StatusCode != 200 || m["status"] != "ok" || m["cameras"] != float64(2) {
		t.Fatalf("status %d body %v", resp.StatusCode, v)
	}
	by, _ := m["by_state"].(map[string]any)
	if len(by) != 6 {
		t.Fatalf("by_state %v, want all six states", by)
	}
	for _, s := range health.AllStates {
		if _, ok := by[string(s)]; !ok {
			t.Errorf("by_state lacks %s", s)
		}
	}
	if by["HEALTHY"] != float64(1) || by["FROZEN"] != float64(1) || by["STALE"] != float64(0) {
		t.Fatalf("by_state %v", by)
	}
	ev, _ := m["events"].(map[string]any)
	want := map[string]any{"sent": float64(7), "pending": float64(1), "dropped": float64(2),
		"rejected": float64(3), "backend_url_set": true}
	if len(ev) != len(want) {
		t.Fatalf("events %v, want %v", ev, want)
	}
	for k, w := range want {
		if ev[k] != w {
			t.Errorf("events.%s = %v, want %v", k, ev[k], w)
		}
	}
}

func TestRequestsLoggedAtDebug(t *testing.T) {
	var buf strings.Builder
	logger := log.New(&buf)
	logger.SetLevel(log.InfoLevel)
	src := fakeSource{}
	srv := httptest.NewServer(NewHandler(src, fakeStats{}, logger))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if buf.Len() != 0 {
		t.Fatalf("request logged at Info: %q (dashboards poll; keep it at Debug)", buf.String())
	}
}
