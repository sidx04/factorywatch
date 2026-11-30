package config

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writeCfg(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "monitor.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func noEnv(string) string { return "" }

func okLookPath(string) (string, error) { return "/usr/bin/ffmpeg", nil }

const oneCamera = `
cameras:
  - id: CAM-001
    rtsp_url: rtsp://localhost:8554/CAM-001
`

func TestLoadDefaults(t *testing.T) {
	c, err := Load(writeCfg(t, oneCamera), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	want := Defaults()
	want.Cameras = []Camera{{ID: "CAM-001", RTSPURL: "rtsp://localhost:8554/CAM-001"}}
	if !reflect.DeepEqual(*c, want) {
		t.Fatalf("got %+v\nwant %+v", *c, want)
	}
	// Spot-check the design values so Defaults() itself is pinned.
	checks := []struct {
		name      string
		got, want any
	}{
		{"api_host", c.Monitor.APIHost, "127.0.0.1"},
		{"api_port", c.Monitor.APIPort, 8001},
		{"ffmpeg_path", c.Monitor.FFmpegPath, "ffmpeg"},
		{"shutdown_timeout_seconds", c.Monitor.ShutdownTimeoutSeconds, 5.0},
		{"fps", c.Sampling.FPS, 2},
		{"width", c.Sampling.Width, 32},
		{"height", c.Sampling.Height, 18},
		{"freshness", c.Health.FreshnessTimeoutSeconds, 5.0},
		{"grace", c.Health.DisconnectGraceSeconds, 2.5},
		{"frozen_window", c.Health.FrozenWindowSeconds, 5.0},
		{"frozen_threshold", c.Health.FrozenThreshold, 0.05},
		{"recovery_samples", c.Health.RecoverySamples, 3},
		{"fast_retry", c.Reconnect.FastRetrySeconds, 0.25},
		{"backoff", c.Reconnect.BackoffSeconds, []float64{1, 2, 4, 8}},
		{"jitter", c.Reconnect.JitterFraction, 0.2},
		{"backend_url", c.Events.BackendURL, ""},
		{"buffer_size", c.Events.BufferSize, 256},
		{"request_timeout", c.Events.RequestTimeoutSeconds, 2.0},
		{"retry_backoff", c.Events.RetryBackoffSeconds, []float64{0.5, 1, 2, 4, 5}},
	}
	for _, ck := range checks {
		if !reflect.DeepEqual(ck.got, ck.want) {
			t.Errorf("%s = %v, want %v", ck.name, ck.got, ck.want)
		}
	}
}

func TestLoadOverridesOnlyGivenKeys(t *testing.T) {
	c, err := Load(writeCfg(t, "health:\n  frozen_window_seconds: 10\n"+oneCamera), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if c.Health.FrozenWindowSeconds != 10 || c.Health.DisconnectGraceSeconds != 2.5 {
		t.Fatalf("health = %+v", c.Health)
	}
}

func TestLoadRejectsUnknownKey(t *testing.T) {
	_, err := Load(writeCfg(t, "health:\n  frozen_windw_seconds: 5\n"+oneCamera), noEnv)
	if err == nil || !strings.Contains(err.Error(), "frozen_windw_seconds") {
		t.Fatalf("err = %v, want unknown key error", err)
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "nope.yaml"), noEnv)
	if err == nil {
		t.Fatal("want error")
	}
}

func TestEnvOverridesBackendURL(t *testing.T) {
	p := writeCfg(t, "events:\n  backend_url: http://file:1\n"+oneCamera)
	env := func(k string) string {
		if k == "FACTORYWATCH_BACKEND_URL" {
			return "http://127.0.0.1:9000"
		}
		return ""
	}
	c, err := Load(p, env)
	if err != nil {
		t.Fatal(err)
	}
	if c.Events.BackendURL != "http://127.0.0.1:9000" {
		t.Fatalf("backend_url = %q", c.Events.BackendURL)
	}
	c, err = Load(p, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if c.Events.BackendURL != "http://file:1" {
		t.Fatalf("empty env must keep file value, got %q", c.Events.BackendURL)
	}
}

func validCfg() *StreamMonitorConfig {
	c := Defaults()
	c.Cameras = []Camera{
		{ID: "CAM-001", RTSPURL: "rtsp://localhost:8554/CAM-001"},
		{ID: "CAM-002", RTSPURL: "rtsp://localhost:8554/CAM-002"},
	}
	return &c
}

func TestValidateAcceptsDefaults(t *testing.T) {
	if err := validCfg().Validate(okLookPath); err != nil {
		t.Fatal(err)
	}
}

func TestValidateReportsAllProblems(t *testing.T) {
	c := validCfg()
	c.Cameras = append(c.Cameras,
		Camera{ID: "CAM-001", RTSPURL: "rtsp://localhost:8554/CAM-009"}, // duplicate id
		Camera{ID: "CAM-003", RTSPURL: "rtsp://localhost:8554/CAM-002"}, // duplicate url
		Camera{ID: "CAM-004", RTSPURL: "http://localhost/CAM-004"},      // not rtsp
		Camera{ID: "", RTSPURL: "rtsp://localhost:8554/CAM-005"},        // empty id
	)
	c.Sampling.FPS = 3
	c.Sampling.Width = 0
	c.Health.FrozenThreshold = 0
	c.Health.RecoverySamples = 0
	c.Health.FreshnessTimeoutSeconds = 0
	c.Reconnect.FastRetrySeconds = 3 // >= grace 2.5
	c.Reconnect.BackoffSeconds = []float64{0}
	c.Reconnect.JitterFraction = 1.5
	c.Events.BufferSize = 0
	c.Events.RetryBackoffSeconds = nil
	c.Monitor.APIPort = 70000

	err := c.Validate(okLookPath)
	if err == nil {
		t.Fatal("want errors")
	}
	msg := err.Error()
	for _, want := range []string{
		`duplicate camera id "CAM-001"`,
		`duplicate rtsp_url "rtsp://localhost:8554/CAM-002"`,
		`CAM-004: rtsp_url must start with rtsp://`,
		"camera id must not be empty",
		"sampling.fps must be 1 or 2",
		"sampling.width",
		"health.frozen_threshold",
		"health.recovery_samples",
		"health.freshness_timeout_seconds",
		"reconnect.fast_retry_seconds",
		"reconnect.backoff_seconds",
		"reconnect.jitter_fraction",
		"events.buffer_size",
		"events.retry_backoff_seconds",
		"monitor.api_port",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("missing %q in:\n%s", want, msg)
		}
	}
}

func TestValidateNoCameras(t *testing.T) {
	c := validCfg()
	c.Cameras = nil
	if err := c.Validate(okLookPath); err == nil || !strings.Contains(err.Error(), "no cameras") {
		t.Fatalf("err = %v", err)
	}
}

func TestValidateFFmpegNotFound(t *testing.T) {
	c := validCfg()
	err := c.Validate(func(string) (string, error) { return "", errors.New("not found") })
	if err == nil || !strings.Contains(err.Error(), "monitor.ffmpeg_path") {
		t.Fatalf("err = %v", err)
	}
}

func TestValidateBackendURL(t *testing.T) {
	c := validCfg()
	c.Events.BackendURL = "ftp://example"
	if err := c.Validate(okLookPath); err == nil || !strings.Contains(err.Error(), "events.backend_url") {
		t.Fatalf("err = %v", err)
	}
	c.Events.BackendURL = "https://example:8443"
	if err := c.Validate(okLookPath); err != nil {
		t.Fatalf("https must be accepted: %v", err)
	}
}

func TestSeconds(t *testing.T) {
	if got := Seconds(2.5).String(); got != "2.5s" {
		t.Fatalf("Seconds(2.5) = %s", got)
	}
}

func TestRealConfigLoads(t *testing.T) {
	c, err := Load("../../configs/monitor.yaml", noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(okLookPath); err != nil {
		t.Fatal(err)
	}
	if len(c.Cameras) != 5 {
		t.Fatalf("cameras = %d, want 5", len(c.Cameras))
	}
	for i, cam := range c.Cameras {
		id := "CAM-00" + string(rune('1'+i))
		if cam.ID != id || cam.RTSPURL != "rtsp://localhost:8554/"+id {
			t.Errorf("camera %d = %+v", i, cam)
		}
	}
}
