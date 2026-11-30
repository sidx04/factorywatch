package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"factorywatch/simulator/internal/testutil"
)

// writeCfg writes a config (with ffmpeg/ffprobe pointed at the fake) plus the
// given body into a temp dir and returns the file path. Videos named in the
// body are NOT created here.
func writeCfg(t *testing.T, header, body string) string {
	t.Helper()
	ff := testutil.FakeFF(t)
	dir := t.TempDir()
	full := "simulator:\n  ffmpeg_path: " + ff + "\n  ffprobe_path: " + ff + "\n" + header + "\n" + body
	p := filepath.Join(dir, "c.yaml")
	if err := os.WriteFile(p, []byte(full), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func touch(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
}

const oneCam = `
cameras:
  - id: CAM-001
    factory_id: F
    workstation_id: W
    video_path: a.mp4
    rtsp_path: CAM-001
`

func TestLoadDefaults(t *testing.T) {
	p := writeCfg(t, "", oneCam)
	touch(t, filepath.Join(filepath.Dir(p), "a.mp4"))
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if c.MediaMTX != (MediaMTX{Host: "localhost", RTSPPort: 8554, Transport: "tcp"}) {
		t.Errorf("mediamtx = %+v", c.MediaMTX)
	}
	s := c.Simulator
	if s.APIHost != "127.0.0.1" || s.APIPort != 8000 || s.StartupConcurrency != 5 ||
		s.ShutdownTimeoutSeconds != 5 || s.StartupGraceSeconds != 1 {
		t.Errorf("simulator = %+v", s)
	}
	if c.RestartPolicy != (RestartPolicy{false, 3, 2, 30, 30}) {
		t.Errorf("restart = %+v", c.RestartPolicy)
	}
	if !c.Cameras[0].Loop || !c.Cameras[0].Enabled {
		t.Errorf("loop/enabled should default true: %+v", c.Cameras[0])
	}
}

func TestLoadResolvesVideoPathRelativeToConfig(t *testing.T) {
	root := t.TempDir()
	ff := testutil.FakeFF(t)
	cfg := filepath.Join(root, "cfg", "c.yaml")
	video := filepath.Join(root, "v", "a b.mp4")
	touch(t, video)
	body := "simulator:\n  ffmpeg_path: " + ff + "\n  ffprobe_path: " + ff + `
cameras:
  - id: CAM-001
    factory_id: F
    workstation_id: W
    video_path: ../v/a b.mp4
    rtsp_path: CAM-001
`
	if err := os.MkdirAll(filepath.Dir(cfg), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := Load(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Cameras[0].VideoPath; got != video {
		t.Errorf("VideoPath = %q, want %q", got, video)
	}
}

func TestLoadRejectsUnknownKey(t *testing.T) {
	p := writeCfg(t, "", oneCam)
	b, _ := os.ReadFile(p)
	os.WriteFile(p, append([]byte("api_prot: 1\n"), b...), 0o644)
	_, err := Load(p)
	if err == nil || !strings.Contains(err.Error(), "api_prot") {
		t.Fatalf("err = %v, want mention of api_prot", err)
	}
}

func TestValidateReportsAllProblems(t *testing.T) {
	p := writeCfg(t, `
mediamtx:
  rtsp_port: 70000
  transport: http
restart_policy:
  initial_backoff_seconds: 10
  max_backoff_seconds: 5
`, `
cameras:
  - id: CAM-001
    factory_id: F
    workstation_id: W
    video_path: missing.mp4
    rtsp_path: CAM-001
  - id: CAM-001
    factory_id: F
    workstation_id: W
    video_path: missing.mp4
    rtsp_path: CAM-001
  - id: CAM-003
    factory_id: F
    workstation_id: W
    video_path: missing.mp4
    rtsp_path: a/b
`)
	_, err := Load(p)
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"duplicate camera id", "duplicate rtsp_path", "rtsp_path", "port", "video_path", "max_backoff", "transport"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error missing %q:\n%v", want, err)
		}
	}
}

func TestValidateFFmpegNotFound(t *testing.T) {
	p := writeCfg(t, "", oneCam)
	touch(t, filepath.Join(filepath.Dir(p), "a.mp4"))
	b, _ := os.ReadFile(p)
	s := strings.Replace(string(b), "ffmpeg_path: "+testutil.FakeFF(t), "ffmpeg_path: /nope/ffmpeg", 1)
	os.WriteFile(p, []byte(s), 0o644)
	_, err := Load(p)
	if err == nil || !strings.Contains(err.Error(), "ffmpeg") {
		t.Fatalf("err = %v, want ffmpeg error", err)
	}
}

func TestProbe(t *testing.T) {
	p := writeCfg(t, "", oneCam)
	touch(t, filepath.Join(filepath.Dir(p), "a.mp4"))
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("FAKEFF_PROBE", "h264\n12.5\n")
	if err := Probe(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if c.Cameras[0].DurationSeconds != 12.5 {
		t.Errorf("duration = %v", c.Cameras[0].DurationSeconds)
	}

	t.Setenv("FAKEFF_PROBE", "hevc\n3\n")
	err = Probe(context.Background(), c)
	if err == nil || !strings.Contains(err.Error(), "-c:v copy") || !strings.Contains(err.Error(), "make reels") {
		t.Fatalf("err = %v", err)
	}
}

func TestRTSPURL(t *testing.T) {
	c := &Config{MediaMTX: MediaMTX{Host: "localhost", RTSPPort: 8554}}
	if got := c.RTSPURL(Camera{RTSPPath: "CAM-001"}); got != "rtsp://localhost:8554/CAM-001" {
		t.Errorf("url = %q", got)
	}
}

func TestRealConfigLoads(t *testing.T) {
	c, err := Load("../../configs/cameras.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Cameras) != 5 || c.Cameras[0].ID != "CAM-001" || c.Cameras[4].ID != "CAM-005" {
		t.Errorf("cameras = %+v", c.Cameras)
	}
	if !c.RestartPolicy.Enabled {
		t.Error("restart should be enabled")
	}
}
