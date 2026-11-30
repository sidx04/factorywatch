// Package config loads, defaults, validates and probes the simulator's YAML
// configuration. Camera is immutable config; runtime state lives elsewhere.
package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

type MediaMTX struct {
	Host      string `yaml:"host"`
	RTSPPort  int    `yaml:"rtsp_port"`
	Transport string `yaml:"transport"`
}

type Simulator struct {
	APIHost                string  `yaml:"api_host"`
	APIPort                int     `yaml:"api_port"`
	StartupConcurrency     int     `yaml:"startup_concurrency"`
	ShutdownTimeoutSeconds float64 `yaml:"shutdown_timeout_seconds"`
	StartupGraceSeconds    float64 `yaml:"startup_grace_seconds"`
	FFmpegPath             string  `yaml:"ffmpeg_path"`  // absolute path after Load when resolvable
	FFprobePath            string  `yaml:"ffprobe_path"` // absolute path after Load when resolvable
}

type RestartPolicy struct {
	Enabled                  bool    `yaml:"enabled"`
	MaxRetries               int     `yaml:"max_retries"`
	InitialBackoffSeconds    float64 `yaml:"initial_backoff_seconds"`
	MaxBackoffSeconds        float64 `yaml:"max_backoff_seconds"`
	ResetAfterRunningSeconds float64 `yaml:"reset_after_running_seconds"`
}

type Camera struct {
	ID            string `yaml:"id"`
	FactoryID     string `yaml:"factory_id"`
	WorkstationID string `yaml:"workstation_id"`
	VideoPath     string `yaml:"video_path"` // absolute path after Load
	RTSPPath      string `yaml:"rtsp_path"`
	Loop          bool   `yaml:"loop"`
	Enabled       bool   `yaml:"enabled"`
	// DurationSeconds is filled in by Probe, not read from YAML.
	DurationSeconds float64 `yaml:"-"`
}

type Config struct {
	MediaMTX      MediaMTX      `yaml:"mediamtx"`
	Simulator     Simulator     `yaml:"simulator"`
	RestartPolicy RestartPolicy `yaml:"restart_policy"`
	Cameras       []Camera      `yaml:"cameras"`
}

// rawCamera exists because "omitted" must differ from "false" for loop and
// enabled (both default to true). A plain bool cannot tell them apart; a
// *bool is nil when the key is absent.
type rawCamera struct {
	ID            string `yaml:"id"`
	FactoryID     string `yaml:"factory_id"`
	WorkstationID string `yaml:"workstation_id"`
	VideoPath     string `yaml:"video_path"`
	RTSPPath      string `yaml:"rtsp_path"`
	Loop          *bool  `yaml:"loop"`
	Enabled       *bool  `yaml:"enabled"`
}

// rawConfig mirrors Config but with rawCamera. It is pre-filled with defaults
// before decoding, so keys missing from the file keep their default values.
type rawConfig struct {
	MediaMTX      MediaMTX      `yaml:"mediamtx"`
	Simulator     Simulator     `yaml:"simulator"`
	RestartPolicy RestartPolicy `yaml:"restart_policy"`
	Cameras       []rawCamera   `yaml:"cameras"`
}

var rtspPathRE = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Load reads path, applies defaults, resolves relative paths against the
// config file's folder, and validates. Unknown YAML keys are errors.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	raw := rawConfig{
		MediaMTX: MediaMTX{Host: "localhost", RTSPPort: 8554, Transport: "tcp"},
		Simulator: Simulator{
			APIHost: "127.0.0.1", APIPort: 8000, StartupConcurrency: 5,
			ShutdownTimeoutSeconds: 5, StartupGraceSeconds: 1,
			FFmpegPath: "ffmpeg", FFprobePath: "ffprobe",
		},
		RestartPolicy: RestartPolicy{false, 3, 2, 30, 30},
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true) // strict: typos like "api_prot" become errors
	if err := dec.Decode(&raw); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	c := &Config{MediaMTX: raw.MediaMTX, Simulator: raw.Simulator, RestartPolicy: raw.RestartPolicy}
	base, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	for _, rc := range raw.Cameras {
		cam := Camera{
			ID: rc.ID, FactoryID: rc.FactoryID, WorkstationID: rc.WorkstationID,
			VideoPath: rc.VideoPath, RTSPPath: rc.RTSPPath,
			Loop: rc.Loop == nil || *rc.Loop, Enabled: rc.Enabled == nil || *rc.Enabled,
		}
		if cam.VideoPath != "" && !filepath.IsAbs(cam.VideoPath) {
			cam.VideoPath = filepath.Join(base, cam.VideoPath) // Join also cleans ".."
		}
		c.Cameras = append(c.Cameras, cam)
	}
	c.Simulator.FFmpegPath = resolveBinary(c.Simulator.FFmpegPath)
	c.Simulator.FFprobePath = resolveBinary(c.Simulator.FFprobePath)

	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// resolveBinary looks a bare name up on PATH. If it cannot be found the value
// is kept as-is so Validate reports it with the user's original text.
func resolveBinary(p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	if found, err := exec.LookPath(p); err == nil {
		if abs, err := filepath.Abs(found); err == nil {
			return abs
		}
		return found
	}
	return p
}

func checkBinary(name, p string) error {
	if p == "" {
		return fmt.Errorf("%s_path is required", name)
	}
	st, err := os.Stat(p)
	if err != nil || st.IsDir() || st.Mode()&0o111 == 0 {
		return fmt.Errorf("%s not found or not executable: %q", name, p)
	}
	return nil
}

// Validate reports every problem at once (errors.Join), not just the first.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	m := c.MediaMTX
	if m.Host == "" {
		add("mediamtx.host is required")
	}
	if m.RTSPPort < 1 || m.RTSPPort > 65535 {
		add("mediamtx.rtsp_port: port %d out of range 1-65535", m.RTSPPort)
	}
	if m.Transport != "tcp" && m.Transport != "udp" {
		add("mediamtx.transport must be tcp or udp, got %q", m.Transport)
	}

	s := c.Simulator
	if s.APIHost == "" {
		add("simulator.api_host is required")
	}
	if s.APIPort < 1 || s.APIPort > 65535 {
		add("simulator.api_port: port %d out of range 1-65535", s.APIPort)
	}
	if s.StartupConcurrency < 1 {
		add("simulator.startup_concurrency must be positive")
	}
	if s.ShutdownTimeoutSeconds <= 0 {
		add("simulator.shutdown_timeout_seconds must be positive")
	}
	if s.StartupGraceSeconds <= 0 {
		add("simulator.startup_grace_seconds must be positive")
	}
	if err := checkBinary("ffmpeg", s.FFmpegPath); err != nil {
		errs = append(errs, err)
	}
	if err := checkBinary("ffprobe", s.FFprobePath); err != nil {
		errs = append(errs, err)
	}

	r := c.RestartPolicy
	if r.MaxRetries < 1 {
		add("restart_policy.max_retries must be positive")
	}
	if r.InitialBackoffSeconds <= 0 {
		add("restart_policy.initial_backoff_seconds must be positive")
	}
	if r.MaxBackoffSeconds <= 0 {
		add("restart_policy.max_backoff_seconds must be positive")
	}
	if r.MaxBackoffSeconds < r.InitialBackoffSeconds {
		add("restart_policy: max_backoff_seconds (%v) must be >= initial_backoff_seconds (%v)",
			r.MaxBackoffSeconds, r.InitialBackoffSeconds)
	}
	if r.ResetAfterRunningSeconds <= 0 {
		add("restart_policy.reset_after_running_seconds must be positive")
	}

	if len(c.Cameras) == 0 {
		add("cameras: at least one camera is required")
	}
	ids := map[string]bool{}
	paths := map[string]bool{}
	for i, cam := range c.Cameras {
		label := fmt.Sprintf("cameras[%d]", i)
		if cam.ID != "" {
			label += " (" + cam.ID + ")"
		}
		if cam.ID == "" {
			add("%s: id is required", label)
		} else if ids[cam.ID] {
			add("%s: duplicate camera id %q", label, cam.ID)
		}
		ids[cam.ID] = true
		if cam.FactoryID == "" {
			add("%s: factory_id is required", label)
		}
		if cam.WorkstationID == "" {
			add("%s: workstation_id is required", label)
		}
		switch {
		case cam.RTSPPath == "":
			add("%s: rtsp_path is required", label)
		case !rtspPathRE.MatchString(cam.RTSPPath):
			add("%s: rtsp_path %q must match %s", label, cam.RTSPPath, rtspPathRE)
		case paths[cam.RTSPPath]:
			add("%s: duplicate rtsp_path %q", label, cam.RTSPPath)
		}
		if cam.RTSPPath != "" {
			paths[cam.RTSPPath] = true
		}
		if cam.VideoPath == "" {
			add("%s: video_path is required", label)
		} else if st, err := os.Stat(cam.VideoPath); err != nil || !st.Mode().IsRegular() {
			add("%s: video_path %q does not exist or is not a regular file", label, cam.VideoPath)
		}
	}
	return errors.Join(errs...)
}

// Probe runs ffprobe once per camera video, requires H.264 (the publisher
// uses -c:v copy, which cannot transcode), and stores the duration.
func Probe(ctx context.Context, c *Config) error {
	var errs []error
	for i := range c.Cameras {
		cam := &c.Cameras[i]
		// Short-lived probe, so CommandContext (kill on cancel) is fine here.
		cmd := exec.CommandContext(ctx, c.Simulator.FFprobePath,
			"-v", "error", "-select_streams", "v:0",
			"-show_entries", "stream=codec_name:format=duration",
			"-of", "default=noprint_wrappers=1:nokey=1", cam.VideoPath)
		out, err := cmd.Output()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: ffprobe %q failed: %w", cam.ID, cam.VideoPath, err))
			continue
		}
		lines := strings.Fields(string(out))
		if len(lines) < 2 {
			errs = append(errs, fmt.Errorf("%s: unexpected ffprobe output %q", cam.ID, string(out)))
			continue
		}
		if lines[0] != "h264" {
			errs = append(errs, fmt.Errorf("%s: video %q is %s, not h264; it cannot be published with -c:v copy and must be re-encoded first (e.g. with `make reels`)",
				cam.ID, cam.VideoPath, lines[0]))
			continue
		}
		d, err := strconv.ParseFloat(lines[1], 64)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s: bad duration %q from ffprobe", cam.ID, lines[1]))
			continue
		}
		cam.DurationSeconds = d
	}
	return errors.Join(errs...)
}

// RTSPURL is where a camera's publisher sends its stream.
func (c *Config) RTSPURL(cam Camera) string {
	return fmt.Sprintf("rtsp://%s:%d/%s", c.MediaMTX.Host, c.MediaMTX.RTSPPort, cam.RTSPPath)
}

// Seconds converts a config value in seconds to a time.Duration.
func Seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
