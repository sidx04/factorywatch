// Package config loads and validates the stream monitor's YAML configuration.
//
// Loading starts from Defaults() (the design's starting values), so a config
// file only needs the keys it changes plus the camera list. Unknown keys are
// rejected so a typo cannot silently fall back to a default.
package config

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// BackendURLEnv overrides events.backend_url when set and non-empty
// (spec: service URLs come from the environment).
const BackendURLEnv = "FACTORYWATCH_BACKEND_URL"

type StreamMonitorConfig struct {
	Monitor   Monitor   `yaml:"monitor"`
	Sampling  Sampling  `yaml:"sampling"`
	Health    Health    `yaml:"health"`
	Reconnect Reconnect `yaml:"reconnect"`
	Events    Events    `yaml:"events"`
	Cameras   []Camera  `yaml:"cameras"`
}

type Monitor struct {
	APIHost                string  `yaml:"api_host"`
	APIPort                int     `yaml:"api_port"`
	FFmpegPath             string  `yaml:"ffmpeg_path"`
	ShutdownTimeoutSeconds float64 `yaml:"shutdown_timeout_seconds"`
}

// Sampling is what the FFmpeg reader hands to Go: FPS gray frames per second
// of Width x Height pixels.
type Sampling struct {
	FPS    int `yaml:"fps"`
	Width  int `yaml:"width"`
	Height int `yaml:"height"`
}

type Health struct {
	FreshnessTimeoutSeconds float64 `yaml:"freshness_timeout_seconds"`
	DisconnectGraceSeconds  float64 `yaml:"disconnect_grace_seconds"`
	FrozenWindowSeconds     float64 `yaml:"frozen_window_seconds"`
	FrozenThreshold         float64 `yaml:"frozen_threshold"`
	RecoverySamples         int     `yaml:"recovery_samples"`
}

type Reconnect struct {
	FastRetrySeconds float64   `yaml:"fast_retry_seconds"`
	BackoffSeconds   []float64 `yaml:"backoff_seconds"`
	JitterFraction   float64   `yaml:"jitter_fraction"`
}

type Events struct {
	BackendURL            string    `yaml:"backend_url"`
	BufferSize            int       `yaml:"buffer_size"`
	RequestTimeoutSeconds float64   `yaml:"request_timeout_seconds"`
	RetryBackoffSeconds   []float64 `yaml:"retry_backoff_seconds"`
}

type Camera struct {
	ID      string `yaml:"id"`
	RTSPURL string `yaml:"rtsp_url"`
}

// Defaults returns the design's starting values, with no cameras.
func Defaults() StreamMonitorConfig {
	return StreamMonitorConfig{
		Monitor: Monitor{
			APIHost:                "127.0.0.1",
			APIPort:                8001,
			FFmpegPath:             "ffmpeg",
			ShutdownTimeoutSeconds: 5,
		},
		Sampling: Sampling{FPS: 2, Width: 32, Height: 18},
		Health: Health{
			FreshnessTimeoutSeconds: 5,
			DisconnectGraceSeconds:  2.5,
			FrozenWindowSeconds:     5,
			FrozenThreshold:         0.05,
			RecoverySamples:         3,
		},
		Reconnect: Reconnect{
			FastRetrySeconds: 0.25,
			BackoffSeconds:   []float64{1, 2, 4, 8},
			JitterFraction:   0.2,
		},
		Events: Events{
			BackendURL:            "",
			BufferSize:            256,
			RequestTimeoutSeconds: 2,
			RetryBackoffSeconds:   []float64{0.5, 1, 2, 4, 5},
		},
	}
}

// Load reads path on top of Defaults() and applies the environment override.
// It does not validate; call Validate.
func Load(path string, getenv func(string) string) (*StreamMonitorConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	c := Defaults()
	dec := yaml.NewDecoder(f)
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if v := getenv(BackendURLEnv); v != "" {
		c.Events.BackendURL = v
	}
	return &c, nil
}

// Validate reports every problem at once (errors.Join), so the user can fix
// the file in one go. lookPath is exec.LookPath in production.
func (c *StreamMonitorConfig) Validate(lookPath func(string) (string, error)) error {
	var errs []error
	adderr := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	positive := func(name string, v float64) {
		if v <= 0 {
			adderr("%s must be > 0 (got %v)", name, v)
		}
	}

	m := c.Monitor
	if m.APIPort < 1 || m.APIPort > 65535 {
		adderr("monitor.api_port must be 1-65535 (got %d)", m.APIPort)
	}
	if _, err := lookPath(m.FFmpegPath); err != nil {
		adderr("monitor.ffmpeg_path %q: %v", m.FFmpegPath, err)
	}
	positive("monitor.shutdown_timeout_seconds", m.ShutdownTimeoutSeconds)

	s := c.Sampling
	if s.FPS < 1 || s.FPS > 2 {
		adderr("sampling.fps must be 1 or 2 (got %d)", s.FPS)
	}
	if s.Width < 1 || s.Height < 1 {
		adderr("sampling.width and sampling.height must be > 0 (got %dx%d)", s.Width, s.Height)
	}

	h := c.Health
	positive("health.freshness_timeout_seconds", h.FreshnessTimeoutSeconds)
	positive("health.disconnect_grace_seconds", h.DisconnectGraceSeconds)
	positive("health.frozen_window_seconds", h.FrozenWindowSeconds)
	positive("health.frozen_threshold", h.FrozenThreshold)
	if h.RecoverySamples < 1 {
		adderr("health.recovery_samples must be >= 1 (got %d)", h.RecoverySamples)
	}

	r := c.Reconnect
	if r.FastRetrySeconds <= 0 || r.FastRetrySeconds >= h.DisconnectGraceSeconds {
		adderr("reconnect.fast_retry_seconds must be > 0 and < health.disconnect_grace_seconds (got %v)", r.FastRetrySeconds)
	}
	checkSchedule(adderr, "reconnect.backoff_seconds", r.BackoffSeconds)
	if r.JitterFraction < 0 || r.JitterFraction >= 1 {
		adderr("reconnect.jitter_fraction must be >= 0 and < 1 (got %v)", r.JitterFraction)
	}

	e := c.Events
	if e.BackendURL != "" && !strings.HasPrefix(e.BackendURL, "http://") && !strings.HasPrefix(e.BackendURL, "https://") {
		adderr("events.backend_url must start with http:// or https:// (got %q)", e.BackendURL)
	}
	if e.BufferSize < 1 {
		adderr("events.buffer_size must be >= 1 (got %d)", e.BufferSize)
	}
	positive("events.request_timeout_seconds", e.RequestTimeoutSeconds)
	checkSchedule(adderr, "events.retry_backoff_seconds", e.RetryBackoffSeconds)

	if len(c.Cameras) == 0 {
		adderr("no cameras configured")
	}
	ids := map[string]bool{}
	urls := map[string]bool{}
	for _, cam := range c.Cameras {
		if cam.ID == "" {
			adderr("camera id must not be empty (rtsp_url %q)", cam.RTSPURL)
		} else if ids[cam.ID] {
			adderr("duplicate camera id %q", cam.ID)
		}
		ids[cam.ID] = true
		if !strings.HasPrefix(cam.RTSPURL, "rtsp://") {
			adderr("%s: rtsp_url must start with rtsp:// (got %q)", cam.ID, cam.RTSPURL)
		} else if urls[cam.RTSPURL] {
			adderr("duplicate rtsp_url %q", cam.RTSPURL)
		}
		urls[cam.RTSPURL] = true
	}
	return errors.Join(errs...)
}

// checkSchedule requires a non-empty list of positive delays.
func checkSchedule(adderr func(string, ...any), name string, v []float64) {
	if len(v) == 0 {
		adderr("%s must list at least one delay", name)
		return
	}
	for _, d := range v {
		if d <= 0 {
			adderr("%s values must be > 0 (got %v)", name, v)
			return
		}
	}
}

// Seconds converts a config value in seconds to a Duration.
func Seconds(f float64) time.Duration {
	return time.Duration(f * float64(time.Second))
}
