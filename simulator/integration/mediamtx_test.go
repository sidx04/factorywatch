// Package integration runs the simulator against real FFmpeg and a private
// MediaMTX instance that each test starts on free ports. Nothing here touches
// the dataset or a MediaMTX the user may be running on 8554/9997.
//
// This file holds the helpers: tool checks, the private MediaMTX, the lavfi
// fixture clip, and small FFmpeg/ffprobe wrappers. The tests are in
// integration_test.go.
package integration

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// syncBuffer is a bytes.Buffer safe for one writer goroutine (an exec pipe
// copier or the logger) and concurrent readers (the test).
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

// mediamtxConfig is a minimal private config. Every listener the test does
// not need is off, so nothing collides with a MediaMTX the user is running:
//   - rtspTransports [tcp]: no UDP RTP/RTCP (:8000/:8001) or multicast
//     listeners at all; the simulator publishes over TCP anyway.
//   - RTMP, HLS, WebRTC, SRT and MoQ off (MediaMTX v1.21 knows the "moq"
//     key; an unknown key would make it refuse to start).
//   - RTSP and the API bind 127.0.0.1 only.
//
// "all_others:" accepts a publisher on any path name.
const mediamtxConfig = `logLevel: info
logDestinations: [stdout]
api: true
apiAddress: 127.0.0.1:%d
rtsp: true
rtspTransports: [tcp]
rtspAddress: 127.0.0.1:%d
rtmp: false
hls: false
webrtc: false
srt: false
moq: false
paths:
  all_others:
`

// mtx is a running private MediaMTX.
type mtx struct {
	RTSPPort, APIPort int
	log               *syncBuffer
}

// startMediaMTX writes a temp config, starts mediamtx, waits (up to 5 s)
// until its API answers, and kills it in t.Cleanup. Its log is printed only
// if the test failed.
func startMediaMTX(t *testing.T) (rtspPort, apiPort int) {
	m := startMTX(t)
	return m.RTSPPort, m.APIPort
}

func startMTX(t *testing.T) *mtx {
	t.Helper()
	m := &mtx{RTSPPort: freePort(t), APIPort: freePort(t), log: &syncBuffer{}}
	for m.APIPort == m.RTSPPort {
		m.APIPort = freePort(t)
	}
	cfgPath := filepath.Join(t.TempDir(), "mediamtx.yml")
	if err := os.WriteFile(cfgPath, fmt.Appendf(nil, mediamtxConfig, m.APIPort, m.RTSPPort), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("mediamtx", cfgPath)
	cmd.Stdout, cmd.Stderr = m.log, m.log
	if err := cmd.Start(); err != nil {
		t.Fatalf("start mediamtx: %v", err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
		if t.Failed() {
			t.Logf("mediamtx log:\n%s", m.log.String())
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := m.paths(); err == nil {
			return m
		}
		select {
		case <-exited:
			t.Fatalf("mediamtx exited during startup:\n%s", m.log.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("mediamtx API not ready within 5s:\n%s", m.log.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// mtxPath is the part of a /v3/paths/list item the tests read.
type mtxPath struct {
	Name   string `json:"name"`
	Ready  bool   `json:"ready"`
	Source *struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	} `json:"source"`
	Readers []json.RawMessage `json:"readers"`
}

// paths returns MediaMTX's current paths. Only paths with a publisher (or
// a reader waiting on one) are listed with all_others.
func (m *mtx) paths() (map[string]mtxPath, error) {
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get(fmt.Sprintf("http://127.0.0.1:%d/v3/paths/list", m.APIPort))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("paths/list: HTTP %d", resp.StatusCode)
	}
	var body struct {
		Items []mtxPath `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, err
	}
	out := make(map[string]mtxPath, len(body.Items))
	for _, p := range body.Items {
		out[p.Name] = p
	}
	return out, nil
}

// readySource polls until path name is ready with a publisher whose session
// ID differs from notID, and returns that ID. A new ID is how the test sees
// a publisher swap from MediaMTX's side.
func (m *mtx) readySource(t *testing.T, name, notID string, within time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		ps, err := m.paths()
		if err == nil {
			if p, ok := ps[name]; ok && p.Ready && p.Source != nil && p.Source.ID != notID {
				return p.Source.ID
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("path %s not ready with a new publisher (not %q) within %v (last err %v, paths %+v)",
				name, notID, within, err, ps)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// waitReaders polls until path name has at least one reader.
func (m *mtx) waitReaders(t *testing.T, name string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		if ps, err := m.paths(); err == nil && len(ps[name].Readers) > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no reader on path %s within %v", name, within)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// rtspURL is the reader URL of path on the private MediaMTX. It uses
// 127.0.0.1, not localhost, because MediaMTX listens on IPv4 loopback only.
func (m *mtx) rtspURL(path string) string {
	return fmt.Sprintf("rtsp://127.0.0.1:%d/%s", m.RTSPPort, path)
}

// clipFPS is the fixture clip's frame rate: a keyframe every 25 frames is a
// keyframe every second, like the real reels (whole-second inpoints are
// frame-exact).
const clipFPS = 25

// makeClip writes a seconds-long H.264 clip whose frames all differ, so a
// frame checksum identifies a position. testsrc2 already changes every
// frame; a drawtext frame counter is added when this FFmpeg build has
// drawtext (it needs libfreetype, which Homebrew's ffmpeg may lack), and the
// plain source is used otherwise.
func makeClip(t *testing.T, path string, seconds int) {
	t.Helper()
	src := fmt.Sprintf("testsrc2=size=320x240:rate=%d", clipFPS)
	enc := func(vf ...string) ([]byte, error) {
		args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-f", "lavfi", "-i", src, "-t", fmt.Sprint(seconds)}
		args = append(args, vf...)
		args = append(args, "-c:v", "libx264", "-bf", "0", "-g", "25", "-keyint_min", "25",
			"-sc_threshold", "0", "-pix_fmt", "yuv420p", path)
		return exec.Command("ffmpeg", args...).CombinedOutput()
	}
	if hasFilter(t, "drawtext") {
		if _, err := enc("-vf", "drawtext=text='%{frame_num}':x=10:y=10:fontsize=32:fontcolor=white:box=1:boxcolor=black"); err == nil {
			return
		}
		// drawtext exists but failed (e.g. no default font): fall through.
	}
	if out, err := enc(); err != nil {
		t.Fatalf("make clip: %v\n%s", err, out)
	}
}

func hasFilter(t *testing.T, name string) bool {
	t.Helper()
	out, err := exec.Command("ffmpeg", "-hide_banner", "-filters").Output()
	if err != nil {
		return false
	}
	for line := range strings.Lines(string(out)) {
		if f := strings.Fields(line); len(f) >= 2 && f[1] == name {
			return true
		}
	}
	return false
}

// clipMD5s returns the MD5 of every decoded frame of the clip, in order,
// as yuv420p (the pixel format the stream decodes to as well).
func clipMD5s(t *testing.T, path string) []string {
	t.Helper()
	out, err := exec.Command("ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
		"-i", path, "-map", "0:v:0", "-fps_mode", "passthrough", "-pix_fmt", "yuv420p",
		"-f", "framemd5", "-").Output()
	if err != nil {
		t.Fatalf("framemd5 of clip: %v", err)
	}
	return parseFrameMD5(string(out))
}

// parseFrameMD5 extracts the hashes from framemd5 output: comment lines
// start with '#', data lines are "stream, dts, pts, duration, size, md5".
func parseFrameMD5(out string) []string {
	var sums []string
	for line := range strings.Lines(out) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, ",")
		sums = append(sums, strings.TrimSpace(f[len(f)-1]))
	}
	return sums
}

// ffproc is a reader or probe started by a test. Its stdout and stderr are
// captured; t.Cleanup kills it (whole process group) if it is still running,
// so a failing test leaves no FFmpeg behind.
type ffproc struct {
	cmd            *exec.Cmd
	stdout, stderr *syncBuffer
	done           chan struct{}
	err            error // valid after done is closed
}

func startFF(t *testing.T, name string, args ...string) *ffproc {
	t.Helper()
	p := &ffproc{cmd: exec.Command(name, args...), stdout: &syncBuffer{}, stderr: &syncBuffer{}, done: make(chan struct{})}
	p.cmd.Stdout, p.cmd.Stderr = p.stdout, p.stderr
	p.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
			<-p.done
		}
	})
	return p
}

// wait waits up to within for the process to exit, killing it at the
// deadline. It reports whether the process exited on its own.
func (p *ffproc) wait(within time.Duration) bool {
	select {
	case <-p.done:
		return true
	case <-time.After(within):
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		<-p.done
		return false
	}
}

// runFF runs a short FFmpeg/ffprobe command to completion (killed after
// within) and returns stdout, stderr and the exit error.
func runFF(t *testing.T, within time.Duration, name string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	p := startFF(t, name, args...)
	if !p.wait(within) {
		return p.stdout.String(), p.stderr.String(), errors.New("timed out")
	}
	return p.stdout.String(), p.stderr.String(), p.err
}

// probeCodec runs ffprobe on url and returns the first video stream's codec.
func probeCodec(t *testing.T, url string) (string, error) {
	t.Helper()
	out, errOut, err := runFF(t, 4*time.Second, "ffprobe", "-v", "error", "-rtsp_transport", "tcp",
		"-select_streams", "v:0", "-show_entries", "stream=codec_name", "-of", "csv=p=0", url)
	if err != nil {
		return "", fmt.Errorf("%v: %s", err, strings.TrimSpace(errOut))
	}
	return strings.TrimSpace(out), nil
}

// waitReadable retries ffprobe until url reports H.264, or fails the test.
func waitReadable(t *testing.T, url string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		codec, err := probeCodec(t, url)
		if err == nil && codec == "h264" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not readable as h264 within %v: codec %q, err %v", url, within, codec, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// eventually polls cond every 50 ms until it returns true; after within it
// fails the test with msg.
func eventually(t *testing.T, within time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("not within %v: %s", within, msg)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
