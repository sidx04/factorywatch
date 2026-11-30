package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/api"
	"factorywatch/simulator/internal/camera"
	"factorywatch/simulator/internal/config"
	"factorywatch/simulator/internal/fleet"
)

// sim is the system under test: the real fleet behind the real HTTP API
// (httptest server), publishing with the real FFmpeg to a private MediaMTX.
type sim struct {
	mtx     *mtx
	fleet   *fleet.Fleet
	baseURL string
	clip    string
	stopRun func() // cancels Fleet.Run and waits for it (idempotent)
}

// newSim starts a private MediaMTX, builds a clip of clipSeconds, and runs a
// fleet whose cameras (ids) all publish that clip. The config goes through
// config.Load and config.Probe exactly like the simulator binary's startup.
// Cleanup (LIFO) stops the fleet before MediaMTX, and prints the simulator
// log if the test failed.
func newSim(t *testing.T, clipSeconds int, ids ...string) *sim {
	t.Helper()
	m := startMTX(t)
	dir := t.TempDir()
	clip := filepath.Join(dir, "clip.mp4")
	makeClip(t, clip, clipSeconds)

	var yml strings.Builder
	fmt.Fprintf(&yml, `mediamtx:
  host: 127.0.0.1
  rtsp_port: %d
  transport: tcp
simulator:
  shutdown_timeout_seconds: 5
  startup_grace_seconds: 1
cameras:
`, m.RTSPPort)
	for _, id := range ids {
		fmt.Fprintf(&yml, "  - {id: %s, factory_id: F-IT, workstation_id: WS-%s, video_path: clip.mp4, rtsp_path: %s}\n", id, id, id)
	}
	cfgPath := filepath.Join(dir, "cameras.yaml")
	if err := os.WriteFile(cfgPath, []byte(yml.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	pctx, pcancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer pcancel()
	if err := config.Probe(pctx, cfg); err != nil {
		t.Fatal(err)
	}

	logBuf := &syncBuffer{}
	logger := log.NewWithOptions(logBuf, log.Options{Formatter: log.LogfmtFormatter})
	f, err := fleet.New(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.Run(ctx) }()
	stopped := false
	stopRun := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("fleet Run did not return within 15s of cancel")
		}
	}
	srv := httptest.NewServer(api.NewHandler(f, time.Now(), logger))
	t.Cleanup(func() {
		srv.Close()
		stopRun()
		if t.Failed() {
			t.Logf("simulator log:\n%s", logBuf.String())
		}
	})
	return &sim{mtx: m, fleet: f, baseURL: srv.URL, clip: clip, stopRun: stopRun}
}

// call sends an API request and decodes the JSON reply into out (if non-nil).
func (s *sim) call(t *testing.T, method, path string, body any, out any) int {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, s.baseURL+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	c := http.Client{Timeout: 30 * time.Second}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, path, raw, err)
		}
	}
	return resp.StatusCode
}

// op runs a camera operation (start, stop, restart) and requires 200.
func (s *sim) op(t *testing.T, id, op string) camera.State {
	t.Helper()
	var st camera.State
	if code := s.call(t, http.MethodPost, "/api/v1/cameras/"+id+"/"+op, nil, &st); code != http.StatusOK {
		t.Fatalf("%s %s: HTTP %d, state %+v", op, id, code, st)
	}
	return st
}

// fleetStart calls POST /api/v1/fleet/start and requires every camera to
// come up running.
func (s *sim) fleetStart(t *testing.T) {
	t.Helper()
	var body struct {
		OK      bool           `json:"ok"`
		Results []fleet.Result `json:"results"`
	}
	if code := s.call(t, http.MethodPost, "/api/v1/fleet/start", nil, &body); code != http.StatusOK || !body.OK {
		t.Fatalf("fleet/start: HTTP %d %+v", code, body)
	}
	for _, r := range body.Results {
		if !r.OK || r.Status != camera.Running {
			t.Fatalf("fleet/start result %+v", r)
		}
	}
}

func (s *sim) state(t *testing.T, id string) camera.State {
	t.Helper()
	var st camera.State
	if code := s.call(t, http.MethodGet, "/api/v1/cameras/"+id, nil, &st); code != http.StatusOK {
		t.Fatalf("get %s: HTTP %d", id, code)
	}
	return st
}

func requireRunning(t *testing.T, st camera.State) {
	t.Helper()
	if st.Status != camera.Running || st.PID == nil {
		t.Fatalf("%s: want running with a pid, got status %s pid %v last_error %v",
			st.ID, st.Status, st.PID, deref(st.LastError))
	}
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func TestPublishTwoCameras(t *testing.T) {
	requireTools(t)
	s := newSim(t, 4, "CAM-A", "CAM-B")

	s.fleetStart(t)
	for _, id := range []string{"CAM-A", "CAM-B"} {
		waitReadable(t, s.mtx.rtspURL(id), 10*time.Second)
	}
}

func TestStopRemovesPathRestartReturns(t *testing.T) {
	requireTools(t)
	s := newSim(t, 4, "CAM-A")
	requireRunning(t, s.op(t, "CAM-A", "start"))
	waitReadable(t, s.mtx.rtspURL("CAM-A"), 10*time.Second)
	// Ready before the stop, so the not-ready check below cannot pass
	// vacuously (e.g. a wrong path name).
	if ps, err := s.mtx.paths(); err != nil || !ps["CAM-A"].Ready {
		t.Fatalf("CAM-A not ready in MediaMTX before stop: err %v, paths %+v", err, ps)
	}

	if st := s.op(t, "CAM-A", "stop"); st.Status != camera.Stopped || st.PID != nil {
		t.Fatalf("after stop: status %s pid %v", st.Status, deref(st.PID))
	}
	eventually(t, 5*time.Second, "MediaMTX still lists CAM-A as ready after stop", func() bool {
		ps, err := s.mtx.paths()
		return err == nil && !ps["CAM-A"].Ready // absent reads as the zero value: not ready
	})

	requireRunning(t, s.op(t, "CAM-A", "restart"))
	waitReadable(t, s.mtx.rtspURL("CAM-A"), 10*time.Second)
}

// freezeArgs is the brief's freezedetect reader: any 2 s with (almost) no
// change between frames is reported as lavfi.freezedetect.freeze_start.
func freezeArgs(url string, seconds int) []string {
	return []string{"-nostdin", "-hide_banner", "-rtsp_transport", "tcp", "-i", url,
		"-t", fmt.Sprint(seconds), "-vf", "freezedetect=n=0.001:d=2", "-f", "null", "-"}
}

// TestFreezeAndResume checks frozen_video end to end.
//
// MediaMTX disconnects every reader when a path's publisher is replaced
// (spec: measured MediaMTX behaviour), and a freeze swaps publishers twice:
// reel -> still -> resumed reel. So no single reader spans the whole freeze:
//   - reader 1 starts on the live reel and is cut off by the first swap;
//   - reader 2 starts on the still and must report freeze_start, then is cut
//     off by the second swap (so it never gets to print freeze_end);
//   - after the resume, one frame is grabbed and matched against the clip,
//     and reader 3 must see live (changing) frames with no freeze.
func TestFreezeAndResume(t *testing.T) {
	requireTools(t)
	const id = "CAM-F"
	s := newSim(t, 8, id)
	src := clipMD5s(t, s.clip)
	if len(src) != 8*clipFPS {
		t.Fatalf("clip has %d frames, want %d", len(src), 8*clipFPS)
	}
	requireRunning(t, s.op(t, id, "start"))
	url := s.mtx.rtspURL(id)
	waitReadable(t, url, 10*time.Second)
	reelSrc := s.mtx.readySource(t, id, "", 5*time.Second)

	r1 := startFF(t, "ffmpeg", freezeArgs(url, 12)...)
	s.mtx.waitReaders(t, id, 5*time.Second)

	var frozen camera.State
	req := map[string]any{"type": "frozen_video", "duration_seconds": 4}
	if code := s.call(t, http.MethodPost, "/api/v1/cameras/"+id+"/failures", req, &frozen); code != http.StatusOK {
		t.Fatalf("inject frozen_video: HTTP %d %+v", code, frozen)
	}
	if f := frozen.ActiveFailure; f == nil || f.Type != camera.FailureFrozenVideo || f.FrozenPositionSeconds == nil {
		t.Fatalf("inject reply: active_failure %+v", frozen.ActiveFailure)
	}

	// Reader 2 joins once the still publisher is up.
	stillSrc := s.mtx.readySource(t, id, reelSrc, 5*time.Second)
	r2 := startFF(t, "ffmpeg", freezeArgs(url, 12)...)

	// Resume: after 4 s the still is replaced by the reel at
	// reel_offset_seconds. Wait for both sides to see it: the camera state,
	// and MediaMTX's new publisher (else the grab could read the still).
	eventually(t, 8*time.Second, "freeze did not end", func() bool {
		return s.state(t, id).ActiveFailure == nil
	})
	s.mtx.readySource(t, id, stillSrc, 5*time.Second)

	// Bracket the grab with the reported position: the frame shown must be
	// where the simulator says the reel is, whenever the reader joins.
	before := s.state(t, id)
	requireRunning(t, before)
	if before.ReelStartedAt == nil || before.ReelOffsetSeconds == nil || before.PositionSeconds == nil {
		t.Fatalf("resumed camera lacks reel position fields: %+v", before)
	}
	got := grabFrameMD5(t, url, 5*time.Second)
	after := s.state(t, id)
	if after.ReelStartedAt == nil || !after.ReelStartedAt.Equal(*before.ReelStartedAt) ||
		after.ReelOffsetSeconds == nil || *after.ReelOffsetSeconds != *before.ReelOffsetSeconds || after.PositionSeconds == nil {
		t.Fatalf("publisher changed during the frame grab: before reel_started_at %v offset %v, after %v offset %v (status %s)",
			deref(before.ReelStartedAt), deref(before.ReelOffsetSeconds),
			deref(after.ReelStartedAt), deref(after.ReelOffsetSeconds), after.Status)
	}
	offset := *before.ReelOffsetSeconds
	// The spec's resume rule, end to end: floor((frozen position + 4 s) mod
	// the probed clip duration).
	cam, _ := s.fleet.Camera(id)
	frozenPos := *frozen.ActiveFailure.FrozenPositionSeconds
	if wantOff := int(math.Floor(math.Mod(frozenPos+4, cam.Config().DurationSeconds))); offset != wantOff {
		t.Errorf("reel_offset_seconds %d after the freeze; want floor((%.3f+4) mod %.3f) = %d",
			offset, frozenPos, cam.Config().DurationSeconds, wantOff)
	}

	// Both readers were cut off by a swap (or hit -t); they must be done.
	for i, r := range []*ffproc{r1, r2} {
		if !r.wait(10 * time.Second) {
			t.Errorf("reader %d still running 10s after the resume", i+1)
		}
	}
	logs := r1.stderr.String() + r2.stderr.String()
	if !strings.Contains(logs, "freeze_start") {
		t.Errorf("no reader reported freeze_start during the freeze\nreader 1:\n%s\nreader 2:\n%s",
			r1.stderr.String(), r2.stderr.String())
	}

	// The grabbed frame must be a clip frame in the window
	// [lo-1 s, hi+2 s], where lo/hi are position_seconds just before and
	// after the grab: -1 s is the spec's "trustworthy to about a second";
	// +2 s is that second plus one GOP (1 s), because a joining reader
	// decodes from the next keyframe, which -re's initial burst sends
	// slightly early. Positions and frame indexes wrap: the reel loops.
	dur := cam.Config().DurationSeconds
	lo := *before.PositionSeconds
	hi := lo + math.Mod(*after.PositionSeconds-lo+dur, dur) // unwrapped: hi >= lo
	n := len(src)
	first := int(math.Floor((lo - 1) * clipFPS))
	span := int(math.Ceil((hi+2)*clipFPS)) - first
	if span >= n {
		t.Fatalf("grab took too long (position %.3f -> %.3f) for the window to mean anything", lo, *after.PositionSeconds)
	}
	var matches []int
	ok := false
	for g, sum := range src {
		if sum != got {
			continue
		}
		matches = append(matches, g)
		if d := ((g-first)%n + n) % n; d <= span {
			ok = true
		}
	}
	if !ok {
		t.Errorf("frame grabbed after resume matches clip frames %v; want one in frames [%d, %d] mod %d (position %.3f..%.3f s, reel_offset_seconds %d)",
			matches, first, first+span, n, lo, hi, offset)
	}
	t.Logf("resume offset %ds; position %.3f..%.3f s, window frames [%d, %d]; grabbed frame matches clip frames %v",
		offset, lo, hi, first, first+span, matches)

	// Live again: frames change and freezedetect stays quiet.
	out, errOut, err := runFF(t, 10*time.Second, "ffmpeg", "-nostdin", "-hide_banner", "-rtsp_transport", "tcp",
		"-i", url, "-t", "3", "-vf", "freezedetect=n=0.001:d=2", "-pix_fmt", "yuv420p", "-f", "framemd5", "-")
	if err != nil {
		t.Fatalf("live reader after resume: %v\n%s", err, errOut)
	}
	distinct := map[string]bool{}
	for _, sum := range parseFrameMD5(out) {
		distinct[sum] = true
	}
	if strings.Contains(errOut, "freeze_start") || len(distinct) < 2*clipFPS {
		t.Errorf("not live after resume: %d distinct frames in 3 s (want >= %d), freeze_start reported: %v",
			len(distinct), 2*clipFPS, strings.Contains(errOut, "freeze_start"))
	}
}

// grabFrameMD5 reads one decoded frame from url and returns its MD5
// (yuv420p, like clipMD5s). It retries while the path is not readable yet.
// The decoder only outputs frames from a keyframe on, so the frame is never
// a half-decoded P-frame.
func grabFrameMD5(t *testing.T, url string, within time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		out, errOut, err := runFF(t, 5*time.Second, "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
			"-rtsp_transport", "tcp", "-i", url, "-frames:v", "1", "-pix_fmt", "yuv420p", "-f", "framemd5", "-")
		if sums := parseFrameMD5(out); err == nil && len(sums) == 1 {
			return sums[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("grab frame from %s: %v\n%s", url, err, errOut)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestShutdownLeavesNoFFmpeg cancels Fleet.Run (what the simulator does on
// Ctrl-C after StopAll, here without StopAll) and checks every publisher is
// gone: both reel publishers and the still publisher of a frozen camera.
func TestShutdownLeavesNoFFmpeg(t *testing.T) {
	requireTools(t)
	s := newSim(t, 4, "CAM-A", "CAM-B")
	s.fleetStart(t)
	var frozen camera.State
	req := map[string]any{"type": "frozen_video", "duration_seconds": 60}
	if code := s.call(t, http.MethodPost, "/api/v1/cameras/CAM-B/failures", req, &frozen); code != http.StatusOK {
		t.Fatalf("inject frozen_video: HTTP %d %+v", code, frozen)
	}

	var pids []int
	var states []camera.State
	if code := s.call(t, http.MethodGet, "/api/v1/cameras", nil, &states); code != http.StatusOK {
		t.Fatalf("list cameras: HTTP %d", code)
	}
	for _, st := range states {
		requireRunning(t, st)
		pids = append(pids, *st.PID)
	}
	// The private port appears in every publisher's output URL; this pattern
	// cannot match a publisher of the user's own setup on 8554.
	pattern := fmt.Sprintf("127.0.0.1:%d/", s.mtx.RTSPPort)
	if out, _ := exec.Command("pgrep", "-f", pattern).Output(); len(strings.Fields(string(out))) < len(pids) {
		t.Fatalf("pgrep -f %s found %q before shutdown; want at least the %d publishers %v", pattern, out, len(pids), pids)
	}

	s.stopRun()

	for _, pid := range pids {
		// Signal 0 checks existence only. Run reaps its children, so a
		// stopped publisher is fully gone (ESRCH), not a zombie.
		if err := syscall.Kill(pid, 0); err != syscall.ESRCH {
			t.Errorf("publisher pid %d still exists after shutdown (kill 0: %v)", pid, err)
		}
	}
	out, err := exec.Command("pgrep", "-fl", pattern).Output()
	if len(bytes.TrimSpace(out)) != 0 {
		t.Errorf("processes still use the private RTSP port after shutdown:\n%s", out)
	} else if ee, ok := err.(*exec.ExitError); !ok || ee.ExitCode() != 1 {
		t.Errorf("pgrep: %v (exit 1 means no match)", err)
	}
}
