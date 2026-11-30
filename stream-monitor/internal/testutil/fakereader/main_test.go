package main_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"factorywatch/stream-monitor/internal/testutil"
)

// run starts the fake with a 32x18 frame size and the given extra env,
// and returns stdout, stderr and the exit code.
func run(t *testing.T, url string, env ...string) (stdout, stderr []byte, code int) {
	t.Helper()
	cmd := exec.Command(testutil.FakeReader(t), "-rtsp_transport", "tcp", "-i", url,
		"-an", "-vf", "fps=2,scale=32:18,format=gray", "-f", "rawvideo", "pipe:1")
	cmd.Env = append(os.Environ(), "FAKEREADER_MODE=", "FAKEREADER_MODE_FILE=", "FAKEREADER_MODE_DIR=", "FAKEREADER_LOG=", "FAKEREADER_INTERVAL_MS=5")
	cmd.Env = append(cmd.Env, env...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	var ee *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &ee):
		code = ee.ExitCode()
	default:
		t.Fatal(err)
	}
	return out.Bytes(), errb.Bytes(), code
}

func TestFakeChanging(t *testing.T) {
	out, _, code := run(t, "rtsp://x/CAM-001", "FAKEREADER_MODE=frames-then-exit:3:0")
	if code != 0 || len(out) != 3*576 {
		t.Fatalf("code %d, %d bytes; want 0 and %d", code, len(out), 3*576)
	}
	for k, want := range []byte{0, 10, 20} {
		f := out[k*576 : (k+1)*576]
		if f[0] != want || f[575] != want {
			t.Errorf("frame %d starts %d ends %d, want all %d", k, f[0], f[575], want)
		}
	}
}

func TestFakeExitCode(t *testing.T) {
	_, errOut, code := run(t, "rtsp://x/CAM-001", "FAKEREADER_MODE=exit:1")
	if code != 1 || !strings.Contains(string(errOut), "Server returned 404 Not Found") {
		t.Fatalf("code %d stderr %q", code, errOut)
	}
}

func TestFakePartial(t *testing.T) {
	out, _, code := run(t, "rtsp://x/CAM-001", "FAKEREADER_MODE=partial")
	if code != 1 || len(out) != 576+288 {
		t.Fatalf("code %d, %d bytes; want 1 and %d", code, len(out), 576+288)
	}
}

func TestFakeModeDir(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "CAM-002"), []byte("exit:3\nexit:4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	env := []string{"FAKEREADER_MODE_DIR=" + dir, "FAKEREADER_MODE=frames-then-exit:1:0"}
	if _, _, code := run(t, "rtsp://x/CAM-002", env...); code != 3 {
		t.Fatalf("first CAM-002 start: code %d, want 3", code)
	}
	if _, _, code := run(t, "rtsp://x/CAM-002", env...); code != 4 {
		t.Fatalf("second CAM-002 start: code %d, want 4 (lines are popped)", code)
	}
	if _, _, code := run(t, "rtsp://x/CAM-002", env...); code != 0 {
		t.Fatalf("CAM-002 with empty file: code %d, want FAKEREADER_MODE (0)", code)
	}
	if out, _, code := run(t, "rtsp://x/CAM-001", env...); code != 0 || len(out) != 576 {
		t.Fatalf("CAM-001 (no file): code %d, %d bytes", code, len(out))
	}
}

func TestFakeLogsStart(t *testing.T) {
	log := filepath.Join(t.TempDir(), "starts.log")
	run(t, "rtsp://x/CAM-007", "FAKEREADER_MODE=exit:0", "FAKEREADER_LOG="+log)
	b, err := os.ReadFile(log)
	if err != nil || !strings.Contains(string(b), "rtsp://x/CAM-007") {
		t.Fatalf("log %q err %v", b, err)
	}
}
