package ingestion

import (
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"factorywatch/stream-monitor/internal/testutil"
)

const size = 32 * 18

// startFake runs the fake reader in mode with frames every intervalMS.
// Tests that use it must not run in parallel (t.Setenv).
func startFake(t *testing.T, mode string, intervalMS int) *Reader {
	t.Helper()
	t.Setenv("FAKEREADER_MODE", mode)
	t.Setenv("FAKEREADER_MODE_FILE", "")
	t.Setenv("FAKEREADER_MODE_DIR", "")
	t.Setenv("FAKEREADER_LOG", "")
	t.Setenv("FAKEREADER_INTERVAL_MS", strconv.Itoa(intervalMS))
	r, err := Start(testutil.FakeReader(t), Args("rtsp://x/CAM-T", 2, 32, 18), size)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Kill)
	return r
}

func recv(t *testing.T, r *Reader, within time.Duration) Frame {
	t.Helper()
	select {
	case f := <-r.Frames():
		return f
	case <-time.After(within):
		t.Fatal("no frame")
		return Frame{}
	}
}

func waitDone(t *testing.T, r *Reader, within time.Duration) {
	t.Helper()
	select {
	case <-r.Done():
	case <-time.After(within):
		t.Fatal("reader did not finish")
	}
}

func TestReaderDeliversFrames(t *testing.T) {
	r := startFake(t, "changing", 20)
	var prev time.Time
	for i := 0; i < 3; i++ {
		f := recv(t, r, 2*time.Second)
		if len(f.Pixels) != size {
			t.Fatalf("frame of %d bytes", len(f.Pixels))
		}
		if !f.At.After(prev) {
			t.Fatalf("frame times not increasing")
		}
		prev = f.At
	}
	if r.PID() <= 0 {
		t.Fatal("no PID")
	}
}

func TestReaderLatestFrameWins(t *testing.T) {
	r := startFake(t, "changing", 5)
	recv(t, r, 2*time.Second) // running
	idleFrom := time.Now()
	time.Sleep(200 * time.Millisecond) // consumer too slow
	if n := len(r.Frames()); n != 1 {
		t.Fatalf("channel holds %d frames, want 1", n)
	}
	if r.Dropped() == 0 {
		t.Fatal("Dropped() = 0, want old frames replaced")
	}
	f := recv(t, r, time.Second)
	if f.At.Sub(idleFrom) < 150*time.Millisecond {
		t.Fatalf("got a frame from %v into the idle time: the oldest frame was kept, not the latest", f.At.Sub(idleFrom))
	}
}

func TestReaderDropsPartialFrame(t *testing.T) {
	r := startFake(t, "partial", 5)
	recv(t, r, 2*time.Second)
	waitDone(t, r, 2*time.Second)
	select {
	case f := <-r.Frames():
		t.Fatalf("partial frame delivered (%d bytes)", len(f.Pixels))
	default:
	}
	if r.ExitCode() != 1 {
		t.Fatalf("exit code %d, want 1", r.ExitCode())
	}
}

func TestReaderExitReason(t *testing.T) {
	r := startFake(t, "exit:1", 5)
	waitDone(t, r, 2*time.Second)
	if !strings.Contains(r.LastLine(), "404 Not Found") {
		t.Fatalf("LastLine %q", r.LastLine())
	}
	if r.ExitCode() != 1 || len(r.Tail()) == 0 {
		t.Fatalf("code %d tail %q", r.ExitCode(), r.Tail())
	}
}

func TestReaderStopGraceful(t *testing.T) {
	r := startFake(t, "changing", 20)
	recv(t, r, 2*time.Second)
	t0 := time.Now()
	r.Stop(2 * time.Second)
	if d := time.Since(t0); d > time.Second {
		t.Fatalf("Stop took %v", d)
	}
	if r.ExitCode() != 255 {
		t.Fatalf("exit code %d, want 255 (SIGTERM, like ffmpeg)", r.ExitCode())
	}
}

func TestReaderStopKillsStubborn(t *testing.T) {
	r := startFake(t, "ignore-term", 20)
	recv(t, r, 2*time.Second)
	pid := r.PID()
	t0 := time.Now()
	r.Stop(300 * time.Millisecond)
	if d := time.Since(t0); d > 1500*time.Millisecond {
		t.Fatalf("Stop took %v", d)
	}
	if err := syscall.Kill(pid, 0); err == nil {
		t.Fatal("process still exists after Stop")
	}
	if r.ExitCode() != -1 {
		t.Fatalf("exit code %d, want -1 (killed by signal)", r.ExitCode())
	}
}

func TestReaderStopIdempotent(t *testing.T) {
	r := startFake(t, "changing", 20)
	r.Stop(time.Second)
	r.Stop(time.Second)
	r.Kill()
}

func TestStartMissingBinary(t *testing.T) {
	if _, err := Start("/nonexistent/ffmpeg", Args("rtsp://x/y", 2, 32, 18), size); err == nil {
		t.Fatal("want error")
	}
}
