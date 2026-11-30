package publisher

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"factorywatch/simulator/internal/testutil"
)

func startFake(t *testing.T, mode string) *Process {
	t.Helper()
	t.Setenv("FAKEFF_MODE", mode)
	p, err := Start(testutil.FakeFF(t), []string{"-x"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Kill)
	return p
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// The fake installs its SIGTERM handler before its first stderr/log output,
// so tests that need "up" use stderr:1 and wait for that line.
func startUp(t *testing.T, mode string) *Process {
	p := startFake(t, mode)
	waitFor(t, func() bool { return len(p.Tail()) > 0 })
	return p
}

func TestStopGraceful(t *testing.T) {
	p := startUp(t, "stderr:1")
	start := time.Now()
	p.Stop(2 * time.Second)
	if d := time.Since(start); d > time.Second {
		t.Errorf("Stop took %v", d)
	}
	if p.ExitCode() != 255 {
		t.Errorf("exit = %d, want 255", p.ExitCode())
	}
	if !closed(p.Done()) {
		t.Error("Done not closed")
	}
	// Repeated calls after exit must be harmless.
	p.Stop(time.Second)
	p.Kill()
}

func TestStopEscalatesToKill(t *testing.T) {
	p := startFake(t, "ignore-term")
	time.Sleep(200 * time.Millisecond) // let the fake install its handler
	start := time.Now()
	p.Stop(300 * time.Millisecond)
	d := time.Since(start)
	if d < 300*time.Millisecond || d > 1500*time.Millisecond {
		t.Errorf("Stop took %v", d)
	}
	if p.ExitCode() != -1 {
		t.Errorf("exit = %d, want -1", p.ExitCode())
	}
}

func TestExitCodeAndTail(t *testing.T) {
	p := startFake(t, "stderr:3")
	waitFor(t, func() bool { return len(p.Tail()) == 3 })
	p.Stop(2 * time.Second)
	if n := len(p.Tail()); n != 3 {
		t.Errorf("tail lines = %d, want 3", n)
	}

	p2 := startFake(t, "exit:3")
	<-p2.Done()
	if p2.ExitCode() != 3 {
		t.Errorf("exit = %d, want 3", p2.ExitCode())
	}
}

func TestStartSetsOwnProcessGroup(t *testing.T) {
	p := startFake(t, "run")
	pgid, err := syscall.Getpgid(p.PID())
	if err != nil || pgid != p.PID() {
		t.Errorf("pgid = %d, err = %v, want %d", pgid, err, p.PID())
	}
}

func TestGrabFrame(t *testing.T) {
	ff := testutil.FakeFF(t)
	png := filepath.Join(t.TempDir(), "f.png")
	if err := GrabFrame(context.Background(), ff, "/v/a.mp4", 1.5, png); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(png); err != nil {
		t.Error(err)
	}
	t.Setenv("FAKEFF_GRAB", "fail")
	if err := GrabFrame(context.Background(), ff, "/v/a.mp4", 1.5, png); err == nil {
		t.Error("want error")
	}
}
