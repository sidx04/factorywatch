package main_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"factorywatch/simulator/internal/testutil"
)

// startAndSignal starts the fake, waits for its log line (the earliest moment a
// test can know it started) and immediately sends SIGTERM. This used to race
// with signal-handler installation.
func startAndSignal(t *testing.T, mode string) (*exec.Cmd, chan error) {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "log")
	cmd := exec.Command(testutil.FakeFF(t), "-i", "x")
	cmd.Env = append(os.Environ(), "FAKEFF_LOG="+logPath, "FAKEFF_MODE="+mode)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if b, _ := os.ReadFile(logPath); strings.Contains(string(b), "\n") {
			break
		}
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatal("no log line")
		}
		time.Sleep(time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	return cmd, done
}

func TestRunExits255OnImmediateSIGTERM(t *testing.T) {
	_, done := startAndSignal(t, "run")
	select {
	case err := <-done:
		if ee, ok := err.(*exec.ExitError); !ok || ee.ExitCode() != 255 {
			t.Fatalf("err = %v, want exit 255", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not exit")
	}
}

func TestIgnoreTermSurvivesImmediateSIGTERM(t *testing.T) {
	cmd, done := startAndSignal(t, "ignore-term")
	select {
	case err := <-done:
		t.Fatalf("exited on SIGTERM: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	cmd.Process.Kill()
	<-done
}

func TestExitAfterExits255OnSIGTERMBeforeTimer(t *testing.T) {
	_, done := startAndSignal(t, "exit-after:5000:1")
	select {
	case err := <-done:
		if ee, ok := err.(*exec.ExitError); !ok || ee.ExitCode() != 255 {
			t.Fatalf("err = %v, want exit 255", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("exit-after swallowed SIGTERM")
	}
}

// TestGrab covers the frame-grab contract: every grab is logged, and
// FAKEFF_GRAB picks between writing the image, failing, and "succeeding"
// without an image.
func TestGrab(t *testing.T) {
	tests := []struct {
		mode      string
		wantErr   bool
		wantImage bool
	}{
		{"", false, true},
		{"fail", true, false},
		{"empty", false, false},
		{"slow:1", false, true},
	}
	for _, tt := range tests {
		t.Run("mode="+tt.mode, func(t *testing.T) {
			dir := t.TempDir()
			logPath, png := filepath.Join(dir, "log"), filepath.Join(dir, "f.png")
			cmd := exec.Command(testutil.FakeFF(t), "-ss", "1.500", "-i", "v.mp4", "-frames:v", "1", png)
			cmd.Env = append(os.Environ(), "FAKEFF_LOG="+logPath, "FAKEFF_GRAB="+tt.mode)
			if err := cmd.Run(); (err != nil) != tt.wantErr {
				t.Fatalf("run err = %v, wantErr %v", err, tt.wantErr)
			}
			if _, err := os.Stat(png); (err == nil) != tt.wantImage {
				t.Errorf("image written = %v, want %v", err == nil, tt.wantImage)
			}
			if b, _ := os.ReadFile(logPath); !strings.Contains(string(b), "-ss 1.500 -i v.mp4 -frames:v 1 "+png) {
				t.Errorf("log = %q, want the grab's args", b)
			}
		})
	}
}
