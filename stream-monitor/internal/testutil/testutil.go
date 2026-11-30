// Package testutil holds helpers shared by tests in several packages.
package testutil

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
)

var (
	buildOnce sync.Once
	fakePath  string
	buildErr  error
)

// FakeReader returns the path of the compiled fake FFmpeg reader
// (see fakereader/main.go for its contract). It is built once per test
// binary (sync.Once). The source dir is found relative to this file with
// runtime.Caller, so any package's tests can call it.
func FakeReader(t testing.TB) string {
	t.Helper()
	buildOnce.Do(func() {
		_, thisFile, _, _ := runtime.Caller(0)
		srcDir := filepath.Join(filepath.Dir(thisFile), "fakereader")
		// MkdirTemp (not t.TempDir) because the binary outlives any single test.
		dir, err := os.MkdirTemp("", "fakereader-")
		if err != nil {
			buildErr = err
			return
		}
		out := filepath.Join(dir, "fakereader")
		if b, err := exec.Command("go", "build", "-o", out, srcDir).CombinedOutput(); err != nil {
			buildErr = &buildError{err: err, out: string(b)}
			return
		}
		// Warm-up run: on macOS the first exec of a freshly written binary
		// can take a second or more (signature checks). Pay it here, not
		// inside a timed test.
		warm := exec.Command(out, "-i", "rtsp://warm-up/x", "-vf", "fps=2,scale=1:1,format=gray")
		warm.Env = append(os.Environ(), "FAKEREADER_MODE=exit:0", "FAKEREADER_MODE_FILE=", "FAKEREADER_MODE_DIR=", "FAKEREADER_LOG=")
		if b, err := warm.CombinedOutput(); err != nil {
			buildErr = &buildError{err: err, out: "warm-up run: " + string(b)}
			return
		}
		fakePath = out
	})
	if buildErr != nil {
		t.Fatalf("building fakereader: %v", buildErr)
	}
	return fakePath
}

type buildError struct {
	err error
	out string
}

func (e *buildError) Error() string { return e.err.Error() + "\n" + e.out }
