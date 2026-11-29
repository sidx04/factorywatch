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

// FakeFF returns the path of a compiled fake ffmpeg/ffprobe binary.
// It is built once per test binary process (sync.Once) so dozens of tests
// don't each pay for a `go build`. The source dir is found relative to this
// file with runtime.Caller, so it works whatever package's tests call it.
func FakeFF(t testing.TB) string {
	t.Helper()
	buildOnce.Do(func() {
		_, thisFile, _, _ := runtime.Caller(0)
		srcDir := filepath.Join(filepath.Dir(thisFile), "fakeff")
		// MkdirTemp (not t.TempDir) because the binary outlives any single test.
		dir, err := os.MkdirTemp("", "fakeff-")
		if err != nil {
			buildErr = err
			return
		}
		out := filepath.Join(dir, "fakeff")
		cmd := exec.Command("go", "build", "-o", out, srcDir)
		if b, err := cmd.CombinedOutput(); err != nil {
			buildErr = &buildError{err: err, out: string(b)}
			return
		}
		// Warm-up: run the brand-new binary once (ffprobe mode, which exits at
		// once) before any test sees it. On macOS the first exec of a freshly
		// written executable can take a second or more (code-signature and
		// security checks); without this, that delay landed inside whichever
		// timed test happened to start the fake first and made it flaky.
		if b, err := exec.Command(out, "-show_entries", "x").CombinedOutput(); err != nil {
			buildErr = &buildError{err: err, out: "warm-up run: " + string(b)}
			return
		}
		fakePath = out
	})
	if buildErr != nil {
		t.Fatalf("building fakeff: %v", buildErr)
	}
	return fakePath
}

type buildError struct {
	err error
	out string
}

func (e *buildError) Error() string { return e.err.Error() + "\n" + e.out }
