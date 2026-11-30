package integration

import (
	"net"
	"os/exec"
	"testing"
)

// Ports of the user's own MediaMTX/simulator setup:
// 8000: simulator API
// 8001: UDP RTP
// 8554: RTSP
// 9997:MediaMTX API
//
// A test must not bind to these.
var reservedPorts = map[int]bool{8554: true, 8000: true, 8001: true, 9997: true}

// requireTools skips the test under -short or when a tool is missing, so
// `go test -short ./...` (and machines without MediaMTX) stay green.
func requireTools(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test: skipped with -short")
	}
	for _, tool := range []string{"mediamtx", "ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("integration test: %s not on PATH", tool)
		}
	}
}

// freePort asks the kernel for an unused TCP port on 127.0.0.1 (port 0 means
// "pick one"), then releases it for MediaMTX to bind. There is a small window
// in which another process could take it; startMediaMTX would then fail its
// readiness check with MediaMTX's log in the error, not hang.
func freePort(t *testing.T) int {
	t.Helper()
	for {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("free port: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()
		if !reservedPorts[port] {
			return port
		}
	}
}
