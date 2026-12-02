package state

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"factorywatch/stream-monitor/internal/config"
	"factorywatch/stream-monitor/internal/events"
	"factorywatch/stream-monitor/internal/health"
	"factorywatch/stream-monitor/internal/testutil"
)

// eventLog collects events from all cameras.
type eventLog struct {
	mu sync.Mutex
	es []events.Event
}

func (l *eventLog) emit(e events.Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.es = append(l.es, e)
}

func (l *eventLog) states(camera string) []health.State {
	l.mu.Lock()
	defer l.mu.Unlock()
	var s []health.State
	for _, e := range l.es {
		if e.CameraID == camera {
			s = append(s, e.HealthState)
		}
	}
	return s
}

func has(s []health.State, want health.State) bool {
	for _, x := range s {
		if x == want {
			return true
		}
	}
	return false
}

// TestMonitorIsolation: one camera failing never affects another.
func TestMonitorIsolation(t *testing.T) {
	path := testutil.FakeReader(t)
	dir := t.TempDir()
	// Per-camera modes: CAM-001 fails every start; CAM-002 has no file and
	// uses the default, changing.
	if err := os.WriteFile(filepath.Join(dir, "CAM-001"), []byte(strings.Repeat("exit:1\n", 50)), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKEREADER_MODE", "changing")
	t.Setenv("FAKEREADER_MODE_FILE", "")
	t.Setenv("FAKEREADER_MODE_DIR", dir)
	t.Setenv("FAKEREADER_LOG", "")
	t.Setenv("FAKEREADER_INTERVAL_MS", "20")

	cfg := config.Defaults()
	cfg.Monitor.FFmpegPath = path
	cfg.Monitor.ShutdownTimeoutSeconds = 1
	cfg.Health = config.Health{
		FreshnessTimeoutSeconds: 0.4,
		DisconnectGraceSeconds:  0.25,
		FrozenWindowSeconds:     0.4,
		FrozenThreshold:         0.05,
		RecoverySamples:         3,
	}
	cfg.Reconnect = config.Reconnect{FastRetrySeconds: 0.025, BackoffSeconds: []float64{0.05, 0.1}, JitterFraction: 0}
	cfg.Cameras = []config.Camera{
		{ID: "CAM-001", RTSPURL: "rtsp://test/CAM-001"},
		{ID: "CAM-002", RTSPURL: "rtsp://test/CAM-002"},
	}

	var log eventLog
	m := NewMonitor(&cfg, log.emit, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { m.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Monitor.Run did not return")
		}
	})

	waitUntil(t, "CAM-001 DISCONNECTED and CAM-002 HEALTHY", 3*time.Second, func() bool {
		return has(log.states("CAM-001"), health.Disconnected) && has(log.states("CAM-002"), health.Healthy)
	})
	time.Sleep(time.Second) // CAM-001 keeps failing meanwhile
	if s := log.states("CAM-002"); len(s) != 1 || s[0] != health.Healthy {
		t.Fatalf("CAM-002 events %v, want only HEALTHY", s)
	}

	snaps := m.Snapshots()
	if len(snaps) != 2 || snaps[0].CameraID != "CAM-001" || snaps[1].CameraID != "CAM-002" {
		t.Fatalf("snapshots %+v, want config order", snaps)
	}
	if s, ok := m.Get("CAM-002"); !ok || s.HealthState != health.Healthy {
		t.Fatalf("Get(CAM-002) = %+v, %v", s, ok)
	}
	if s, ok := m.Get("CAM-001"); !ok || s.HealthState != health.Disconnected {
		t.Fatalf("Get(CAM-001) = %+v, %v", s, ok)
	}
	if _, ok := m.Get("CAM-999"); ok {
		t.Fatal("Get(CAM-999) should be false")
	}
	by := m.ByState()
	if by[health.Disconnected] != 1 || by[health.Healthy] != 1 {
		t.Fatalf("ByState %v", by)
	}
	if len(by) != len(health.AllStates) {
		t.Fatalf("ByState %v should list every state (zeros included)", by)
	}
	if pids := m.ReaderPIDs(); len(pids) == 0 {
		t.Fatal("ReaderPIDs empty: CAM-002's reader is running")
	}

	cancel()
	<-done
	if pids := m.ReaderPIDs(); len(pids) != 0 {
		t.Fatalf("ReaderPIDs %v after Run returned", pids)
	}
}
