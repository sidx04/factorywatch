package state

import (
	"context"
	"sync"
	"time"

	"github.com/charmbracelet/log"

	"factorywatch/stream-monitor/internal/config"
	"factorywatch/stream-monitor/internal/events"
	"factorywatch/stream-monitor/internal/health"
)

// Tick is how often each watcher checks time-based conditions (STALE,
// DISCONNECTED, FROZEN) when no frame arrives.
const Tick = 250 * time.Millisecond

// Monitor holds one watcher per configured camera.
type Monitor struct {
	watchers []*Watcher // config order
	byID     map[string]*Watcher
}

// NewMonitor builds one watcher per camera from a validated config. emit
// must not block (Sender.Enqueue). logger nil: discard.
func NewMonitor(cfg *config.StreamMonitorConfig, emit func(events.Event), logger *log.Logger) *Monitor {
	backoff := make([]time.Duration, len(cfg.Reconnect.BackoffSeconds))
	for i, s := range cfg.Reconnect.BackoffSeconds {
		backoff[i] = config.Seconds(s)
	}
	params := health.Params{
		Freshness:       config.Seconds(cfg.Health.FreshnessTimeoutSeconds),
		Grace:           config.Seconds(cfg.Health.DisconnectGraceSeconds),
		FrozenWindow:    config.Seconds(cfg.Health.FrozenWindowSeconds),
		Threshold:       cfg.Health.FrozenThreshold,
		RecoverySamples: cfg.Health.RecoverySamples,
	}
	m := &Monitor{byID: make(map[string]*Watcher, len(cfg.Cameras))}
	for _, cam := range cfg.Cameras {
		var l *log.Logger
		if logger != nil {
			l = logger.With("camera_id", cam.ID)
		}
		w := NewWatcher(Options{
			Camera:      cam,
			FFmpegPath:  cfg.Monitor.FFmpegPath,
			FPS:         cfg.Sampling.FPS,
			Width:       cfg.Sampling.Width,
			Height:      cfg.Sampling.Height,
			Params:      params,
			FastRetry:   config.Seconds(cfg.Reconnect.FastRetrySeconds),
			Backoff:     backoff,
			Jitter:      cfg.Reconnect.JitterFraction,
			Tick:        Tick,
			StopTimeout: config.Seconds(cfg.Monitor.ShutdownTimeoutSeconds),
			Emit:        emit,
			Logger:      l,
		})
		m.watchers = append(m.watchers, w)
		m.byID[cam.ID] = w
	}
	return m
}

// Run runs every watcher and returns when all have returned (each has
// stopped and reaped its reader).
func (m *Monitor) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, w := range m.watchers {
		wg.Go(func() { w.Run(ctx) })
	}
	wg.Wait()
}

// Snapshots returns every camera's latest snapshot, in config order.
func (m *Monitor) Snapshots() []Snapshot {
	out := make([]Snapshot, len(m.watchers))
	for i, w := range m.watchers {
		out[i] = w.Snapshot()
	}
	return out
}

func (m *Monitor) Get(id string) (Snapshot, bool) {
	w, ok := m.byID[id]
	if !ok {
		return Snapshot{}, false
	}
	return w.Snapshot(), true
}

// ByState counts cameras per state; every state is present (zeros too).
func (m *Monitor) ByState() map[health.State]int {
	out := make(map[health.State]int, len(health.AllStates))
	for _, s := range health.AllStates {
		out[s] = 0
	}
	for _, w := range m.watchers {
		out[w.Snapshot().HealthState]++
	}
	return out
}

// ReaderPIDs lists the PIDs of running readers (for the force-kill path).
func (m *Monitor) ReaderPIDs() []int {
	var out []int
	for _, w := range m.watchers {
		if pid := w.ReaderPID(); pid != 0 {
			out = append(out, pid)
		}
	}
	return out
}
