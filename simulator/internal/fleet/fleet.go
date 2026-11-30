// Package fleet owns the set of simulated cameras: it creates them from the
// config, runs their loops, and implements the fleet-wide operations
// (StartAll / StopAll) and the counters behind /health.
package fleet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/camera"
	"factorywatch/simulator/internal/config"
)

// Result is the outcome of a fleet operation for one camera.
type Result struct {
	ID     string        `json:"id"`
	OK     bool          `json:"ok"`
	Status camera.Status `json:"status"`
	Error  string        `json:"error,omitempty"`
}

// Health is the fleet part of the /health body. The API adds "status" and
// "uptime_seconds" around it.
//
// Counter definitions (all fleet-wide, since process start):
//   - starts: publisher processes launched (reel and freeze still publishers,
//     auto-restarts included); frame-grab helpers are not counted.
//   - stops: publisher processes the simulator ended on purpose: Stop,
//     Restart, injected disconnect/interruption AND injected publisher_crash
//     (the simulator kills it itself), plus shutdown. Never an unexpected exit.
//   - unexpected_exits: publisher exits nobody asked for (real crashes, a
//     bad start such as MediaMTX being down).
//   - auto_restarts: restarts fired by the restart policy.
//
// Cameras in "stopping" are counted under "stopped" because /health has only
// four status buckets; active_processes still shows their live process.
type Health struct {
	Cameras struct {
		Configured int `json:"configured"`
		Running    int `json:"running"`
		Starting   int `json:"starting"`
		Stopped    int `json:"stopped"`
		Failed     int `json:"failed"`
	} `json:"cameras"`
	Publishers struct {
		ActiveProcesses int   `json:"active_processes"`
		Starts          int64 `json:"starts"`
		Stops           int64 `json:"stops"`
		UnexpectedExits int64 `json:"unexpected_exits"`
		AutoRestarts    int64 `json:"auto_restarts"`
	} `json:"publishers"`
	Fleet struct {
		LastStartMS int64 `json:"last_start_ms"`
		LastStopMS  int64 `json:"last_stop_ms"`
	} `json:"fleet"`
}

// Fleet holds the cameras in config order.
type Fleet struct {
	cfg      *config.Config
	log      *log.Logger
	tempDir  string
	counters *camera.Counters
	cameras  []*camera.Camera
	byID     map[string]*camera.Camera

	// Durations of the most recent StartAll/StopAll call, in ms. Atomics
	// because HTTP handlers and /health read them concurrently.
	lastStartMS, lastStopMS atomic.Int64
}

// New creates the cameras (all stopped) and the shared temp dir. Call Run to
// start their loops.
func New(cfg *config.Config, logger *log.Logger) (*Fleet, error) {
	if logger == nil {
		logger = log.Default()
	}
	dir, err := os.MkdirTemp("", "factorywatch-sim-*")
	if err != nil {
		return nil, fmt.Errorf("create temp dir: %w", err)
	}
	f := &Fleet{
		cfg: cfg, log: logger, tempDir: dir,
		counters: &camera.Counters{},
		byID:     make(map[string]*camera.Camera, len(cfg.Cameras)),
	}
	for _, cc := range cfg.Cameras {
		c := camera.New(cc, camera.CameraOptions{
			FFmpegPath:      cfg.Simulator.FFmpegPath,
			RTSPURL:         cfg.RTSPURL(cc),
			Transport:       cfg.MediaMTX.Transport,
			ShutdownTimeout: config.Seconds(cfg.Simulator.ShutdownTimeoutSeconds),
			StartupGrace:    config.Seconds(cfg.Simulator.StartupGraceSeconds),
			Restart:         cfg.RestartPolicy,
			TempDir:         dir,
			Counters:        f.counters, // one shared set: /health reports fleet totals
			Logger:          logger,
		})
		f.cameras = append(f.cameras, c)
		f.byID[cc.ID] = c
	}
	return f, nil
}

// Run starts every camera's loop and blocks until all have returned (ctx
// cancelled; each loop stops its own process on the way out), then removes
// the temp dir.
func (f *Fleet) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, c := range f.cameras {
		wg.Go(func() {
			c.Run(ctx)
		})
	}
	wg.Wait()
	if err := os.RemoveAll(f.tempDir); err != nil {
		f.log.Warn("remove temp dir", "dir", f.tempDir, "err", err)
	}
}

// Camera looks a camera up by ID.
func (f *Fleet) Camera(id string) (*camera.Camera, bool) { c, ok := f.byID[id]; return c, ok }

// Cameras returns the cameras in config order (a copy of the slice).
func (f *Fleet) Cameras() []*camera.Camera { return append([]*camera.Camera(nil), f.cameras...) }

// forEach runs fn on every camera in cameras concurrently, with at most limit in
// flight (limit <= 0 means unlimited), and returns results in input order.
// The buffered channel is a counting semaphore: send acquires a slot (blocks
// when full), receive releases it.
func forEach(ctx context.Context, cameras []*camera.Camera, limit int, fn func(*camera.Camera) Result) []Result {
	if limit <= 0 {
		limit = len(cameras)
	}
	sem := make(chan struct{}, limit)
	results := make([]Result, len(cameras))
	var wg sync.WaitGroup
	for i, c := range cameras {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				s := c.State()
				results[i] = Result{ID: c.Config().ID, Status: s.Status, Error: ctx.Err().Error()}
				return
			}
			results[i] = fn(c) // each goroutine writes only its own index: no lock needed
		}()
	}
	wg.Wait()
	return results
}

// StartAll starts every enabled camera, at most startup_concurrency at a time.
// A camera that is already starting/running counts as ok. Disabled cameras
// are skipped (and absent from the results). It never stops at the first
// failure.
func (f *Fleet) StartAll(ctx context.Context) []Result {
	began := time.Now()
	var enabled []*camera.Camera
	for _, c := range f.cameras {
		if c.Config().Enabled {
			enabled = append(enabled, c)
		}
	}
	res := forEach(ctx, enabled, f.cfg.Simulator.StartupConcurrency, func(c *camera.Camera) Result {
		s, err := c.Start(ctx)
		r := Result{ID: c.Config().ID, Status: s.Status}
		switch {
		case err == nil && s.Status == camera.Failed:
			r.Error = "failed to start"
			if s.LastError != nil {
				r.Error = *s.LastError
			}
		case err == nil:
			r.OK = true
		case errors.Is(err, camera.ErrConflict) && (s.Status == camera.Running || s.Status == camera.Starting):
			r.OK = true // already up: the goal state holds
		default:
			r.Error = err.Error()
		}
		return r
	})
	f.lastStartMS.Store(time.Since(began).Milliseconds())
	return res
}

// StopAll stops every camera concurrently (Stop is idempotent).
func (f *Fleet) StopAll(ctx context.Context) []Result {
	began := time.Now()
	res := forEach(ctx, f.cameras, 0, func(c *camera.Camera) Result {
		s, err := c.Stop(ctx)
		r := Result{ID: c.Config().ID, Status: s.Status, OK: err == nil}
		if err != nil {
			r.Error = err.Error()
		}
		return r
	})
	f.lastStopMS.Store(time.Since(began).Milliseconds())
	return res
}

// Health summarises the fleet from lock-free snapshots; it never waits on a
// camera loop.
func (f *Fleet) Health() Health {
	var h Health
	h.Cameras.Configured = len(f.cameras)
	for _, c := range f.cameras {
		s := c.State()
		switch s.Status {
		case camera.Running:
			h.Cameras.Running++
		case camera.Starting:
			h.Cameras.Starting++
		case camera.Failed:
			h.Cameras.Failed++
		default: // stopped, stopping
			h.Cameras.Stopped++
		}
		if s.PID != nil {
			h.Publishers.ActiveProcesses++
		}
	}
	h.Publishers.Starts = f.counters.Starts.Load()
	h.Publishers.Stops = f.counters.Stops.Load()
	h.Publishers.UnexpectedExits = f.counters.UnexpectedExits.Load()
	h.Publishers.AutoRestarts = f.counters.AutoRestarts.Load()
	h.Fleet.LastStartMS = f.lastStartMS.Load()
	h.Fleet.LastStopMS = f.lastStopMS.Load()
	return h
}
