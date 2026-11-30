// Package camera supervises one simulated camera: a single goroutine (Run)
// owns the camera's FFmpeg publisher process and its runtime state, and the
// public methods talk to it by message passing.
package camera

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/config"
)

var (
	// ErrConflict means the command is not valid in the camera's current
	// status (HTTP 409). Always wrapped with a reason, e.g. "conflict: already running".
	ErrConflict = errors.New("conflict")
	// ErrInvalid means request validation failed (HTTP 422).
	ErrInvalid = errors.New("invalid")
	// ErrClosed means the camera's Run loop has returned, so no command can
	// be processed any more. Without it a late call would block forever.
	ErrClosed = errors.New("camera loop has stopped")
)

// Counters are fleet-wide publisher statistics.
//
// Cameras share one *Counters; atomics let many camera goroutines
// update it without a mutex.
// It must not be copied after first use (atomics are not copyable),
// hence the pointer in CameraOptions.
type Counters struct {
	Starts, Stops, UnexpectedExits, AutoRestarts atomic.Int64
}

// CameraOptions are the per-camera settings that come from the simulator (not the
// camera's own config entry).
type CameraOptions struct {
	FFmpegPath, RTSPURL, Transport string
	ShutdownTimeout, StartupGrace  time.Duration
	Restart                        config.RestartPolicy
	TempDir                        string // owned by the fleet
	Counters                       *Counters
	Logger                         *log.Logger
}

// Camera is the handle the fleet and API use. All mutable runtime state is
// owned by the Run goroutine (see loop.go); the only shared field is the
// published snapshot, read atomically.
type Camera struct {
	cfg  config.Camera
	opts CameraOptions
	log  *log.Logger

	// cmds is unbuffered: a send completes only when the loop has taken the
	// command, so commands are handled strictly one at a time, in order.
	cmds    chan command
	runDone chan struct{} // closed when Run returns

	// snap holds the latest immutable State. atomic.Pointer gives readers a
	// lock-free, never-blocking view even while the loop is busy stopping.
	snap atomic.Pointer[State]

	// onPublish, if set, sees every snapshot the loop publishes. Tests only
	// (nil in production): it makes a snapshot that lives for microseconds
	// observable. Set before Run starts; only the loop goroutine calls it.
	onPublish func(State)
}

// New creates a stopped camera. Call Run (in its own goroutine) before
// sending it commands.
func New(cfg config.Camera, opts CameraOptions) *Camera {
	if opts.Counters == nil {
		opts.Counters = &Counters{}
	}
	if opts.Logger == nil {
		opts.Logger = log.Default()
	}
	c := &Camera{
		cfg:     cfg,
		opts:    opts,
		log:     opts.Logger.With("camera", cfg.ID),
		cmds:    make(chan command),
		runDone: make(chan struct{}),
	}
	c.snap.Store(&State{
		ID: cfg.ID, FactoryID: cfg.FactoryID, WorkstationID: cfg.WorkstationID,
		Status: Stopped, RTSPURL: opts.RTSPURL, VideoPath: cfg.VideoPath,
		reelDuration: cfg.DurationSeconds,
	})
	return c
}

// Start launches the reel publisher at offset 0 and returns once the camera
// is running or failed. A camera that failed to come up is a valid result
// (nil error); only starting/running/stopping gives ErrConflict.
func (c *Camera) Start(ctx context.Context) (State, error) {
	return c.do(ctx, command{kind: cmdStart})
}

// Stop any process and leaves the camera stopped.
func (c *Camera) Stop(ctx context.Context) (State, error) {
	return c.do(ctx, command{kind: cmdStop})
}

// Restart is Stop then Start, from any status.
func (c *Camera) Restart(ctx context.Context) (State, error) {
	return c.do(ctx, command{kind: cmdRestart})
}

// State returns the latest snapshot. It never waits for the loop.
func (c *Camera) State() State { return c.snap.Load().At(time.Now()) }

// Config returns the camera's immutable configuration.
func (c *Camera) Config() config.Camera { return c.cfg }

// do sends cmd to the loop and waits for its reply.
//
// If ctx ends first we return ctx.Err() but the command keeps running in the
// loop: an HTTP client hanging up mid-stop must not leave a half-stopped
// camera. The reply channel has buffer 1 so the loop's eventual send
// succeeds even though nobody is listening any more.
func (c *Camera) do(ctx context.Context, cmd command) (State, error) {
	cmd.reply = make(chan result, 1)
	select {
	case c.cmds <- cmd:
	case <-ctx.Done():
		return c.State(), ctx.Err()
	case <-c.runDone:
		return c.State(), ErrClosed
	}
	select {
	case r := <-cmd.reply:
		return r.state, r.err
	case <-ctx.Done():
		return c.State(), ctx.Err()
	case <-c.runDone:
		// The loop answers every accepted command before Run returns, so a
		// reply may be waiting; select picks randomly among ready cases, so
		// check for it explicitly before reporting ErrClosed.
		select {
		case r := <-cmd.reply:
			return r.state, r.err
		default:
			return c.State(), ErrClosed
		}
	}
}
