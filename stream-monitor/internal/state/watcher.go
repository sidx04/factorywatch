package state

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/charmbracelet/log"

	"factorywatch/stream-monitor/internal/config"
	"factorywatch/stream-monitor/internal/events"
	"factorywatch/stream-monitor/internal/health"
	"factorywatch/stream-monitor/internal/ingestion"
)

// Snapshot is one camera's status as the API shows it. A new Snapshot is
// built after every input; published snapshots are never changed.
type Snapshot struct {
	CameraID            string       `json:"camera_id"`
	RTSPURL             string       `json:"rtsp_url"`
	HealthState         health.State `json:"health_state"`
	PreviousState       health.State `json:"previous_state"`
	Reason              string       `json:"reason"`
	Since               time.Time    `json:"since"`
	LastFrameAt         *time.Time   `json:"last_frame_at"` // null before the first frame
	ObservedFPS         float64      `json:"observed_fps"`
	Connected           bool         `json:"connected"`
	ReaderPID           int          `json:"reader_pid"` // 0 when no reader runs
	ConsecutiveFailures int          `json:"consecutive_failures"`
	ReconnectAttempts   int          `json:"reconnect_attempts"`
	FramesDropped       uint64       `json:"frames_dropped"`
	LastError           string       `json:"last_error"`
}

type Options struct {
	Camera     config.Camera
	FFmpegPath string
	FPS        int
	Width      int
	Height     int
	Params     health.Params

	FastRetry time.Duration   // retry interval inside the disconnect grace
	Backoff   []time.Duration // once DISCONNECTED; the last value repeats
	Jitter    float64         // +/- fraction on Backoff delays

	Tick        time.Duration      // how often time-based conditions are checked (250 ms)
	StopTimeout time.Duration      // SIGTERM to SIGKILL
	Emit        func(events.Event) // must not block (Sender.Enqueue)
	Logger      *log.Logger        // nil: discard
	Rand        func() float64     // nil: math/rand/v2 Float64
}

// Watcher watches one camera. Run is its only goroutine and owns every field
// below the line; Snapshot and ReaderPID are safe from any goroutine.
type Watcher struct {
	o   Options
	log *log.Logger
	rnd func() float64

	snap atomic.Pointer[Snapshot]
	pid  atomic.Int64

	// ---- owned by Run ----
	m           *health.Machine
	reader      *ingestion.Reader
	retry       *time.Timer
	starts      int    // readers started so far
	failures    int    // reader exits since the last frame
	backoffN    int    // failures since entering DISCONNECTED
	droppedBase uint64 // frames dropped by readers that have exited
	lastError   string
}

func NewWatcher(o Options) *Watcher {
	w := &Watcher{o: o, log: o.Logger, rnd: o.Rand}
	if w.log == nil {
		w.log = log.New(io.Discard)
	}
	if w.rnd == nil {
		w.rnd = rand.Float64
	}
	if w.o.Emit == nil {
		w.o.Emit = func(events.Event) {}
	}
	w.m = health.NewMachine(o.Params, time.Now())
	w.publish()
	return w
}

// Snapshot returns the latest published snapshot. It never blocks.
func (w *Watcher) Snapshot() Snapshot { return *w.snap.Load() }

// ReaderPID is the running reader's PID (its process group), 0 if none.
// main uses it to SIGKILL readers on a second Ctrl-C.
func (w *Watcher) ReaderPID() int { return int(w.pid.Load()) }

// Run watches the camera until ctx ends, then stops the current reader
// (SIGTERM, StopTimeout, SIGKILL) and returns once it is reaped.
func (w *Watcher) Run(ctx context.Context) {
	ticker := time.NewTicker(w.o.Tick)
	defer ticker.Stop()
	w.retry = time.NewTimer(0) // first reader starts at once
	defer w.retry.Stop()
	defer w.stopReader()

	for {
		// nil channels (no reader) are never ready.
		var frames <-chan ingestion.Frame
		var exited <-chan struct{}
		if w.reader != nil {
			frames, exited = w.reader.Frames(), w.reader.Done()
		}
		select {
		case <-ctx.Done():
			return
		case f := <-frames:
			w.onFrame(f)
		case <-exited:
			w.onExit()
		case <-ticker.C:
			w.apply(w.m.Tick(time.Now()))
		case <-w.retry.C:
			w.startReader()
		}
	}
}

func (w *Watcher) onFrame(f ingestion.Frame) {
	w.failures, w.backoffN = 0, 0
	// Machine inputs use the time of handling, not f.At, so inputs never go
	// back in time (a frame can wait in the channel while a tick runs).
	w.apply(w.m.Frame(time.Now(), f.Pixels))
}

func (w *Watcher) startReader() {
	w.starts++
	args := ingestion.Args(w.o.Camera.RTSPURL, w.o.FPS, w.o.Width, w.o.Height)
	r, err := ingestion.Start(w.o.FFmpegPath, args, w.o.Width*w.o.Height)
	if err != nil {
		w.failed("cannot start reader: "+err.Error(), nil)
		return
	}
	w.reader = r
	w.pid.Store(int64(r.PID()))
	kv := []any{"op", "reader_start", "pid", r.PID(), "url", w.o.Camera.RTSPURL, "reconnect_attempts", w.reconnectAttempts()}
	if w.failures == 0 {
		w.log.Info("reader started", kv...)
	} else {
		w.log.Debug("reader started", kv...) // a retry; the exit was logged
	}
	w.apply(w.m.ReaderStarted(time.Now()))
}

func (w *Watcher) onExit() {
	r := w.reader
	// A frame written just before the exit is still in the channel.
	select {
	case f := <-r.Frames():
		w.onFrame(f)
	default:
	}
	w.droppedBase += r.Dropped()
	w.reader = nil
	w.pid.Store(0)
	reason := r.LastLine()
	if reason == "" {
		reason = fmt.Sprintf("reader exited with code %d", r.ExitCode())
	}
	w.failed(reason, r)
}

// failed records a reader that exited (or never started) and schedules the
// next start.
func (w *Watcher) failed(reason string, r *ingestion.Reader) {
	w.failures++
	w.lastError = reason
	w.apply(w.m.ReaderExited(time.Now(), reason))

	disconnected := w.m.Status().State == health.Disconnected
	delay := reconnectDelay(disconnected, w.backoffN, w.o.FastRetry, w.o.Backoff, w.o.Jitter, w.rnd)
	if disconnected {
		w.backoffN++
	} else {
		w.backoffN = 0
	}
	w.retry.Reset(delay)

	kv := []any{"op", "reader_exit", "reason", reason, "consecutive_failures", w.failures, "retry_in", delay}
	if r != nil {
		kv = append(kv, "pid", r.PID(), "exit_code", r.ExitCode())
		// The full stderr tail only on the first failure of a series; the
		// retries that follow repeat it.
		if w.failures == 1 {
			kv = append(kv, "stderr_tail", strings.Join(r.Tail(), "\n"))
		}
	}
	if disconnected {
		w.log.Debug("reader exited", kv...)
	} else {
		w.log.Warn("reader exited", kv...)
	}
}

// apply logs and emits each transition, then publishes a fresh snapshot
// (also when there is none: last_frame_at and observed_fps move).
func (w *Watcher) apply(ts []health.Transition) {
	if len(ts) > 0 {
		st := w.m.Status()
		d := events.Details{
			ObservedFPS:         st.ObservedFPS,
			ConsecutiveFailures: w.failures,
			ReconnectAttempts:   w.reconnectAttempts(),
		}
		for _, t := range ts {
			e := events.FromTransition(w.o.Camera.ID, t, st.LastFrameAt, d)
			kv := []any{"op", "transition", "from", t.From, "to", t.To, "reason", t.Reason, "event_id", e.EventID}
			if e.Severity == "critical" {
				w.log.Warn("health changed", kv...)
			} else {
				w.log.Info("health changed", kv...)
			}
			w.o.Emit(e)
		}
	}
	w.publish()
}

// reconnectAttempts counts every reader start after the first.
func (w *Watcher) reconnectAttempts() int { return max(w.starts-1, 0) }

func (w *Watcher) publish() {
	st := w.m.Status()
	s := &Snapshot{
		CameraID:            w.o.Camera.ID,
		RTSPURL:             w.o.Camera.RTSPURL,
		HealthState:         st.State,
		PreviousState:       st.Previous,
		Reason:              st.Reason,
		Since:               st.Since.UTC(),
		ObservedFPS:         st.ObservedFPS,
		Connected:           st.Connected,
		ReaderPID:           w.ReaderPID(),
		ConsecutiveFailures: w.failures,
		ReconnectAttempts:   w.reconnectAttempts(),
		FramesDropped:       w.droppedBase,
		LastError:           w.lastError,
	}
	if w.reader != nil {
		s.FramesDropped += w.reader.Dropped()
	}
	if !st.LastFrameAt.IsZero() {
		lf := st.LastFrameAt.UTC()
		s.LastFrameAt = &lf
	}
	w.snap.Store(s)
}

func (w *Watcher) stopReader() {
	if w.reader == nil {
		return
	}
	w.reader.Stop(w.o.StopTimeout)
	w.log.Info("reader stopped", "op", "reader_stop", "pid", w.reader.PID(), "exit_code", w.reader.ExitCode())
	w.droppedBase += w.reader.Dropped()
	w.reader = nil
	w.pid.Store(0)
	w.publish()
}
