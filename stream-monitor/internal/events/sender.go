package events

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charmbracelet/log"
)

// HealthPath is the backend's ingestion endpoint (backend-spec §7).
const HealthPath = "/api/v1/events/health"

type SenderOptions struct {
	BackendURL     string // "" = log events only
	BufferSize     int
	RequestTimeout time.Duration
	RetryBackoff   []time.Duration // wait before retry n; the last value repeats
	ShutdownGrace  time.Duration   // keep sending this long after Run's ctx ends
	Client         *http.Client    // nil: &http.Client{Timeout: RequestTimeout}
	Logger         *log.Logger     // nil: discard
}

type Stats struct {
	Sent          uint64 // delivered (or logged, in log-only mode)
	Pending       uint64 // queued plus the one being sent
	Dropped       uint64 // pushed out of a full buffer
	Rejected      uint64 // backend said the event is invalid (4xx)
	BackendURLSet bool
}

// Sender delivers events one at a time, in order, from a bounded buffer.
// Watchers call Enqueue, which never blocks; one goroutine runs Run.
type Sender struct {
	o      SenderOptions
	url    string
	client *http.Client
	log    *log.Logger

	mu       sync.Mutex
	queue    []Event // oldest first, len <= BufferSize
	inFlight bool
	notify   chan struct{} // capacity 1: "the queue may be non-empty"

	sent, dropped, rejected atomic.Uint64
}

func NewSender(o SenderOptions) *Sender {
	s := &Sender{o: o, notify: make(chan struct{}, 1)}
	if o.BackendURL != "" {
		s.url = strings.TrimRight(o.BackendURL, "/") + HealthPath
	}
	s.client = o.Client
	if s.client == nil {
		s.client = &http.Client{Timeout: o.RequestTimeout}
	}
	s.log = o.Logger
	if s.log == nil {
		s.log = log.New(io.Discard)
	}
	return s
}

// Enqueue adds e to the buffer. If the buffer is full the oldest queued event
// is dropped (and counted): a long backend outage costs old events, never
// memory, and never delays a watcher.
func (s *Sender) Enqueue(e Event) {
	s.mu.Lock()
	if len(s.queue) >= s.o.BufferSize {
		old := s.queue[0]
		s.queue = s.queue[1:]
		s.dropped.Add(1)
		s.log.Warn("event buffer full, dropping oldest event", "op", "event_drop",
			"camera_id", old.CameraID, "event_id", old.EventID, "event_type", old.EventType)
	}
	s.queue = append(s.queue, e)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default: // a wake-up is already pending
	}
}

func (s *Sender) Stats() Stats {
	s.mu.Lock()
	pending := uint64(len(s.queue))
	if s.inFlight {
		pending++
	}
	s.mu.Unlock()
	return Stats{
		Sent:          s.sent.Load(),
		Pending:       pending,
		Dropped:       s.dropped.Load(),
		Rejected:      s.rejected.Load(),
		BackendURLSet: s.url != "",
	}
}

// Run sends events until ctx ends, then keeps going for up to ShutdownGrace
// and logs how many events were lost.
func (s *Sender) Run(ctx context.Context) {
	for s.sendNext(ctx) {
	}
	grace, cancel := context.WithTimeout(context.Background(), s.o.ShutdownGrace)
	defer cancel()
	// Only while something is pending: an idle sender returns at once.
	for s.Stats().Pending > 0 && s.sendNext(grace) {
	}
	if n := s.Stats().Pending; n > 0 {
		s.log.Warn("events lost on shutdown", "op", "event_lost", "count", n)
	}
}

// sendNext waits for an event and delivers it. It returns false when ctx
// ends; an event it could not finish stays at the front of the queue.
func (s *Sender) sendNext(ctx context.Context) bool {
	for {
		s.mu.Lock()
		if len(s.queue) > 0 {
			e := s.queue[0]
			s.queue = s.queue[1:]
			s.inFlight = true
			s.mu.Unlock()
			done := s.deliver(ctx, e)
			s.mu.Lock()
			s.inFlight = false
			if !done {
				s.queue = append([]Event{e}, s.queue...) // back to the front, order kept
			}
			s.mu.Unlock()
			return done
		}
		s.mu.Unlock()
		if ctx.Err() != nil {
			return false
		}
		select {
		case <-s.notify:
		case <-ctx.Done():
			return false
		}
	}
}

// deliver retries e until it is sent or rejected (true) or ctx ends (false).
func (s *Sender) deliver(ctx context.Context, e Event) bool {
	if s.url == "" {
		typ, _ := TypeFor(e.HealthState)
		s.log.Info("health event (no backend_url: log only)", "op", "event",
			"camera_id", e.CameraID, "event_type", typ, "severity", e.Severity,
			"previous_state", e.PreviousState, "reason", e.Reason, "event_id", e.EventID,
			"occurred_at", e.OccurredAt.Format(time.RFC3339Nano))
		s.sent.Add(1)
		return true
	}
	body, err := json.Marshal(e)
	if err != nil { // cannot happen for this struct; never retry it
		s.rejected.Add(1)
		s.log.Error("cannot encode event", "op", "event_reject", "event_id", e.EventID, "err", err)
		return true
	}
	for attempt := 0; ; attempt++ {
		code, respBody, err := s.post(ctx, body)
		switch {
		case err == nil && code >= 200 && code < 300:
			s.sent.Add(1)
			s.log.Debug("event sent", "op", "event_sent", "camera_id", e.CameraID, "event_id", e.EventID, "attempts", attempt+1)
			return true
		case err == nil && code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests:
			s.rejected.Add(1)
			s.log.Error("backend rejected event; not retrying", "op", "event_reject",
				"camera_id", e.CameraID, "event_id", e.EventID, "status", code, "body", respBody)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		wait := s.o.RetryBackoff[min(attempt, len(s.o.RetryBackoff)-1)]
		why := fmt.Sprintf("status %d", code)
		if err != nil {
			why = err.Error()
		}
		s.log.Warn("event send failed, will retry", "op", "event_retry",
			"camera_id", e.CameraID, "event_id", e.EventID, "attempt", attempt+1, "err", why, "retry_in", wait)
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return false
		}
	}
}

// post sends one request; the response body is returned (first 512 bytes)
// for logging rejections.
func (s *Sender) post(ctx context.Context, body []byte) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	_, _ = io.CopyN(io.Discard, resp.Body, 64<<10) // let the connection be reused (bounded)
	return resp.StatusCode, string(b), nil
}
