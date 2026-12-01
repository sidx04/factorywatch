package events

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/charmbracelet/log"

	"factorywatch/stream-monitor/internal/health"
)

const ms = time.Millisecond

// syncBuffer is a log destination tests can read while the sender writes.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// backend records every request and answers with the next status from
// statuses (200 once they run out). If block is non-nil each request first
// waits on it.
type backend struct {
	mu       sync.Mutex
	paths    []string
	ctypes   []string
	ids      []string
	statuses []int
	fallback int // status once statuses run out (0 = 200)
	block    chan struct{}
	got      chan string // event ids, as they arrive
}

func newBackend(t *testing.T, statuses ...int) (*backend, *httptest.Server) {
	b := &backend{statuses: statuses, got: make(chan string, 100)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var e Event
		_ = json.Unmarshal(body, &e)
		b.mu.Lock()
		b.paths = append(b.paths, r.URL.Path)
		b.ctypes = append(b.ctypes, r.Header.Get("Content-Type"))
		b.ids = append(b.ids, e.EventID)
		code := 200
		if b.fallback != 0 {
			code = b.fallback
		}
		if len(b.statuses) > 0 {
			code, b.statuses = b.statuses[0], b.statuses[1:]
		}
		block := b.block
		b.mu.Unlock()
		b.got <- e.EventID
		if block != nil {
			select {
			case <-block:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"detail":"bad event"}`))
	}))
	t.Cleanup(srv.Close)
	return b, srv
}

func (b *backend) requests() (paths, ids []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.paths...), append([]string(nil), b.ids...)
}

// run starts s.Run and returns a stop function that cancels and waits.
func run(t *testing.T, s *Sender) (stop func() time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	var once sync.Once
	stop = func() time.Duration {
		var d time.Duration
		once.Do(func() {
			t0 := time.Now()
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("Run did not return")
			}
			d = time.Since(t0)
		})
		return d
	}
	t.Cleanup(func() { stop() })
	return stop
}

func newSender(url string, logs io.Writer, mod func(*SenderOptions)) *Sender {
	o := SenderOptions{
		BackendURL:     url,
		BufferSize:     256,
		RequestTimeout: 2 * time.Second,
		RetryBackoff:   []time.Duration{10 * ms},
		ShutdownGrace:  2 * time.Second,
		Logger:         log.New(logs),
	}
	if mod != nil {
		mod(&o)
	}
	return NewSender(o)
}

func ev(cam string, to health.State) Event {
	return FromTransition(cam, health.Transition{From: health.Healthy, To: to, Reason: "test", At: time.Now()}, time.Now(), Details{})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * ms)
	}
}

func TestSenderLogOnly(t *testing.T) {
	var logs syncBuffer
	s := newSender("", &logs, nil)
	run(t, s)
	e := ev("CAM-001", health.Stale)
	s.Enqueue(e)
	waitFor(t, "sent", func() bool { return s.Stats().Sent == 1 })
	if !strings.Contains(logs.String(), e.EventID) || !strings.Contains(logs.String(), "CAMERA_STALE") {
		t.Fatalf("log %q lacks the event", logs.String())
	}
	if s.Stats().BackendURLSet {
		t.Fatal("BackendURLSet must be false")
	}
}

func TestSenderPostsInOrder(t *testing.T) {
	b, srv := newBackend(t)
	s := newSender(srv.URL, io.Discard, nil)
	run(t, s)
	var want []string
	for _, st := range []health.State{health.Stale, health.Disconnected, health.Recovering, health.Healthy, health.Frozen} {
		e := ev("CAM-001", st)
		want = append(want, e.EventID)
		s.Enqueue(e)
	}
	waitFor(t, "5 sent", func() bool { return s.Stats().Sent == 5 })
	paths, ids := b.requests()
	for i := range want {
		if ids[i] != want[i] || paths[i] != "/api/v1/events/health" || b.ctypes[i] != "application/json" {
			t.Fatalf("request %d: id %s path %s ctype %s", i, ids[i], paths[i], b.ctypes[i])
		}
	}
	if !s.Stats().BackendURLSet {
		t.Fatal("BackendURLSet must be true")
	}
}

func TestSenderRetriesSameID(t *testing.T) {
	b, srv := newBackend(t, 500, 503)
	s := newSender(srv.URL, io.Discard, nil)
	run(t, s)
	e := ev("CAM-001", health.Disconnected)
	s.Enqueue(e)
	waitFor(t, "sent", func() bool { return s.Stats().Sent == 1 })
	_, ids := b.requests()
	if len(ids) != 3 || ids[0] != e.EventID || ids[1] != e.EventID || ids[2] != e.EventID {
		t.Fatalf("ids %v, want 3 attempts of %s", ids, e.EventID)
	}
}

func TestSenderRetriesNetworkError(t *testing.T) {
	// Nothing listens here: connection refused, so the event stays pending.
	s := newSender("http://127.0.0.1:1", io.Discard, func(o *SenderOptions) { o.ShutdownGrace = 100 * ms })
	run(t, s)
	s.Enqueue(ev("CAM-001", health.Disconnected))
	time.Sleep(100 * ms)
	if st := s.Stats(); st.Sent != 0 || st.Pending != 1 || st.Rejected != 0 {
		t.Fatalf("stats %+v, want the event still pending", st)
	}
}

func TestSenderRejects422(t *testing.T) {
	var logs syncBuffer
	b, srv := newBackend(t, 422)
	s := newSender(srv.URL, &logs, nil)
	run(t, s)
	s.Enqueue(ev("CAM-001", health.Stale))
	s.Enqueue(ev("CAM-001", health.Healthy))
	waitFor(t, "second sent", func() bool { return s.Stats().Sent == 1 })
	_, ids := b.requests()
	if len(ids) != 2 || s.Stats().Rejected != 1 {
		t.Fatalf("%d requests, stats %+v: the 422 event must not be retried", len(ids), s.Stats())
	}
	if !strings.Contains(logs.String(), "bad event") {
		t.Fatalf("log %q should include the response body", logs.String())
	}
}

func TestSenderRetries429(t *testing.T) {
	_, srv := newBackend(t, 429, 408)
	s := newSender(srv.URL, io.Discard, nil)
	run(t, s)
	s.Enqueue(ev("CAM-001", health.Stale))
	waitFor(t, "sent after 429 and 408", func() bool { return s.Stats().Sent == 1 })
	if s.Stats().Rejected != 0 {
		t.Fatal("408/429 must be retried, not rejected")
	}
}

func TestSenderJoinsURL(t *testing.T) {
	b, srv := newBackend(t)
	s := newSender(srv.URL+"/", io.Discard, nil)
	run(t, s)
	s.Enqueue(ev("CAM-001", health.Stale))
	waitFor(t, "sent", func() bool { return s.Stats().Sent == 1 })
	if paths, _ := b.requests(); paths[0] != "/api/v1/events/health" {
		t.Fatalf("path %q", paths[0])
	}
}

func TestSenderFullBufferDropsOldest(t *testing.T) {
	b, srv := newBackend(t)
	b.block = make(chan struct{})
	s := newSender(srv.URL, io.Discard, func(o *SenderOptions) { o.BufferSize = 3 })
	run(t, s)
	var evs []Event
	for i := 0; i < 6; i++ {
		evs = append(evs, ev("CAM-001", health.Stale))
	}
	s.Enqueue(evs[0])
	<-b.got // event 1 is in flight and out of the buffer
	for _, e := range evs[1:] {
		s.Enqueue(e)
	}
	if st := s.Stats(); st.Dropped != 2 || st.Pending != 4 {
		t.Fatalf("stats %+v, want Dropped 2 (events 2 and 3) and Pending 4 (1 in flight + 3 queued)", st)
	}
	close(b.block)
	waitFor(t, "4 sent", func() bool { return s.Stats().Sent == 4 })
	_, ids := b.requests()
	want := []string{evs[0].EventID, evs[3].EventID, evs[4].EventID, evs[5].EventID}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("delivered %v, want events 1,4,5,6", ids)
		}
	}
}

func TestEnqueueNeverBlocks(t *testing.T) {
	b, srv := newBackend(t)
	b.block = make(chan struct{})
	t.Cleanup(func() { close(b.block) }) // runs before srv.Close (LIFO)
	s := newSender(srv.URL, io.Discard, func(o *SenderOptions) { o.ShutdownGrace = 100 * ms })
	run(t, s)
	t0 := time.Now()
	for i := 0; i < 10000; i++ {
		s.Enqueue(ev("CAM-001", health.Stale))
	}
	if d := time.Since(t0); d > 100*ms {
		t.Fatalf("10000 Enqueue calls took %v with a stuck backend", d)
	}
	if st := s.Stats(); st.Pending > 257 {
		t.Fatalf("pending %d: buffer not bounded", st.Pending)
	}
}

func TestSenderShutdownGivesUp(t *testing.T) {
	var logs syncBuffer
	b, srv := newBackend(t)
	b.mu.Lock()
	b.fallback = 500
	b.mu.Unlock()
	s := newSender(srv.URL, &logs, func(o *SenderOptions) {
		o.ShutdownGrace = 200 * ms
		o.RetryBackoff = []time.Duration{20 * ms}
	})
	stop := run(t, s)
	s.Enqueue(ev("CAM-001", health.Stale))
	s.Enqueue(ev("CAM-002", health.Stale))
	time.Sleep(50 * ms)
	if d := stop(); d > 500*ms {
		t.Fatalf("Run took %v to return after cancel", d)
	}
	if !strings.Contains(logs.String(), "lost") || !strings.Contains(logs.String(), "count=2") {
		t.Fatalf("log %q should report 2 lost events", logs.String())
	}
}

func TestSenderShutdownFlushes(t *testing.T) {
	b, srv := newBackend(t, 500)
	s := newSender(srv.URL, io.Discard, func(o *SenderOptions) { o.RetryBackoff = []time.Duration{50 * ms} })
	stop := run(t, s)
	e := ev("CAM-001", health.Stale)
	s.Enqueue(e)
	<-b.got // first attempt answered 500
	stop()  // cancel during the retry wait
	if s.Stats().Sent != 1 {
		t.Fatalf("stats %+v: the shutdown grace should deliver the pending event", s.Stats())
	}
}

func TestSenderShutdownImmediateWhenIdle(t *testing.T) {
	_, srv := newBackend(t)
	s := newSender(srv.URL, io.Discard, nil) // ShutdownGrace 2 s
	stop := run(t, s)
	s.Enqueue(ev("CAM-001", health.Stale))
	waitFor(t, "sent", func() bool { return s.Stats().Sent == 1 })
	if d := stop(); d > 100*ms {
		t.Fatalf("Run took %v to return with nothing pending; the grace is for pending events only", d)
	}
}
