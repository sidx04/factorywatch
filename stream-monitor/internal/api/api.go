// Package api is the stream monitor's read-only HTTP API. Handlers only read
// immutable snapshots, so a slow client never delays a watcher.
package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/charmbracelet/log"

	"factorywatch/stream-monitor/internal/events"
	"factorywatch/stream-monitor/internal/health"
	"factorywatch/stream-monitor/internal/state"
)

// Source is what the API reads cameras from (*state.Monitor).
type Source interface {
	Snapshots() []state.Snapshot
	Get(id string) (state.Snapshot, bool)
	ByState() map[health.State]int
}

// StatsSource is what the API reads event counters from (*events.Sender).
type StatsSource interface {
	Stats() events.Stats
}

type server struct {
	src   Source
	stats StatsSource
	log   *log.Logger
}

// NewHandler returns the API handler. Routes use Go 1.22+ ServeMux patterns;
// "GET" patterns also answer HEAD. logger nil: discard.
func NewHandler(src Source, stats StatsSource, logger *log.Logger) http.Handler {
	if logger == nil {
		logger = log.New(io.Discard)
	}
	s := &server{src: src, stats: stats, log: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/cameras", s.list)
	mux.HandleFunc("GET /api/v1/cameras/{camera_id}", s.get)
	mux.HandleFunc("GET /health", s.health)
	return s.logRequests(jsonMuxErrors(mux))
}

func (s *server) list(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.src.Snapshots())
}

func (s *server) get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("camera_id")
	snap, ok := s.src.Get(id)
	if !ok {
		writeError(w, http.StatusNotFound, "unknown camera "+id)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

type eventsBody struct {
	Sent          uint64 `json:"sent"`
	Pending       uint64 `json:"pending"`
	Dropped       uint64 `json:"dropped"`
	Rejected      uint64 `json:"rejected"`
	BackendURLSet bool   `json:"backend_url_set"`
}

type healthBody struct {
	Status  string               `json:"status"`
	Cameras int                  `json:"cameras"`
	ByState map[health.State]int `json:"by_state"` // all six states, zeros too
	Events  eventsBody           `json:"events"`
}

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	by := make(map[health.State]int, len(health.AllStates))
	for _, st := range health.AllStates {
		by[st] = 0
	}
	n := 0
	for st, c := range s.src.ByState() {
		by[st] = c
		n += c
	}
	es := s.stats.Stats()
	writeJSON(w, http.StatusOK, healthBody{
		Status:  "ok",
		Cameras: n,
		ByState: by,
		Events: eventsBody{
			Sent: es.Sent, Pending: es.Pending, Dropped: es.Dropped,
			Rejected: es.Rejected, BackendURLSet: es.BackendURLSet,
		},
	})
}

// jsonMuxErrors (copied from the simulator) keeps the mux's routing
// semantics (404 for unknown paths, 405 plus an Allow header for a known path
// with the wrong method) but replaces its plain-text body with our JSON
// error. mux.Handler returns an empty pattern exactly when the mux would
// answer 404/405 itself; we let it do so into a throwaway recorder to learn
// the status and Allow header.
func jsonMuxErrors(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, r)
		if allow := rec.Header().Get("Allow"); allow != "" {
			w.Header().Set("Allow", allow)
		}
		writeError(w, rec.Code, strings.ToLower(http.StatusText(rec.Code)))
	})
}

// statusRecorder remembers the status code a handler wrote.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// logRequests logs one line per request at Debug: a dashboard polling every
// second would otherwise drown the health transitions at Info.
func (s *server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		began := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.log.Debug("request", "op", "http", "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "duration", time.Since(began))
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v) // a failed write means the client left
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
