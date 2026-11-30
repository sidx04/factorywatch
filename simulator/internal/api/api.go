// Package api is the simulator's HTTP control surface. It only translates
// between HTTP and the fleet/camera methods; no endpoint accepts a path,
// command or FFmpeg argument.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/camera"
	"factorywatch/simulator/internal/fleet"
)

// maxBody caps request bodies (only the failure endpoint reads one).
const maxBody = 1 << 20 // 1 MiB

type server struct {
	f         *fleet.Fleet
	startedAt time.Time
	log       *log.Logger
}

// NewHandler returns the API handler. Routes use Go 1.22+ ServeMux patterns
// ("METHOD /path/{wildcard}"), read back with r.PathValue.
func NewHandler(f *fleet.Fleet, startedAt time.Time, logger *log.Logger) http.Handler {
	if logger == nil {
		logger = log.Default()
	}
	s := &server{f: f, startedAt: startedAt, log: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/cameras", s.list)
	mux.HandleFunc("GET /api/v1/cameras/{camera_id}", s.get)
	mux.HandleFunc("POST /api/v1/cameras/{camera_id}/start", s.cameraOp((*camera.Camera).Start))
	mux.HandleFunc("POST /api/v1/cameras/{camera_id}/stop", s.cameraOp((*camera.Camera).Stop))
	mux.HandleFunc("POST /api/v1/cameras/{camera_id}/restart", s.cameraOp((*camera.Camera).Restart))
	mux.HandleFunc("DELETE /api/v1/cameras/{camera_id}/failures", s.cameraOp((*camera.Camera).ClearFailure))
	mux.HandleFunc("POST /api/v1/cameras/{camera_id}/failures", s.inject)
	mux.HandleFunc("POST /api/v1/fleet/start", s.fleetOp(f.StartAll))
	mux.HandleFunc("POST /api/v1/fleet/stop", s.fleetOp(f.StopAll))
	mux.HandleFunc("GET /health", s.health)
	return s.logRequests(jsonMuxErrors(mux))
}

// jsonMuxErrors keeps the mux's routing semantics (404 for unknown paths, 405
// plus an Allow header for a known path with the wrong method) but replaces
// its plain-text body with our JSON error. mux.Handler returns an empty
// pattern exactly when the mux would answer 404/405 itself; we let it do so
// into a throwaway recorder to learn the status and Allow header.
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

// logRequests is middleware: it wraps the mux and logs one line per request.
func (s *server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		began := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.log.Info("request", "method", r.Method, "path", r.URL.Path,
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

// fail maps a camera error to an HTTP status. Anything unexpected (a
// cancelled request context, a closed camera loop, ...) is a logged 500.
func (s *server) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, camera.ErrConflict):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, camera.ErrInvalid):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, context.Canceled):
		// The client hung up before the camera answered. The camera still
		// finishes the command (see camera.do); nobody reads this 500, so it
		// is not an error worth alerting on.
		s.log.Info("client went away", "method", r.Method, "path", r.URL.Path)
		writeError(w, http.StatusInternalServerError, err.Error())
	default:
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// lookup finds the camera in the path or writes a 404.
func (s *server) lookup(w http.ResponseWriter, r *http.Request) (*camera.Camera, bool) {
	id := r.PathValue("camera_id")
	c, ok := s.f.Camera(id)
	if !ok {
		writeError(w, http.StatusNotFound, "unknown camera "+id)
	}
	return c, ok
}

func (s *server) list(w http.ResponseWriter, r *http.Request) {
	cams := s.f.Cameras()
	states := make([]camera.State, 0, len(cams)) // non-nil: encodes as [] not null
	for _, c := range cams {
		states = append(states, c.State())
	}
	writeJSON(w, http.StatusOK, states)
}

func (s *server) get(w http.ResponseWriter, r *http.Request) {
	if c, ok := s.lookup(w, r); ok {
		writeJSON(w, http.StatusOK, c.State())
	}
}

// cameraOp adapts a method expression such as (*camera.Camera).Start into a
// handler. The request context is passed through: if the client leaves, the
// camera still finishes the operation (see camera.do), we just stop waiting.
func (s *server) cameraOp(op func(*camera.Camera, context.Context) (camera.State, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c, ok := s.lookup(w, r)
		if !ok {
			return
		}
		st, err := op(c, r.Context())
		if err != nil {
			s.fail(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, st)
	}
}

func (s *server) inject(w http.ResponseWriter, r *http.Request) {
	c, ok := s.lookup(w, r)
	if !ok {
		return
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields() // no field can smuggle in paths or commands
	var req camera.FailureRequest
	if err := dec.Decode(&req); err != nil { // empty body gives io.EOF -> 422 too
		writeError(w, http.StatusUnprocessableEntity, "invalid body: "+err.Error())
		return
	}
	// A second Decode must hit EOF; anything else is trailing data.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusUnprocessableEntity, "invalid body: unexpected data after JSON object")
		return
	}
	st, err := c.InjectFailure(r.Context(), req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

// fleetOp adapts StartAll/StopAll. Unlike cameraOp it detaches from the
// client: context.WithoutCancel keeps the request's values but drops its
// cancellation. Fleet ops must complete like single-camera ops do (Review
// Focus 2), but here the request context also gates cameras still queued for
// a startup_concurrency slot, so a client hang-up (curl Ctrl-C) would leave
// them never started. Shutdown stays safe: shutdownHTTP waits for in-flight
// requests, and cancelling fleet Run stops camera loops, which makes late
// starts return ErrClosed at once.
func (s *server) fleetOp(op func(context.Context) []fleet.Result) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		results := op(context.WithoutCancel(r.Context()))
		allOK := true
		for _, res := range results {
			allOK = allOK && res.OK
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": allOK, "results": results})
	}
}

// healthBody embeds fleet.Health so its fields appear at the top level.
type healthBody struct {
	Status        string  `json:"status"`
	UptimeSeconds float64 `json:"uptime_seconds"`
	fleet.Health
}

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, healthBody{
		Status:        "ok",
		UptimeSeconds: time.Since(s.startedAt).Seconds(),
		Health:        s.f.Health(),
	})
}
