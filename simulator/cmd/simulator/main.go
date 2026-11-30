// Command simulator runs the FactoryWatch camera fleet simulator: it loads
// the camera config, serves the HTTP control API, and on Ctrl-C (SIGINT) or
// SIGTERM shuts everything down so that no FFmpeg process outlives it.
//
// Usage:
//
//	simulator -config simulator/configs/cameras.yaml
//
// Exit codes: 0 clean shutdown (or -h); 1 config error (every problem is
// printed), API address unusable, or a second signal during shutdown (force
// kill); 2 bad command-line flag.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/charmbracelet/lipgloss"
	log "github.com/charmbracelet/log"

	"factorywatch/simulator/internal/api"
	"factorywatch/simulator/internal/config"
	"factorywatch/simulator/internal/fleet"
)

// httpShutdownTimeout bounds how long shutdown waits for in-flight API
// requests (e.g. a fleet/start still inside its startup grace) to finish
// before the cameras are stopped anyway.
const httpShutdownTimeout = 5 * time.Second

// main only translates run's result into an exit code. Keeping the logic in
// run means deferred cleanups run before the process exits (os.Exit skips
// defers), and the exit code is decided in one place.
func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	startedAt := time.Now()

	fs := flag.NewFlagSet("simulator", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "simulator/configs/cameras.yaml", "path to the camera config YAML")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2 // the flag package has already printed the problem and usage
	}

	logger := newLogger(stderr)

	// Config problems are printed as plain lines (one per problem) rather
	// than log records: they are meant to be read and fixed by a person.
	cfg, err := config.Load(*cfgPath)
	if err == nil {
		probeCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		err = config.Probe(probeCtx, cfg)
		cancel()
	}
	if err != nil {
		for _, p := range problems(err) {
			fmt.Fprintf(stderr, "config error: %v\n", p)
		}
		return 1
	}

	// From here on, SIGINT/SIGTERM are delivered to this channel instead of
	// killing the process. The buffer of 2 holds a first and a second signal
	// even while nobody is receiving. Before this point the default action
	// (exit) is right: nothing has been started that would need cleaning up.
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)

	// Bind before creating anything else, so "address already in use" is
	// reported cleanly and nothing has to be torn down.
	addr := net.JoinHostPort(cfg.Simulator.APIHost, strconv.Itoa(cfg.Simulator.APIPort))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("cannot listen", "addr", addr, "err", err)
		return 1
	}

	f, err := fleet.New(cfg, logger)
	if err != nil {
		ln.Close()
		logger.Error("create fleet", "err", err)
		return 1
	}
	// fleet.New made a temp dir that only Run removes, so from here every
	// exit path must start Run and (normally) wait for it.
	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		f.Run(runCtx)
	}()

	busy := &busyConns{conns: make(map[net.Conn]struct{})}
	srv := &http.Server{
		Handler:           api.NewHandler(f, startedAt, logger),
		ReadHeaderTimeout: 10 * time.Second,
		ConnState:         busy.track,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	logger.Info("listening", "addr", ln.Addr().String(), "cameras", len(cfg.Cameras))

	code := 0
	select {
	case sig := <-sigs:
		logger.Info("shutting down", "signal", sig.String())
	case err := <-serveErr: // Serve only returns early on a real error
		logger.Error("http server failed", "err", err)
		code = 1
	}

	// The graceful path runs in its own goroutine so this one stays free to
	// notice a second signal: StopAll can block for up to
	// shutdown_timeout_seconds (cameras stop concurrently; each sends
	// SIGTERM, waits, then SIGKILLs) and the user may not want to wait.
	done := make(chan struct{})
	go func() {
		defer close(done)
		shutdown(srv, busy, f, cancelRun, runDone, logger)
	}()

	select {
	case <-done:
		logger.Info("shutdown complete")
		return code
	case sig := <-sigs:
		logger.Warn("second signal: killing every publisher now", "signal", sig.String())
		forceKill(f, logger)
		// With the publishers gone, the camera loops finish quickly; give
		// Run a moment so it can reap them and remove its temp dir, but
		// never let that delay the forced exit for long.
		cancelRun()
		select {
		case <-runDone:
		case <-time.After(time.Second):
		}
		return 1
	}
}

// shutdown is the graceful path: stop taking API requests, stop every
// camera (each SIGTERMs its publisher, waits, SIGKILLs if needed, reaps),
// then end the camera loops and wait for them.
func shutdown(srv *http.Server, busy *busyConns, f *fleet.Fleet, cancelRun context.CancelFunc, runDone <-chan struct{}, logger *log.Logger) {
	if err := shutdownHTTP(srv, busy, httpShutdownTimeout); err != nil {
		logger.Warn("http shutdown timed out; connections closed", "err", err)
	}
	f.StopAll(context.Background())
	// Each camera loop also stops its own process when its context ends;
	// after StopAll there is nothing left for it to do but return.
	cancelRun()
	<-runDone
}

// shutdownHTTP closes the listener and waits (up to timeout) for requests
// that are being served, then closes every connection.
//
// srv.Shutdown alone is not enough: it also waits for connections in
// StateNew (connected, no request yet) and only gives up on them after 5 s.
// HTTP clients open such spare connections routinely (Go's Transport dials
// one while it waits for a busy connection to come free), so a plain
// Shutdown often stalls Ctrl-C for the full 5 s with nothing in flight.
// Instead, Shutdown runs in the background and, as soon as no connection is
// mid-request, srv.Close drops the rest.
func shutdownHTTP(srv *http.Server, busy *busyConns, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- srv.Shutdown(ctx) }() // closes the listener at once
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-errc: // all connections went idle, or the timeout hit
			if err != nil {
				_ = srv.Close()
			}
			return err
		case <-tick.C:
			if busy.count() == 0 {
				_ = srv.Close() // also makes the Shutdown goroutine return
				<-errc
				return nil
			}
		}
	}
}

// busyConns tracks which connections are in the middle of a request, fed by
// http.Server's ConnState hook (called on every connection state change).
// StateActive means a request is being read or served; the connection
// leaves it (idle, closed, hijacked) only after the response is written, so
// closing when none are active never cuts a response short.
type busyConns struct {
	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func (b *busyConns) track(c net.Conn, s http.ConnState) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s == http.StateActive {
		b.conns[c] = struct{}{}
	} else {
		delete(b.conns, c)
	}
}

func (b *busyConns) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.conns)
}

// forceKill SIGKILLs every publisher the fleet reports. Publishers are
// started with Setpgid, so each leads its own process group and -pid
// reaches anything it spawned as well. The PIDs are safe to signal: a child
// keeps its PID (as a zombie) until its parent reaps it, so a PID still in a
// camera's state cannot have been reused by an unrelated process.
func forceKill(f *fleet.Fleet, logger *log.Logger) {
	for _, c := range f.Cameras() {
		pid := c.State().PID
		if pid == nil {
			continue
		}
		_ = syscall.Kill(-*pid, syscall.SIGKILL) // the process group
		_ = syscall.Kill(*pid, syscall.SIGKILL)  // the leader, in case the group is gone
		logger.Warn("publisher killed", "camera", c.Config().ID, "op", "stop", "pid", *pid)
	}
}

// problems splits an errors.Join result back into its parts, so each config
// problem gets its own line. errors.Join returns a value with an
// Unwrap() []error method; any other error is a single problem. A plain type
// assertion (not errors.As) looks only at the top level, so a wrapped error
// keeps its outer context.
func problems(err error) []error {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		return joined.Unwrap()
	}
	return []error{err}
}

// newLogger returns the human-facing logger: timestamped text lines whose
// levels and error values are colored when w is a terminal. Colors are
// dropped automatically when w is not a TTY (a pipe or a file) or NO_COLOR
// is set, so redirected logs stay plain.
func newLogger(w io.Writer) *log.Logger {
	logger := log.NewWithOptions(w, log.Options{
		ReportTimestamp: true,
		TimeFormat:      "15:04:05.000",
	})
	styles := log.DefaultStyles()
	errStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("204"))
	for _, k := range []string{"err", "error"} {
		styles.Keys[k] = errStyle
		styles.Values[k] = errStyle.Bold(true)
	}
	styles.Keys["camera"] = lipgloss.NewStyle().Foreground(lipgloss.Color("86"))
	styles.Values["camera"] = lipgloss.NewStyle().Bold(true)
	logger.SetStyles(styles)
	return logger
}
