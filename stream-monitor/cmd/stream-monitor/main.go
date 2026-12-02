// Command stream-monitor watches each camera's RTSP stream, classifies its
// health (HEALTHY, DISCONNECTED, STALE, FROZEN, RECOVERING), emits one event
// per state change and serves the current status over HTTP.
//
// Usage:
//
//	stream-monitor -config stream-monitor/configs/monitor.yaml [-log-level debug]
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
	"os/exec"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/charmbracelet/log"

	"factorywatch/stream-monitor/internal/api"
	"factorywatch/stream-monitor/internal/config"
	"factorywatch/stream-monitor/internal/events"
	"factorywatch/stream-monitor/internal/state"
)

const (
	// httpShutdownTimeout bounds how long shutdown waits for in-flight API
	// requests.
	httpShutdownTimeout = 5 * time.Second
	// senderShutdownGrace: how long pending events may still be sent after
	// the watchers have stopped.
	senderShutdownGrace = 2 * time.Second
)

// main only turns run's result into an exit code; keeping the logic in run
// lets deferred cleanups run (os.Exit skips defers) and makes it testable.
func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stderr))
}

func run(args []string, getenv func(string) string, stderr io.Writer) int {
	fs := flag.NewFlagSet("stream-monitor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "stream-monitor/configs/monitor.yaml", "path to the monitor config YAML")
	levelName := fs.String("log-level", "info", "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2 // the flag package has printed the problem and usage
	}
	level, err := log.ParseLevel(*levelName)
	if err != nil {
		fmt.Fprintf(stderr, "invalid -log-level %q: %v\n", *levelName, err)
		return 2
	}
	logger := log.NewWithOptions(stderr, log.Options{
		ReportTimestamp: true,
		TimeFormat:      "15:04:05.000",
		Level:           level,
	}).With("service", "stream-monitor")

	// Config problems are plain lines, one per problem: a person reads and
	// fixes them.
	cfg, err := config.Load(*cfgPath, getenv)
	if err == nil {
		err = cfg.Validate(exec.LookPath)
	}
	if err != nil {
		for _, p := range problems(err) {
			fmt.Fprintf(stderr, "config error: %v\n", p)
		}
		return 1
	}

	// From here SIGINT/SIGTERM come to this channel instead of killing the
	// process. Buffer 2: a first and a second signal are kept even while
	// nobody is receiving.
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigs)

	// Bind before starting anything, so "address already in use" needs no
	// cleanup.
	addr := net.JoinHostPort(cfg.Monitor.APIHost, strconv.Itoa(cfg.Monitor.APIPort))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("cannot listen", "addr", addr, "err", err)
		return 1
	}

	retry := make([]time.Duration, len(cfg.Events.RetryBackoffSeconds))
	for i, s := range cfg.Events.RetryBackoffSeconds {
		retry[i] = config.Seconds(s)
	}
	sender := events.NewSender(events.SenderOptions{
		BackendURL:     cfg.Events.BackendURL,
		BufferSize:     cfg.Events.BufferSize,
		RequestTimeout: config.Seconds(cfg.Events.RequestTimeoutSeconds),
		RetryBackoff:   retry,
		ShutdownGrace:  senderShutdownGrace,
		Logger:         logger,
	})
	mon := state.NewMonitor(cfg, sender.Enqueue, logger)

	senderCtx, cancelSender := context.WithCancel(context.Background())
	defer cancelSender()
	senderDone := make(chan struct{})
	go func() { defer close(senderDone); sender.Run(senderCtx) }()

	monCtx, cancelMon := context.WithCancel(context.Background())
	defer cancelMon()
	monDone := make(chan struct{})
	go func() { defer close(monDone); mon.Run(monCtx) }()

	busy := &busyConns{conns: make(map[net.Conn]struct{})}
	srv := &http.Server{
		Handler:           api.NewHandler(mon, sender, logger),
		ReadHeaderTimeout: 10 * time.Second,
		ConnState:         busy.track,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	backend := cfg.Events.BackendURL
	if backend == "" {
		backend = "log only"
	}
	logger.Info("stream monitor started", "addr", ln.Addr().String(),
		"cameras", len(cfg.Cameras), "backend_url", backend)

	code := 0
	select {
	case sig := <-sigs:
		logger.Info("shutting down", "signal", sig.String())
	case err := <-serveErr: // Serve only returns early on a real error
		logger.Error("http server failed", "err", err)
		code = 1
	}

	// The graceful path runs in its own goroutine so this one can still see
	// a second signal: stopping a reader that ignores SIGTERM takes up to
	// shutdown_timeout_seconds.
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := shutdownHTTP(srv, busy, httpShutdownTimeout); err != nil {
			logger.Warn("http shutdown timed out; connections closed", "err", err)
		}
		cancelMon() // each watcher stops and reaps its reader
		<-monDone
		cancelSender() // then the sender gets its grace for what is pending
		<-senderDone
	}()

	select {
	case <-done:
		logger.Info("shutdown complete")
		return code
	case sig := <-sigs:
		logger.Warn("second signal: killing every reader now", "signal", sig.String())
		forceKill(mon.ReaderPIDs(), logger)
		// With the readers gone the watchers return quickly; give them a
		// moment to reap, but never let that delay the forced exit long.
		select {
		case <-monDone:
		case <-time.After(time.Second):
		}
		return 1
	}
}

// forceKill SIGKILLs each reader's process group. A PID still reported by a
// watcher has not been reaped yet, so it cannot belong to another process.
func forceKill(pids []int, logger *log.Logger) {
	for _, pid := range pids {
		_ = syscall.Kill(-pid, syscall.SIGKILL) // the group (Setpgid)
		_ = syscall.Kill(pid, syscall.SIGKILL)  // the leader, in case the group is gone
		logger.Warn("reader killed", "op", "reader_kill", "pid", pid)
	}
}

// shutdownHTTP (copied from the simulator) closes the listener and waits up
// to timeout for requests being served, then closes every connection.
// srv.Shutdown alone also waits for idle-but-new connections (Go's HTTP
// client opens spare ones), which can stall Ctrl-C for the full timeout.
func shutdownHTTP(srv *http.Server, busy *busyConns, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- srv.Shutdown(ctx) }() // closes the listener at once
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-errc:
			if err != nil {
				_ = srv.Close()
			}
			return err
		case <-tick.C:
			if busy.count() == 0 {
				_ = srv.Close() // also makes Shutdown return
				<-errc
				return nil
			}
		}
	}
}

// busyConns tracks connections in the middle of a request (http.Server's
// ConnState hook), so shutdown never cuts a response short.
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

// problems splits an errors.Join result so each problem gets its own line.
func problems(err error) []error {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		return joined.Unwrap()
	}
	return []error{err}
}
