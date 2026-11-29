// Command fakeff is a stand-in for both ffmpeg and ffprobe, used by tests.
//
// Contract (selected by arguments and FAKEFF_* environment variables):
//
//   - args contain "-show_entries": ffprobe mode. Print $FAKEFF_PROBE
//     (default "h264\n12.5\n": codec, then duration) and exit 0.
//   - args contain "-frames:v": frame grab. Log the start like a publisher
//     (see below, but without consuming FAKEFF_MODE_FILE), then act on
//     FAKEFF_GRAB:
//     unset/empty                     write 4 bytes to the last argument, exit 0
//     fail                            exit 1 without writing
//     empty                           exit 0 without writing (ffmpeg "succeeded"
//     but produced no image)
//     slow:<ms>                       sleep <ms> milliseconds, then write and exit 0
//   - otherwise: append "<unix-ms> <pid> <args joined by space>" to $FAKEFF_LOG
//     (if set, O_APPEND), then act on the mode:
//     FAKEFF_MODE=run (default)       run until SIGTERM, then exit 255
//     exit:<code>                     exit at once with <code>
//     exit-after:<ms>:<code>          run <ms> milliseconds, then exit <code>
//     ignore-term                     ignore SIGTERM; only SIGKILL ends it
//     stderr:<n>                      write n 600-byte lines to stderr, then run
//   - FAKEFF_MODE_FILE (optional): each start pops the first line of this file
//     as its mode; when the file is empty FAKEFF_MODE is used.
//
// The SIGTERM handler is installed before the log line is written, so a test
// that waits for the log line and then signals never races the default handler.
package main

import (
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	args := os.Args[1:]

	if contains(args, "-show_entries") { // ffprobe mode
		probe, ok := os.LookupEnv("FAKEFF_PROBE")
		if !ok {
			probe = "h264\n12.5\n"
		}
		fmt.Print(probe)
		return
	}
	if contains(args, "-frames:v") { // single frame grab: last arg is the output file
		grab(args)
		return
	}

	// Install the handler BEFORE logging: tests treat the log line as "the
	// process is up" and may SIGTERM immediately. Notify on a buffered channel
	// makes Go swallow the signal instead of dying; ignore-term simply never
	// reads the channel, and run/stderr read it in runUntilTerm.
	termCh := make(chan os.Signal, 1)
	signal.Notify(termCh, syscall.SIGTERM)

	logStart(args)
	mode := nextMode()

	switch {
	case mode == "run" || mode == "":
		runUntilTerm(termCh)
	case strings.HasPrefix(mode, "exit:"):
		os.Exit(atoi(strings.TrimPrefix(mode, "exit:")))
	case strings.HasPrefix(mode, "exit-after:"):
		parts := strings.SplitN(strings.TrimPrefix(mode, "exit-after:"), ":", 2)
		// Like real ffmpeg: SIGTERM before the timer exits 255 at once.
		select {
		case <-termCh:
			os.Exit(255)
		case <-time.After(time.Duration(atoi(parts[0])) * time.Millisecond):
		}
		code := 0
		if len(parts) == 2 {
			code = atoi(parts[1])
		}
		os.Exit(code)
	case mode == "ignore-term":
		// Read and discard SIGTERMs forever. Blocking on a loop that receives
		// (rather than a bare select{}) keeps the runtime's deadlock detector
		// from killing us, and makes the "ignore" explicit. Only SIGKILL ends us.
		for range termCh {
		}
	case strings.HasPrefix(mode, "stderr:"):
		line := strings.Repeat("x", 599) + "\n"
		for i := 0; i < atoi(strings.TrimPrefix(mode, "stderr:")); i++ {
			fmt.Fprint(os.Stderr, line)
		}
		runUntilTerm(termCh)
	default:
		fmt.Fprintln(os.Stderr, "fakeff: unknown mode", mode)
		os.Exit(2)
	}
}

// grab plays a one-frame ffmpeg run. It is logged so tests can check its
// arguments and its order relative to publisher starts.
func grab(args []string) {
	logStart(args)
	mode := os.Getenv("FAKEFF_GRAB")
	switch {
	case mode == "fail":
		os.Exit(1)
	case mode == "empty":
		return
	case strings.HasPrefix(mode, "slow:"):
		time.Sleep(time.Duration(atoi(strings.TrimPrefix(mode, "slow:"))) * time.Millisecond)
	}
	if err := os.WriteFile(args[len(args)-1], []byte{1, 2, 3, 4}, 0o644); err != nil {
		os.Exit(1)
	}
}

// runUntilTerm blocks until SIGTERM, then exits 255 like real ffmpeg does.
func runUntilTerm(ch <-chan os.Signal) {
	<-ch
	os.Exit(255)
}

// logStart appends one line per start. O_APPEND makes each small write atomic
// with respect to other fakes appending to the same file.
func logStart(args []string) {
	path := os.Getenv("FAKEFF_LOG")
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "%d %d %s\n", time.Now().UnixMilli(), os.Getpid(), strings.Join(args, " "))
}

// nextMode pops the first line of FAKEFF_MODE_FILE if it has one, otherwise
// falls back to FAKEFF_MODE. The file is flock'ed so concurrent starts each
// pop a distinct line.
func nextMode() string {
	mode := os.Getenv("FAKEFF_MODE")
	path := os.Getenv("FAKEFF_MODE_FILE")
	if path == "" {
		return mode
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return mode
	}
	defer f.Close()
	if syscall.Flock(int(f.Fd()), syscall.LOCK_EX) != nil {
		return mode
	}
	defer syscall.Flock(int(f.Fd()), syscall.LOCK_UN)

	data, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return mode
	}
	first, rest, _ := strings.Cut(string(data), "\n")
	if err := os.WriteFile(path, []byte(rest), 0o644); err != nil {
		return mode
	}
	return strings.TrimSpace(first)
}

func contains(args []string, want string) bool {
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}

func atoi(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}
