// Command fakereader stands in for the FFmpeg reader in unit tests.
//
// It accepts the reader's real arguments (see ingestion.Args) and uses two of
// them: the URL after "-i" and the "-vf" filter, from which it takes the frame
// size (scale=W:H) and the rate (fps=N).
//
// Contract:
//
//   - Frame interval: $FAKEREADER_INTERVAL_MS if set, else 1000/fps ms.
//     The first frame is written at once.
//   - If $FAKEREADER_LOG is set, append "<unix-ms> <pid> <url>" to it on start.
//   - Mode: the first line popped off the mode file if that file is non-empty,
//     else $FAKEREADER_MODE (default "changing"). The mode file is
//     $FAKEREADER_MODE_DIR/<last path segment of the url> when
//     FAKEREADER_MODE_DIR is set (per-camera modes, e.g. ".../CAM-001"),
//     otherwise $FAKEREADER_MODE_FILE.
//   - Modes:
//     changing                   frame k is all bytes (k*10)%256, until SIGTERM
//     still                      every frame all bytes 77, until SIGTERM
//     silent                     no output until SIGTERM
//     frames-then-exit:<n>:<c>   n changing frames, then exit c
//     exit:<c>                   print FFmpeg's three 404 lines to stderr, exit c
//     partial                    one full frame, half a frame, exit 1
//     ignore-term                changing frames; SIGTERM is ignored
//   - SIGTERM exits 255, like FFmpeg. The handler is installed before the log
//     line is written, so a test that waits for the log line never races it.
package main

import (
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	termCh := make(chan os.Signal, 1)
	signal.Notify(termCh, syscall.SIGTERM)

	url, fps, size := parseArgs(os.Args[1:])
	logStart(url)
	mode := nextMode(url)

	interval := time.Second / time.Duration(fps)
	if ms, err := strconv.Atoi(os.Getenv("FAKEREADER_INTERVAL_MS")); err == nil && ms > 0 {
		interval = time.Duration(ms) * time.Millisecond
	}

	switch {
	case mode == "" || mode == "changing":
		emit(termCh, size, interval, -1, changingValue)
	case mode == "still":
		emit(termCh, size, interval, -1, func(int) byte { return 77 })
	case mode == "silent":
		<-termCh
		os.Exit(255)
	case strings.HasPrefix(mode, "frames-then-exit:"):
		parts := strings.SplitN(strings.TrimPrefix(mode, "frames-then-exit:"), ":", 2)
		emit(termCh, size, interval, atoi(parts[0]), changingValue)
		os.Exit(atoi(parts[1]))
	case strings.HasPrefix(mode, "exit:"):
		fmt.Fprintf(os.Stderr, "[in#0 @ 0x0] Error opening input: Server returned 404 Not Found\n")
		fmt.Fprintf(os.Stderr, "Error opening input file %s.\n", url)
		fmt.Fprintf(os.Stderr, "Error opening input files: Server returned 404 Not Found\n")
		os.Exit(atoi(strings.TrimPrefix(mode, "exit:")))
	case mode == "partial":
		write(frameOf(size, 0))
		write(frameOf(size, 10)[:size/2])
		os.Exit(1)
	case mode == "ignore-term":
		signal.Ignore(syscall.SIGTERM)
		emit(make(chan os.Signal), size, interval, -1, changingValue)
	default:
		fmt.Fprintf(os.Stderr, "fakereader: unknown mode %q\n", mode)
		os.Exit(2)
	}
}

func changingValue(k int) byte { return byte((k * 10) % 256) }

// emit writes n frames (n < 0: forever) with value(k), one per interval.
// SIGTERM on termCh exits 255.
func emit(termCh <-chan os.Signal, size int, interval time.Duration, n int, value func(int) byte) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for k := 0; n < 0 || k < n; k++ {
		if k > 0 {
			select {
			case <-termCh:
				os.Exit(255)
			case <-ticker.C:
			}
		}
		write(frameOf(size, value(k)))
	}
}

func frameOf(size int, v byte) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = v
	}
	return b
}

func write(b []byte) {
	if _, err := os.Stdout.Write(b); err != nil {
		os.Exit(1) // reader went away
	}
}

func parseArgs(args []string) (url string, fps, size int) {
	fps, size = 2, 32*18
	for i := 0; i+1 < len(args); i++ {
		switch args[i] {
		case "-i":
			url = args[i+1]
		case "-vf":
			for f := range strings.SplitSeq(args[i+1], ",") {
				switch {
				case strings.HasPrefix(f, "fps="):
					fps = atoi(strings.TrimPrefix(f, "fps="))
				case strings.HasPrefix(f, "scale="):
					wh := strings.SplitN(strings.TrimPrefix(f, "scale="), ":", 2)
					size = atoi(wh[0]) * atoi(wh[1])
				}
			}
		}
	}
	if fps < 1 {
		fps = 1
	}
	return url, fps, size
}

func logStart(url string) {
	path := os.Getenv("FAKEREADER_LOG")
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "%d %d %s\n", time.Now().UnixMilli(), os.Getpid(), url)
}

// nextMode pops the first line of the mode file, falling back to $FAKEREADER_MODE.
func nextMode(url string) string {
	file := os.Getenv("FAKEREADER_MODE_FILE")
	if dir := os.Getenv("FAKEREADER_MODE_DIR"); dir != "" {
		file = filepath.Join(dir, url[strings.LastIndex(url, "/")+1:])
	}
	if file != "" {
		if b, err := os.ReadFile(file); err == nil {
			lines := strings.SplitN(string(b), "\n", 2)
			if first := strings.TrimSpace(lines[0]); first != "" {
				rest := ""
				if len(lines) == 2 {
					rest = lines[1]
				}
				_ = os.WriteFile(file, []byte(rest), 0o644)
				return first
			}
		}
	}
	return os.Getenv("FAKEREADER_MODE")
}

func atoi(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fakereader: bad number %q\n", s)
		os.Exit(2)
	}
	return n
}
