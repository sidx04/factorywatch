package ingestion

import "sync"

const (
	tailLines    = 50
	tailLineSize = 512
)

// tail keeps the last tailLines lines of FFmpeg's stderr, each cut to
// tailLineSize bytes, so a chatty or broken FFmpeg cannot grow memory without
// bound. (Copied from the simulator's publisher package: Go's internal/
// packages cannot be imported across modules.) Written by the stderr goroutine,
// read by others, hence the mutex.
type tail struct {
	mu    sync.Mutex
	lines []string
}

func (t *tail) add(line string) {
	if len(line) > tailLineSize {
		line = line[:tailLineSize]
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.lines) == tailLines {
		copy(t.lines, t.lines[1:])
		t.lines = t.lines[:tailLines-1]
	}
	t.lines = append(t.lines, line)
}

// snapshot returns a copy, so callers cannot race with later add calls.
func (t *tail) snapshot() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.lines...)
}

// last returns the most recent non-empty line, or "".
func (t *tail) last() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.lines) - 1; i >= 0; i-- {
		if t.lines[i] != "" {
			return t.lines[i]
		}
	}
	return ""
}
