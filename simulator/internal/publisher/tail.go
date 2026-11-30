package publisher

import "sync"

const (
	tailLines    = 50
	tailLineSize = 512
)

// tail keeps the last tailLines lines of a stream, each cut to tailLineSize
// bytes, so a chatty or broken FFmpeg cannot grow memory without bound.
// It is written by the stderr-reader goroutine and read from others, hence
// the mutex.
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
		// Drop the oldest by shifting; 50 entries makes this cheap.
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
