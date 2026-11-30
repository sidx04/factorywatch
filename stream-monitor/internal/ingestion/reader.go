package ingestion

import (
	"bufio"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Frame is one sampled gray frame and when Go received it (monotonic clock).
type Frame struct {
	Pixels []byte
	At     time.Time
}

// Reader is one running FFmpeg reader process.
// Like the simulator's publisher it is NOT built with
// exec.CommandContext: cancelling a context would SIGKILL at once,
// but we want SIGTERM first.
type Reader struct {
	cmd      *exec.Cmd
	frames   chan Frame
	done     chan struct{}
	exitCode int // written before close(done); read only after <-done
	tail     tail
	dropped  atomic.Uint64
	killOnce sync.Once
}

// Start launches ffmpegPath with args in its own process group, and starts
// two goroutines: one cuts stdout into frames of frameSize bytes, one keeps
// a bounded tail of stderr.
func Start(ffmpegPath string, args []string, frameSize int) (*Reader, error) {
	cmd := exec.Command(ffmpegPath, args...)
	// Own process group: Ctrl-C in the terminal reaches only the foreground
	// group, so the monitor decides when readers stop, and we can signal the
	// whole group.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	r := &Reader{
		cmd:    cmd,
		frames: make(chan Frame, 1),
		done:   make(chan struct{}),
	}

	var pipes sync.WaitGroup
	pipes.Add(2)
	// first reader reads frameBytes bytes per frame
	go func() {
		defer pipes.Done()
		r.readFrames(stdout, frameSize)
	}()
	// second one reads error logs
	go func() {
		defer pipes.Done()
		r.readLines(bufio.NewReaderSize(stderr, 4096))
	}()
	go func() {
		// Wait closes the pipes, so it must only run after both readers hit
		// EOF, or buffered output would be lost.
		pipes.Wait()
		_ = cmd.Wait()
		r.exitCode = cmd.ProcessState.ExitCode() // -1 when killed by a signal
		close(r.done)
	}()
	return r, nil
}

// readFrames reads exactly frameSize bytes per frame. A short read at the
// end (FFmpeg died mid-frame) returns io.ErrUnexpectedEOF and is discarded.
func (r *Reader) readFrames(stdout io.Reader, frameSize int) {
	for {
		buf := make([]byte, frameSize)
		if _, err := io.ReadFull(stdout, buf); err != nil {
			// Drain anything left so FFmpeg is never blocked on a full pipe
			// while we wait for it to exit.
			_, _ = io.Copy(io.Discard, stdout)
			return
		}
		r.offer(Frame{Pixels: buf, At: time.Now()})
	}
}

// offer hands a frame to the consumer without ever blocking. The channel holds at
// most one frame; if the consumer has not taken the previous one, it is
// replaced (latest wins) and counted as dropped. This goroutine is the only
// sender, so after emptying the channel the second send cannot block.
func (r *Reader) offer(f Frame) {
	select {
	case r.frames <- f:
		return
	default:
	}
	select {
	case <-r.frames:
		r.dropped.Add(1)
	default: // the consumer took it in between
	}
	r.frames <- f
}

// readLines keeps reading FFmpeg's stderr (its log messages) for as
// long as the process runs, and stores the last 50 lines, each cut to
// 512 bytes, inside of r.tail
func (r *Reader) readLines(br *bufio.Reader) {
	var cur []byte
	for {
		chunk, err := br.ReadSlice('\n')
		if len(cur) < tailLineSize {
			cur = append(cur, chunk...)
		}
		if err == bufio.ErrBufferFull {
			continue // same line continues
		}
		if len(cur) > 0 {
			r.tail.add(strings.TrimRight(string(cur), "\r\n"))
			cur = cur[:0]
		}
		if err != nil {
			return
		}
	}
}

// Frames delivers sampled frames; capacity 1, latest wins.
// Frames are never closed until Done returns a signal stating
// that the process has ended.
func (r *Reader) Frames() <-chan Frame { return r.frames }

// Done is closed after stdout and stderr hit EOF and the process is reaped.
func (r *Reader) Done() <-chan struct{} { return r.done }

// ExitCode is valid after Done; -1 if the process ended by a signal.
func (r *Reader) ExitCode() int { return r.exitCode }

// LastLine is the last non-empty stderr line (FFmpeg's error, usually).
func (r *Reader) LastLine() string { return r.tail.last() }

// Tail returns a copy of the last stderr lines.
func (r *Reader) Tail() []string { return r.tail.snapshot() }

func (r *Reader) PID() int { return r.cmd.Process.Pid }

// Dropped counts frames replaced before the consumer took them.
func (r *Reader) Dropped() uint64 { return r.dropped.Load() }

// signal sends sig to the whole process group; a no-op once reaped, so a
// recycled PID is never signalled.
func (r *Reader) signal(sig syscall.Signal) {
	select {
	case <-r.done:
		return
	default:
	}
	_ = syscall.Kill(-r.PID(), sig)
}

// Stop sends SIGTERM, waits up to timeout, then SIGKILLs, and always waits
// until the process is reaped. Safe to call repeatedly.
func (r *Reader) Stop(timeout time.Duration) {
	r.signal(syscall.SIGTERM)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-r.done:
	case <-timer.C:
		r.Kill()
	}
}

// Kill sends SIGKILL and waits until the process is reaped. Safe to repeat.
func (r *Reader) Kill() {
	r.killOnce.Do(func() { r.signal(syscall.SIGKILL) })
	<-r.done
}
