package publisher

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Process is a running FFmpeg child. It is deliberately NOT built with
// exec.CommandContext: cancelling a context would SIGKILL the child, but
// publishers need a graceful SIGTERM first (see Stop).
type Process struct {
	cmd      *exec.Cmd
	done     chan struct{}
	exitCode int // written before close(done); read only after <-done
	tail     tail
	killOnce sync.Once
}

// Start launches ffmpegPath with args in its own process group and begins
// capturing stderr.
func Start(ffmpegPath string, args []string) (*Process, error) {
	cmd := exec.Command(ffmpegPath, args...)
	// Own process group: Ctrl-C in the terminal goes to the foreground group
	// only, so the simulator controls child shutdown itself, and we can
	// signal the whole group.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &Process{cmd: cmd, done: make(chan struct{})}

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		p.readLines(bufio.NewReaderSize(stderr, 4096))
	}()
	go func() {
		// Wait closes the pipe, so it must only run after the reader hit EOF
		// or buffered output would be lost.
		<-readerDone
		_ = cmd.Wait()
		p.exitCode = cmd.ProcessState.ExitCode() // -1 when killed by a signal
		close(p.done)
	}()
	return p, nil
}

// readLines feeds stderr into the tail. ReadSlice returns ErrBufferFull for
// lines longer than the buffer; we keep the first part and discard the rest
// of that line so memory stays bounded.
func (p *Process) readLines(r *bufio.Reader) {
	var cur []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(cur) < tailLineSize {
			cur = append(cur, chunk...)
		}
		if err == bufio.ErrBufferFull {
			continue // same line continues
		}
		if len(cur) > 0 {
			p.tail.add(strings.TrimRight(string(cur), "\r\n"))
			cur = cur[:0]
		}
		if err != nil {
			return // io.EOF (child closed stderr) or read error
		}
	}
}

// PID returns the child's process id.
func (p *Process) PID() int { return p.cmd.Process.Pid }

// Done is closed after the child has been reaped.
func (p *Process) Done() <-chan struct{} { return p.done }

// ExitCode is valid after Done; -1 if the child ended by a signal.
func (p *Process) ExitCode() int { return p.exitCode }

// Tail returns a copy of the last stderr lines.
func (p *Process) Tail() []string { return p.tail.snapshot() }

// signal sends sig to the whole process group (-pid; the child is its group
// leader thanks to Setpgid) so anything FFmpeg spawned dies too. It is a
// no-op once the child is reaped, so we never signal a recycled PID. A tiny
// window between the check and the kill remains, but the group id stays
// reserved while any member lives, which makes reuse practically impossible.
func (p *Process) signal(sig syscall.Signal) {
	select {
	case <-p.done:
		return
	default:
	}
	_ = syscall.Kill(-p.PID(), sig)
}

// Stop sends SIGTERM, waits up to timeout for exit, then SIGKILLs, and
// always waits until the child is reaped. Safe to call repeatedly and after
// the process has already exited.
func (p *Process) Stop(timeout time.Duration) {
	p.signal(syscall.SIGTERM)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
		p.Kill()
	}
}

// Kill sends SIGKILL and waits until the child is reaped. Safe to repeat.
func (p *Process) Kill() {
	p.signal(syscall.SIGKILL)
	<-p.done
}

// GrabFrame writes one frame of video at posSeconds to png. It is short
// lived, so exec.CommandContext (kill on cancel) is appropriate here.
func GrabFrame(ctx context.Context, ffmpegPath, video string, posSeconds float64, png string) error {
	cmd := exec.CommandContext(ctx, ffmpegPath, GrabFrameArgs(video, posSeconds, png)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		var t tail
		for _, l := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			if l != "" {
				t.add(l)
			}
		}
		lines := t.snapshot()
		if len(lines) > 5 {
			lines = lines[len(lines)-5:]
		}
		if ctx.Err() != nil {
			err = errors.Join(ctx.Err(), err)
		}
		return fmt.Errorf("grab frame: %w: %s", err, strings.Join(lines, " | "))
	}
	return nil
}
