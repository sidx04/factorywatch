package camera

// The live freeze (frozen_video failure): the reel publisher is swapped for
// a still-image publisher showing the frame that was on screen, and later
// swapped back to the reel at the position it would have reached by then.
//
// MediaMTX drops every reader when a new publisher takes a path, so each swap
// looks like a brief disconnect to readers (spec: measured behaviour). The
// camera's status stays running throughout: a publisher is alive the whole
// time, and the startup grace is not re-entered for a swap.

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"factorywatch/simulator/internal/publisher"
)

const (
	// grabTimeout bounds the frame grab, which runs synchronously in the
	// loop (commands queue meanwhile; State() snapshots are unaffected).
	grabTimeout = 10 * time.Second
	// resumeCover is how long a resume list plays before FFmpeg reaches its
	// end and the reel restarts at offset 0 (spec: 7 days).
	resumeCover = 7 * 24 * time.Hour
	// reasonCleared is the failure-end reason for DELETE /failures. A freeze
	// ended early counts the time actually frozen, not the requested time.
	reasonCleared = "cleared"
)

// freezeFiles returns the frame and resume-list paths in the fleet's temp
// dir: <TempDir>/<CAM>.png and <TempDir>/<CAM>.ffconcat. Fixed names, so a
// later freeze overwrites instead of piling files up.
func (l *loop) freezeFiles() (png, list string) {
	stem := fileStem(l.c.cfg.ID)
	return filepath.Join(l.c.opts.TempDir, stem+".png"), filepath.Join(l.c.opts.TempDir, stem+".ffconcat")
}

// fileStem keeps a camera ID usable as a file name: anything outside
// [A-Za-z0-9._-] (a "/" above all) becomes "_". Config does not restrict IDs,
// and a path separator would otherwise escape the temp dir.
func fileStem(id string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			return r
		}
		return '_'
	}, id)
}

// injectFreeze implements frozen_video on a running camera (checked by
// handleInject): grab the frame, stop the reel, start the still publisher.
// If the grab fails, nothing has changed yet: the reel keeps running and the
// request fails (HTTP 500).
func (l *loop) injectFreeze(r FailureRequest, reply chan result) {
	now := time.Now()
	if l.st.ReelStartedAt == nil || l.st.ReelOffsetSeconds == nil {
		// Unreachable: running with no active failure means a reel publisher.
		reply <- l.result(fmt.Errorf("frozen_video: no reel publisher to freeze"))
		return
	}
	// The same value is reported as frozen_position_seconds and passed to
	// the grab, so the reported position is exactly the frame shown.
	d := l.c.cfg.DurationSeconds
	pos := grabPosition(Position(*l.st.ReelOffsetSeconds, *l.st.ReelStartedAt, now, d), d)

	png, _ := l.freezeFiles()
	if err := l.grab(pos, png); err != nil {
		l.log.Error("frozen_video: frame grab failed; reel untouched", "op", "failure_start",
			"type", FailureFrozenVideo, "position_seconds", pos, "error", err)
		reply <- l.result(fmt.Errorf("frozen_video: %w", err))
		return
	}

	// The duration counts from the request (like timed_interruption), so
	// the time frozen matches "how long the reel would have kept playing".
	secs := *r.DurationSeconds
	end := now.Add(time.Duration(secs * float64(durationScale)))
	l.st.ActiveFailure = &ActiveFailure{
		Type: FailureFrozenVideo, StartedAt: now,
		DurationSeconds: &secs, EndsAt: &end, FrozenPositionSeconds: &pos,
	}
	l.log.Info("failure injected", "op", "failure_start", "type", FailureFrozenVideo, "pid", *l.st.PID,
		"duration_seconds", secs, "ends_at", end, "frozen_position_seconds", pos)

	// Not published until the still is up: a snapshot taken meanwhile shows
	// the reel as it was, never a half-swapped camera.
	l.stopProcess()
	o := l.c.opts
	if err := l.swapTo(publisher.StillArgs(png, o.RTSPURL, o.Transport), nil); err != nil {
		_ = os.Remove(png)
		l.swapFailed("start still publisher", err)
		reply <- l.result(fmt.Errorf("frozen_video: start still publisher: %w", err))
		return
	}
	l.stillPNG = png
	l.failureEnd = time.NewTimer(time.Until(end)) // a negative wait fires at once
	l.publish()
	reply <- l.result(nil)
}

// reelFPS is the frame rate of every reel (fixed by the reel builder, see
// the spec's reel format).
const reelFPS = 25

// grabPosition rounds pos to the millisecond the grab is given (-ss %.3f)
// and keeps it at or before the start of the reel's last frame (d is the
// reel duration). A seek past that start lands after the last frame, where
// FFmpeg exits 0 without writing an image (checked with real FFmpeg: -ss
// 2.990 on a 3.000 s reel writes nothing, 2.950 works), so a freeze in the
// last 40 ms of a reel would fail. Showing the last frame is what the
// camera was displaying anyway. An unknown duration (<= 0) is not clamped.
func grabPosition(pos, d float64) float64 {
	pos = math.Round(pos*1000) / 1000
	if d > 0 {
		last := math.Round(max(0, d-1.0/reelFPS)*1000) / 1000 // also -ss %.3f exact
		pos = min(pos, last)
	}
	return pos
}

// grab writes the frame at pos to png. GrabFrame trusts FFmpeg's exit code,
// so the image is checked here: FFmpeg can exit 0 without writing a frame
// (e.g. -ss past the last frame), and publishing a missing PNG would make the
// still publisher die at once. The stale file is removed first so an image
// left by an earlier freeze cannot pass that check.
func (l *loop) grab(pos float64, png string) error {
	_ = os.Remove(png)
	// Derived from Run's context: shutdown cancels a running grab (the
	// child is killed) instead of waiting out the timeout.
	ctx, cancel := context.WithTimeout(l.ctx, grabTimeout)
	defer cancel()
	if err := publisher.GrabFrame(ctx, l.c.opts.FFmpegPath, l.c.cfg.VideoPath, pos, png); err != nil {
		return err
	}
	if fi, err := os.Stat(png); err != nil || fi.Size() == 0 {
		_ = os.Remove(png)
		return fmt.Errorf("grab frame: ffmpeg exited 0 but wrote no image to %s", png)
	}
	return nil
}

// resumeFreeze ends a freeze (timer or DELETE): stop the still publisher and
// resume the reel where it would be had the camera kept recording. Like
// the end of an interruption, it is not an automatic restart: the retry
// counter, RestartCount and AutoRestarts are left alone. The failure has
// already been dropped by endFailure.
func (l *loop) resumeFreeze(f *ActiveFailure, reason string, reply chan result) {
	l.stopProcess() // also removes the frozen frame

	frozenFor := *f.DurationSeconds
	if reason == reasonCleared {
		frozenFor = time.Since(f.StartedAt).Seconds()
	}
	off := ResumeOffset(*f.FrozenPositionSeconds, frozenFor, l.c.cfg.DurationSeconds)
	args, off := l.resumeArgs(off)
	if err := l.swapTo(args, &off); err != nil {
		l.swapFailed("start resume publisher", err)
	} else {
		l.publish()
	}
	if reply != nil {
		reply <- l.result(nil)
	}
}

// resumeArgs picks the publisher for a resume at offset off. Offset 0 is the
// ordinary reel. Anything else needs a concat list: -ss combined with
// -stream_loop restarts every later loop at the -ss point too (spec:
// measured FFmpeg behaviour), while a list with "inpoint <off>" followed by
// the whole reel again plays on exactly. If the list cannot be written, the
// reel starts at 0 instead, so the reported position stays true.
func (l *loop) resumeArgs(off int) ([]string, int) {
	o, cfg := l.c.opts, l.c.cfg
	if off == 0 {
		return publisher.ReelArgs(cfg.VideoPath, cfg.Loop, o.RTSPURL, o.Transport), 0
	}
	cover := resumeCover
	if !cfg.Loop {
		cover = 0 // a non-looping reel plays from off to its end once, then stops
	}
	_, list := l.freezeFiles()
	body := publisher.ResumeList(cfg.VideoPath, off, cfg.DurationSeconds, cover)
	if err := os.WriteFile(list, []byte(body), 0o644); err != nil {
		l.log.Error("cannot write resume list; resuming the reel at offset 0", "op", "start", "error", err)
		return publisher.ReelArgs(cfg.VideoPath, cfg.Loop, o.RTSPURL, o.Transport), 0
	}
	return publisher.ResumeArgs(list, o.RTSPURL, o.Transport), off
}

// swapTo launches a publisher in place of the one stopProcess just stopped,
// keeping the camera running: no starting status, no grace timer, and
// runningSince untouched, so the stable-run clock of the restart policy
// (Task 4) spans the whole freeze. reelOffset nil means a still publisher
// (no reel position). It does not publish; the caller does.
func (l *loop) swapTo(args []string, reelOffset *int) error {
	p, err := publisher.Start(l.c.opts.FFmpegPath, args)
	if err != nil {
		return err
	}
	l.c.opts.Counters.Starts.Add(1)
	l.proc = p
	now := time.Now()
	pid := p.PID()
	l.st.PID = &pid
	l.st.StartedAt = &now
	if reelOffset != nil {
		l.st.ReelStartedAt, l.st.ReelOffsetSeconds = &now, reelOffset
	} else {
		l.st.ReelStartedAt, l.st.ReelOffsetSeconds = nil, nil
	}
	attrs := []any{"op", "start", "pid", pid, "status", l.st.Status, "still", reelOffset == nil}
	if reelOffset != nil {
		// Dereference: the logger would print a *int as its address.
		attrs = append(attrs, "reel_offset", *reelOffset)
	}
	l.log.Info("publisher swapped in", attrs...)
	return nil
}

// swapFailed handles a publisher that could not be launched during a swap,
// like launch does: the camera is failed and the restart policy decides.
// Any active failure (the freeze) ends first, so the policy is not
// suspended by it.
func (l *loop) swapFailed(what string, err error) {
	l.dropFailure("publisher failed to launch")
	msg := what + ": " + err.Error()
	l.noteStableRun()
	l.clearProcess()
	l.st.Status = Failed
	l.st.LastError = &msg
	l.log.Error("publisher failed to launch", "op", "start", "error", err)
	l.scheduleRestart()
	l.publish()
	l.settle(nil)
}

// removeStill deletes the frozen frame once its publisher is gone.
func (l *loop) removeStill() {
	if l.stillPNG != "" {
		_ = os.Remove(l.stillPNG)
		l.stillPNG = ""
	}
}
