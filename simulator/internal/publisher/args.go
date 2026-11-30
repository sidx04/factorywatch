// Package publisher builds FFmpeg command lines and supervises FFmpeg
// processes that publish a video (or a still image) to an RTSP server.
package publisher

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Every argument is its own slice element and FFmpeg is started without a
// shell, so a video path containing spaces or quotes needs no escaping here.

var common = []string{"-nostdin", "-hide_banner", "-loglevel", "warning", "-re"}

func rtspOut(transport, url string) []string {
	return []string{"-f", "rtsp", "-rtsp_transport", transport, url}
}

// ReelArgs publishes a video from its start, copying the video stream.
func ReelArgs(video string, loop bool, url, transport string) []string {
	a := append([]string{}, common...)
	if loop {
		a = append(a, "-stream_loop", "-1")
	}
	a = append(a, "-i", video, "-an", "-c:v", "copy")
	return append(a, rtspOut(transport, url)...)
}

// ResumeArgs publishes from an ffconcat list (see ResumeList), used to
// start a reel part-way through after a freeze.
func ResumeArgs(listPath, url, transport string) []string {
	a := append([]string{}, common...)
	a = append(a, "-f", "concat", "-safe", "0", "-i", listPath, "-an", "-c:v", "copy")
	return append(a, rtspOut(transport, url)...)
}

// StillArgs publishes a PNG as a 25 fps frozen-video stream (re-encoded,
// since a single image cannot be stream-copied).
func StillArgs(png, url, transport string) []string {
	a := append([]string{}, common...)
	a = append(a, "-loop", "1", "-framerate", "25", "-i", png, "-an",
		"-c:v", "libx264", "-preset", "ultrafast", "-tune", "stillimage",
		"-pix_fmt", "yuv420p", "-g", "25", "-bf", "0")
	return append(a, rtspOut(transport, url)...)
}

// GrabFrameArgs extracts one frame at posSeconds into a PNG.
func GrabFrameArgs(video string, posSeconds float64, png string) []string {
	return []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-ss", strconv.FormatFloat(posSeconds, 'f', 3, 64), "-i", video, "-frames:v", "1", png}
}

// ResumeList renders an ffconcat file that plays video from offsetSeconds
// to its end once, then repeats it from the start enough times to cover
// `cover; i.e. upper bound of (cover÷duration) repeats.
//
// FFmpeg's -stream_loop cannot start mid-file, hence the list.
func ResumeList(video string, offsetSeconds int, durationSeconds float64, cover time.Duration) string {
	// ffconcat single-quoted strings have no escapes; a quote is written by
	// closing the string, emitting an escaped quote, and reopening: '\''
	line := "file '" + strings.ReplaceAll(video, "'", `'\''`) + "'\n"
	var b strings.Builder
	b.WriteString("ffconcat version 1.0\n")
	b.WriteString(line)
	fmt.Fprintf(&b, "inpoint %d\n", offsetSeconds)
	repeats := int(math.Ceil(cover.Seconds() / durationSeconds))
	for range repeats {
		b.WriteString(line)
	}
	return b.String()
}
