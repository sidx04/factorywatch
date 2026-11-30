// Package ingestion runs one FFmpeg reader process per connection attempt and
// turns its stdout into fixed-size gray frames.
package ingestion

import "fmt"

// Args builds the reader command (without the binary). FFmpeg decodes the
// RTSP stream, keeps fps frames per second, shrinks them to width x height,
// converts to 8-bit gray, and writes them back to back to stdout with no
// header: every width*height bytes is one frame.
//
// -timeout is FFmpeg's RTSP socket timeout in microseconds (5 s); it stops a
// connect to a dead server from hanging. Measured: it does not end a session
// whose publisher is paused (see the measurements doc, section 3c).
func Args(url string, fps, width, height int) []string {
	return []string{
		"-nostdin", "-hide_banner", "-loglevel", "warning",
		"-rtsp_transport", "tcp", "-timeout", "5000000",
		"-i", url,
		"-an", "-vf", fmt.Sprintf("fps=%d,scale=%d:%d,format=gray", fps, width, height),
		"-f", "rawvideo", "pipe:1",
	}
}
