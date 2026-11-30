package publisher

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestReelArgs(t *testing.T) {
	video := "/v/a b's.mp4"
	want := []string{"-nostdin", "-hide_banner", "-loglevel", "warning", "-re", "-stream_loop", "-1",
		"-i", video, "-an", "-c:v", "copy", "-f", "rtsp", "-rtsp_transport", "tcp", "rtsp://h/x"}
	if got := ReelArgs(video, true, "rtsp://h/x", "tcp"); !reflect.DeepEqual(got, want) {
		t.Errorf("loop: got %q", got)
	}
	want = []string{"-nostdin", "-hide_banner", "-loglevel", "warning", "-re",
		"-i", video, "-an", "-c:v", "copy", "-f", "rtsp", "-rtsp_transport", "udp", "rtsp://h/x"}
	if got := ReelArgs(video, false, "rtsp://h/x", "udp"); !reflect.DeepEqual(got, want) {
		t.Errorf("no loop: got %q", got)
	}
}

func TestResumeStillGrabArgs(t *testing.T) {
	want := []string{"-nostdin", "-hide_banner", "-loglevel", "warning", "-re", "-f", "concat", "-safe", "0",
		"-i", "/l.txt", "-an", "-c:v", "copy", "-f", "rtsp", "-rtsp_transport", "tcp", "u"}
	if got := ResumeArgs("/l.txt", "u", "tcp"); !reflect.DeepEqual(got, want) {
		t.Errorf("resume: got %q", got)
	}
	want = []string{"-nostdin", "-hide_banner", "-loglevel", "warning", "-re", "-loop", "1", "-framerate", "25",
		"-i", "/s.png", "-an", "-c:v", "libx264", "-preset", "ultrafast", "-tune", "stillimage",
		"-pix_fmt", "yuv420p", "-g", "25", "-bf", "0", "-f", "rtsp", "-rtsp_transport", "tcp", "u"}
	if got := StillArgs("/s.png", "u", "tcp"); !reflect.DeepEqual(got, want) {
		t.Errorf("still: got %q", got)
	}
	want = []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-ss", "12.340",
		"-i", "/v/a b.mp4", "-frames:v", "1", "/o.png"}
	if got := GrabFrameArgs("/v/a b.mp4", 12.34, "/o.png"); !reflect.DeepEqual(got, want) {
		t.Errorf("grab: got %q", got)
	}
}

func TestResumeList(t *testing.T) {
	got := ResumeList("/v/it's.mp4", 7, 100, 1000*time.Second)
	file := `file '/v/it'\''s.mp4'`
	want := "ffconcat version 1.0\n" + file + "\ninpoint 7\n" + strings.Repeat(file+"\n", 10)
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}
