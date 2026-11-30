package ingestion

import (
	"reflect"
	"testing"
)

func TestArgs(t *testing.T) {
	got := Args("rtsp://h:8554/CAM-001", 2, 32, 18)
	want := []string{
		"-nostdin", "-hide_banner", "-loglevel", "warning",
		"-rtsp_transport", "tcp", "-timeout", "5000000",
		"-i", "rtsp://h:8554/CAM-001",
		"-an", "-vf", "fps=2,scale=32:18,format=gray",
		"-f", "rawvideo", "pipe:1",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
}
