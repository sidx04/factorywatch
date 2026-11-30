package camera

import (
	"math"
	"testing"
	"time"
)

func TestPosition(t *testing.T) {
	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name    string
		offset  int
		elapsed time.Duration
		dur     float64
		want    float64
	}{
		{"offset plus elapsed", 10, 5 * time.Second, 100, 15},
		{"wraps past the end", 98, 5 * time.Second, 100, 3},
		{"several loops", 0, 250 * time.Second, 100, 50},
		{"fractional duration", 0, 110 * time.Second, 109.56, 0.44},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Position(tt.offset, t0, t0.Add(tt.elapsed), tt.dur)
			if math.Abs(got-tt.want) > 1e-9 {
				t.Errorf("Position(%d, +%v, %v) = %v, want %v", tt.offset, tt.elapsed, tt.dur, got, tt.want)
			}
		})
	}
}

// TestResumeOffset is Review Focus 4: a freeze near the end of the reel must
// wrap to the start instead of pointing past the end.
func TestResumeOffset(t *testing.T) {
	tests := []struct {
		pos, frozenFor, dur float64
		want                int
	}{
		{10.4, 5, 100, 15},
		{97.5, 5, 109.56, 102},
		{107.0, 5, 109.56, 2}, // 112 wraps past 109.56
		{0, 0, 100, 0},
		{99.9, 0.1, 100, 0}, // lands exactly on the end: that is offset 0
	}
	for _, tt := range tests {
		if got := ResumeOffset(tt.pos, tt.frozenFor, tt.dur); got != tt.want {
			t.Errorf("ResumeOffset(%v, %v, %v) = %d, want %d", tt.pos, tt.frozenFor, tt.dur, got, tt.want)
		}
	}
}

func TestStatePositionNullWhenNotPublishingReel(t *testing.T) {
	withScale(t)
	c := newTestCamera(t, "run", policyOn)
	if p := c.State().PositionSeconds; p != nil {
		t.Errorf("stopped: PositionSeconds = %v, want nil", *p)
	}

	t0 := time.Now()
	mustRunning(t)(c.Start(t.Context()))
	waitStarts(t, 1)
	s := c.State()
	elapsed := time.Since(t0).Seconds()
	if s.PositionSeconds == nil {
		t.Fatal("running: PositionSeconds = nil, want the reel position")
	}
	if p := *s.PositionSeconds; p < 0 || p > elapsed+0.2 {
		t.Errorf("running from offset 0: position = %v, want within [0, %v]", p, elapsed+0.2)
	}

	fs := inject(t, c, FailureRequest{Type: FailureFrozenVideo, DurationSeconds: ptrF(30)})
	if fs.PositionSeconds != nil {
		t.Errorf("frozen (reply): PositionSeconds = %v, want nil", *fs.PositionSeconds)
	}
	if p := c.State().PositionSeconds; p != nil {
		t.Errorf("frozen: PositionSeconds = %v, want nil", *p)
	}

	if _, err := c.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if p := c.State().PositionSeconds; p != nil {
		t.Errorf("stopped after freeze: PositionSeconds = %v, want nil", *p)
	}
}
