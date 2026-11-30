package camera

import (
	"math"
	"time"
)

// Position is where the reel publisher is now, in seconds into the reel:
// (offset + time since the publisher launched) mod duration. With -re FFmpeg
// paces the file in real time, so wall-clock time since launch is a good
// estimate (it drifts by well under a second over a reel). This is what keeps
// the simulator's place in the reel "trustworthy": later steps map it onto
// the reel's labels.json timeline.
//
// A non-positive (unknown) duration disables the wrap instead of producing
// NaN.
func Position(offsetSeconds int, reelStartedAt, now time.Time, durationSeconds float64) float64 {
	return wrap(float64(offsetSeconds)+now.Sub(reelStartedAt).Seconds(), durationSeconds)
}

// ResumeOffset is the whole reel second a reel resumes at after a freeze:
// floor((frozenPos + frozenFor) mod duration), "as if the camera had kept
// recording". It is a whole second because the reels have a keyframe every
// second, which makes a concat-list inpoint frame-exact. The mod is what
// makes a freeze near the end of the reel wrap to its start instead of
// pointing past the end (Review Focus 4).
func ResumeOffset(frozenPos, frozenFor, durationSeconds float64) int {
	return int(math.Floor(wrap(frozenPos+frozenFor, durationSeconds)))
}

// wrap is x mod d, kept in [0, d). math.Mod keeps the sign of x, so a
// negative x (a clock read before the start) is shifted back into range.
func wrap(x, d float64) float64 {
	if !(d > 0) { // also catches NaN
		return x
	}
	r := math.Mod(x, d)
	if r < 0 {
		r += d
	}
	return r
}
