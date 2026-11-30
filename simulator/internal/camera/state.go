package camera

import "time"

// Status is a camera's lifecycle state as shown in the API.
type Status string

const (
	Stopped  Status = "stopped"
	Starting Status = "starting" // FFmpeg launched, startup grace not yet over
	Running  Status = "running"  // FFmpeg alive for at least the startup grace
	Stopping Status = "stopping" // SIGTERM sent, waiting for FFmpeg to exit
	Failed   Status = "failed"
)

// ActiveFailure describes an injected failure in progress (see failure.go).
// Like State, a published ActiveFailure is immutable: the loop replaces the
// whole pointer instead of editing one, so snapshots can share it.
type ActiveFailure struct {
	Type      FailureType `json:"type"`
	StartedAt time.Time   `json:"started_at"`
	// The rest are null in JSON when they do not apply to the type.
	DurationSeconds       *float64   `json:"duration_seconds"`        // as requested (unscaled)
	EndsAt                *time.Time `json:"ends_at"`                 // when the failure-end timer fires
	RestartAfter          *bool      `json:"restart_after"`           // timed_interruption only
	FrozenPositionSeconds *float64   `json:"frozen_position_seconds"` // frozen_video only (Task 6)
}

// State is the camera's runtime state, serialised as-is by the API.
//
// A State value is an immutable snapshot once published. The loop never
// writes through its pointer fields (it assigns fresh pointers instead), so
// snapshots handed to readers can share pointees with the loop's working
// copy without a data race. Code changing the loop must keep that rule.
type State struct {
	ID            string `json:"id"`
	FactoryID     string `json:"factory_id"`
	WorkstationID string `json:"workstation_id"`
	Status        Status `json:"status"`
	PID           *int   `json:"pid"` // nil unless a process is alive
	RTSPURL       string `json:"rtsp_url"`
	VideoPath     string `json:"video_path"`

	// StartedAt is when the current process was launched. A freeze swaps
	// processes (reel -> still -> resumed reel), so it restarts there too.
	StartedAt     *time.Time `json:"started_at"`
	UptimeSeconds *float64   `json:"uptime_seconds"` // filled by At, never stored

	RestartCount int     `json:"restart_count"`
	LastExitCode *int    `json:"last_exit_code"`
	LastError    *string `json:"last_error"`

	ActiveFailure *ActiveFailure `json:"active_failure"`
	NextRestartAt *time.Time     `json:"next_restart_at"` // set while a restart is scheduled (Task 4)

	ReelStartedAt     *time.Time `json:"reel_started_at"`     // nil unless a reel publisher runs
	ReelOffsetSeconds *int       `json:"reel_offset_seconds"` // whole reel second it started at
	PositionSeconds   *float64   `json:"position_seconds"`    // filled by At, never stored

	// reelDuration is the reel's probed length, copied from the config so
	// At can wrap the position. Unexported: not part of the JSON.
	reelDuration float64
}

// At returns the snapshot with its time-derived fields computed for now.
// The value receiver means s is already a copy, so filling fields here
// cannot touch the stored snapshot.
func (s State) At(now time.Time) State {
	if s.StartedAt != nil {
		u := now.Sub(*s.StartedAt).Seconds()
		s.UptimeSeconds = &u
	}
	// Only a reel publisher has a position: ReelStartedAt is nil while
	// stopped, failed or frozen (the still publisher shows no reel time).
	if s.ReelStartedAt != nil && s.ReelOffsetSeconds != nil {
		p := Position(*s.ReelOffsetSeconds, *s.ReelStartedAt, now, s.reelDuration)
		s.PositionSeconds = &p
	}
	return s
}
