// Package events turns health transitions into versioned events and sends
// them to the backend (POST /api/v1/events/health), or only logs them when
// no backend URL is configured.
package events

import (
	"time"
	"uuid"

	"factorywatch/stream-monitor/internal/health"
)

// SchemaVersion is bumped on any incompatible change to Event.
const SchemaVersion = 1

type Details struct {
	ObservedFPS         float64 `json:"observed_fps"`
	ConsecutiveFailures int     `json:"consecutive_failures"`
	ReconnectAttempts   int     `json:"reconnect_attempts"`
}

// Event is one health state transition. Field order is the JSON order.
type Event struct {
	SchemaVersion int          `json:"schema_version"`
	EventID       string       `json:"event_id"`
	CameraID      string       `json:"camera_id"`
	EventType     string       `json:"event_type"`
	Severity      string       `json:"severity"`
	HealthState   health.State `json:"health_state"`
	PreviousState health.State `json:"previous_state"`
	Reason        string       `json:"reason"`
	LastFrameAt   *time.Time   `json:"last_frame_at"` // null before the first frame
	OccurredAt    time.Time    `json:"occurred_at"`
	Details       Details      `json:"details"`
}

// NewID returns a random UUID v4. A retried event keeps its ID, so
// the backend can drop duplicates.
// It uses the standard library's uuid package (Go 1.27). NewV4 rather than
// New, because New may switch algorithms in a later Go release.
func NewID() string {
	return uuid.NewV4().String()
}

// TypeFor maps a state to its event type and severity.
func TypeFor(s health.State) (eventType, severity string) {
	severity = "info"
	switch s {
	case health.Disconnected, health.Stale, health.Frozen:
		severity = "critical"
	}
	return "CAMERA_" + string(s), severity
}

// FromTransition builds the event for t. Times are converted to UTC (which
// also drops Go's monotonic clock reading); a zero lastFrameAt becomes null.
func FromTransition(cameraID string, t health.Transition, lastFrameAt time.Time, d Details) Event {
	typ, sev := TypeFor(t.To)
	e := Event{
		SchemaVersion: SchemaVersion,
		EventID:       NewID(),
		CameraID:      cameraID,
		EventType:     typ,
		Severity:      sev,
		HealthState:   t.To,
		PreviousState: t.From,
		Reason:        t.Reason,
		OccurredAt:    t.At.UTC(),
		Details:       d,
	}
	if !lastFrameAt.IsZero() {
		lf := lastFrameAt.UTC()
		e.LastFrameAt = &lf
	}
	return e
}
