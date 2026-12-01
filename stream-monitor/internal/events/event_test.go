package events

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"

	"factorywatch/stream-monitor/internal/health"
)

func TestNewIDIsUUIDv4(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := map[string]bool{}
	for range 1000 {
		id := NewID()
		if !re.MatchString(id) {
			t.Fatalf("%q is not a UUID v4", id)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
	}
}

func TestTypeFor(t *testing.T) {
	cases := []struct {
		s             health.State
		typ, severity string
	}{
		{health.Stale, "CAMERA_STALE", "critical"},
		{health.Frozen, "CAMERA_FROZEN", "critical"},
		{health.Disconnected, "CAMERA_DISCONNECTED", "critical"},
		{health.Recovering, "CAMERA_RECOVERING", "info"},
		{health.Healthy, "CAMERA_HEALTHY", "info"},
	}
	for _, c := range cases {
		typ, sev := TypeFor(c.s)
		if typ != c.typ || sev != c.severity {
			t.Errorf("TypeFor(%s) = %s, %s; want %s, %s", c.s, typ, sev, c.typ, c.severity)
		}
	}
}

func TestFromTransitionJSON(t *testing.T) {
	ist := time.FixedZone("IST", 5*3600+1800)
	tr := health.Transition{
		From: health.Healthy, To: health.Stale,
		Reason: "connected but no frame for 5s",
		At:     time.Date(2026, 11, 30, 16, 0, 5, 510_000_000, ist),
	}
	e := FromTransition("CAM-002", tr, time.Date(2026, 11, 30, 16, 0, 0, 512_000_000, ist),
		Details{ObservedFPS: 2, ConsecutiveFailures: 1, ReconnectAttempts: 4})
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	keys := []string{"schema_version", "event_id", "camera_id", "event_type", "severity",
		"health_state", "previous_state", "reason", "last_frame_at", "occurred_at", "details"}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if len(m) != len(keys) {
		t.Fatalf("keys %v, want exactly %v", m, keys)
	}
	prev := -1
	for _, k := range keys {
		i := strings.Index(s, `"`+k+`":`)
		if i < 0 || i < prev {
			t.Fatalf("key %q missing or out of order in %s", k, s)
		}
		prev = i
	}
	for _, want := range []string{
		`"schema_version":1`, `"camera_id":"CAM-002"`, `"event_type":"CAMERA_STALE"`,
		`"severity":"critical"`, `"health_state":"STALE"`, `"previous_state":"HEALTHY"`,
		`"occurred_at":"2026-11-30T10:30:05.51Z"`, `"last_frame_at":"2026-11-30T10:30:00.512Z"`,
		`"details":{"observed_fps":2,"consecutive_failures":1,"reconnect_attempts":4}`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in %s", want, s)
		}
	}
}

func TestFromTransitionNoFrameYet(t *testing.T) {
	e := FromTransition("CAM-001", health.Transition{From: health.Unknown, To: health.Disconnected, At: time.Now()}, time.Time{}, Details{})
	b, _ := json.Marshal(e)
	if !strings.Contains(string(b), `"last_frame_at":null`) {
		t.Fatalf("%s", b)
	}
}
