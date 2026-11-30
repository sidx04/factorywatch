package health

import (
	"fmt"
	"time"
)

type State string

const (
	Unknown      State = "UNKNOWN"
	Healthy      State = "HEALTHY"
	Disconnected State = "DISCONNECTED"
	Stale        State = "STALE"
	Frozen       State = "FROZEN"
	Recovering   State = "RECOVERING"
)

// AllStates lists every state in a fixed order (for counts and API output).
var AllStates = []State{Unknown, Healthy, Disconnected, Stale, Frozen, Recovering}

// Params are the thresholds from the config's "health" section.
type Params struct {
	Freshness       time.Duration // STALE: reader running, no frame this long
	Grace           time.Duration // DISCONNECTED: no working connection this long
	FrozenWindow    time.Duration // FROZEN: no changed frame this long
	Threshold       float64       // Diff above this counts as "changed"
	RecoverySamples int           // consecutive changed frames to confirm HEALTHY
}

type Transition struct {
	From, To State
	Reason   string
	At       time.Time
}

// Status is a copy of the machine's current view, for snapshots and events.
type Status struct {
	State, Previous State
	Reason          string
	Since           time.Time // time of the last transition (start time if none)
	LastFrameAt     time.Time // zero if no frame yet
	Connected       bool      // the running reader has delivered a frame
	ObservedFPS     float64   // frames in the last 10 s / 10
	LastDiff        float64   // difference of the latest frame vs the reference
}

const fpsWindow = 10 * time.Second
const maxFrameTimes = 64

// Machine holds one camera's health state. Not safe for concurrent use: the
// camera's watcher goroutine owns it.
type Machine struct {
	p Params

	state, prev State
	reason      string
	since       time.Time

	readerRunning   bool
	readerStartedAt time.Time
	connected       bool // a frame arrived since the reader started

	// The link is "down" from start-up, and from a reader exit, until the
	// first frame of a reader. A down link longer than the grace is
	// DISCONNECTED.
	linkDown      bool
	linkDownSince time.Time
	exitReason    string

	lastFrameAt  time.Time
	haveFrame    bool
	ref          []byte // last frame that counted as changed (or the first)
	lastChangeAt time.Time
	lastDiff     float64
	goodStreak   int

	frameTimes []time.Time
	lastNow    time.Time
}

func NewMachine(p Params, now time.Time) *Machine {
	return &Machine{
		p:             p,
		state:         Unknown,
		prev:          Unknown,
		reason:        "no frame received yet",
		since:         now,
		linkDown:      true,
		linkDownSince: now,
		lastNow:       now,
	}
}

func (m *Machine) ReaderStarted(now time.Time) []Transition {
	m.lastNow = now
	ts := m.evaluate(now, nil)
	m.readerRunning = true
	m.readerStartedAt = now
	m.connected = false
	return m.evaluate(now, ts)
}

func (m *Machine) ReaderExited(now time.Time, reason string) []Transition {
	m.lastNow = now
	ts := m.evaluate(now, nil)
	m.readerRunning = false
	m.connected = false
	if !m.linkDown {
		m.linkDown = true
		m.linkDownSince = now
	}
	m.exitReason = reason
	return m.evaluate(now, ts)
}

func (m *Machine) Tick(now time.Time) []Transition {
	m.lastNow = now
	return m.evaluate(now, nil)
}

// kind of a sampled frame compared with the reference.
type kind int

const (
	neutral   kind = iota // first frame ever: becomes the reference
	changed               // Diff > Threshold
	unchanged             // Diff <= Threshold
)

func (m *Machine) Frame(now time.Time, pixels []byte) []Transition {
	m.lastNow = now
	// Conditions that became true before this frame (e.g. no Tick ran in
	// between) are reported first, so a long outage is never skipped.
	ts := m.evaluate(now, nil)

	m.linkDown = false
	m.connected = true
	m.haveFrame = true
	m.lastFrameAt = now
	m.recordFrameTime(now)

	k := m.classify(now, pixels)

	switch m.state {
	case Unknown:
		m.count(k)
		if m.goodStreak >= m.p.RecoverySamples {
			ts = m.move(ts, now, Healthy, m.healthyReason())
		}
	case Frozen:
		if k == changed {
			m.goodStreak = 1
			ts = m.move(ts, now, Recovering, m.recoveringReason())
		}
	case Disconnected, Stale:
		// The first fresh frame ends a link problem.
		if m.frozen(now) {
			ts = m.move(ts, now, Frozen, m.frozenReason())
		} else {
			m.goodStreak = 0
			if k == changed {
				m.goodStreak = 1
			}
			ts = m.move(ts, now, Recovering, m.recoveringReason())
		}
	case Recovering:
		m.count(k)
	}
	if m.state == Recovering && m.goodStreak >= m.p.RecoverySamples {
		ts = m.move(ts, now, Healthy, m.healthyReason())
	}
	return m.evaluate(now, ts)
}

func (m *Machine) classify(now time.Time, pixels []byte) kind {
	if m.ref == nil {
		m.ref = append([]byte(nil), pixels...)
		m.lastChangeAt = now
		m.lastDiff = 0
		return neutral
	}
	m.lastDiff = Diff(pixels, m.ref)
	if m.lastDiff > m.p.Threshold {
		// Compare against the last *changed* frame, not the previous sample,
		// so a slow drift still adds up to a change.
		m.ref = append(m.ref[:0], pixels...)
		m.lastChangeAt = now
		return changed
	}
	return unchanged
}

func (m *Machine) count(k kind) {
	switch k {
	case changed:
		m.goodStreak++
	case unchanged:
		m.goodStreak = 0
	}
}

// evaluate applies the time-based conditions in priority order:
// disconnected, then stale, then frozen.
func (m *Machine) evaluate(now time.Time, ts []Transition) []Transition {
	switch {
	case m.linkDown && now.Sub(m.linkDownSince) >= m.p.Grace:
		if m.state != Disconnected {
			ts = m.move(ts, now, Disconnected, m.disconnectedReason())
		}
	case m.stale(now):
		if m.state != Disconnected && m.state != Stale {
			ts = m.move(ts, now, Stale, fmt.Sprintf("connected but no frame for %s", m.p.Freshness))
		}
	case m.frozen(now):
		if m.state == Unknown || m.state == Healthy || m.state == Recovering {
			ts = m.move(ts, now, Frozen, m.frozenReason())
		}
	}
	return ts
}

func (m *Machine) stale(now time.Time) bool {
	if !m.readerRunning {
		return false
	}
	last := m.readerStartedAt
	if m.haveFrame && m.lastFrameAt.After(last) {
		last = m.lastFrameAt
	}
	return now.Sub(last) >= m.p.Freshness
}

// frozen: frames are arriving (link up and fresh) but none has changed for
// the frozen window.
func (m *Machine) frozen(now time.Time) bool {
	if m.linkDown || !m.haveFrame || m.ref == nil {
		return false
	}
	if now.Sub(m.lastFrameAt) >= m.p.Freshness {
		return false
	}
	return now.Sub(m.lastChangeAt) >= m.p.FrozenWindow
}

func (m *Machine) move(ts []Transition, now time.Time, to State, reason string) []Transition {
	t := Transition{From: m.state, To: to, Reason: reason, At: now}
	m.prev, m.state, m.reason, m.since = m.state, to, reason, now
	if to != Recovering && to != Unknown {
		m.goodStreak = 0
	}
	return append(ts, t)
}

func (m *Machine) disconnectedReason() string {
	why := m.exitReason
	if why == "" {
		why = "no frame received"
	}
	return fmt.Sprintf("no connection for %s: %s", m.p.Grace, why)
}

func (m *Machine) frozenReason() string {
	return fmt.Sprintf("image unchanged for %s (difference %.2f <= %.2f)", m.p.FrozenWindow, m.lastDiff, m.p.Threshold)
}

func (m *Machine) recoveringReason() string {
	return fmt.Sprintf("frames arriving again (%d of %d changed)", m.goodStreak, m.p.RecoverySamples)
}

func (m *Machine) healthyReason() string {
	return fmt.Sprintf("%d consecutive changed frames", m.p.RecoverySamples)
}

func (m *Machine) recordFrameTime(now time.Time) {
	m.frameTimes = append(m.frameTimes, now)
	if len(m.frameTimes) > maxFrameTimes {
		m.frameTimes = m.frameTimes[len(m.frameTimes)-maxFrameTimes:]
	}
}

func (m *Machine) observedFPS() float64 {
	n := 0
	for _, t := range m.frameTimes {
		if m.lastNow.Sub(t) < fpsWindow {
			n++
		}
	}
	return float64(n) / fpsWindow.Seconds()
}

func (m *Machine) Status() Status {
	return Status{
		State:       m.state,
		Previous:    m.prev,
		Reason:      m.reason,
		Since:       m.since,
		LastFrameAt: m.lastFrameAt,
		Connected:   m.readerRunning && m.connected,
		ObservedFPS: m.observedFPS(),
		LastDiff:    m.lastDiff,
	}
}
