package health

import (
	"strings"
	"testing"
	"time"
)

// All times are explicit: at(s) is s seconds after t0. Nothing here sleeps.
var t0 = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

func at(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }

const frameSize = 32 * 18

func frame(v byte) []byte {
	b := make([]byte, frameSize)
	for i := range b {
		b[i] = v
	}
	return b
}

var p = Params{
	Freshness:       5 * time.Second,
	Grace:           2500 * time.Millisecond,
	FrozenWindow:    5 * time.Second,
	Threshold:       0.05,
	RecoverySamples: 3,
}

// rec drives a Machine and records every transition. Each check verifies
// the transitions form a chain: no repeated state, each From = previous To.
type rec struct {
	t   *testing.T
	m   *Machine
	got []Transition
	v   byte // value of the last frame sent
}

func newRec(t *testing.T) *rec {
	t.Helper()
	r := &rec{t: t, m: NewMachine(p, at(0))}
	r.add(r.m.ReaderStarted(at(0)))
	return r
}

func (r *rec) add(ts []Transition) []Transition {
	r.got = append(r.got, ts...)
	return ts
}

func (r *rec) frameAt(s float64, b []byte) []Transition { return r.add(r.m.Frame(at(s), b)) }
func (r *rec) tick(s float64) []Transition              { return r.add(r.m.Tick(at(s))) }
func (r *rec) exit(s float64, why string) []Transition  { return r.add(r.m.ReaderExited(at(s), why)) }
func (r *rec) start(s float64) []Transition             { return r.add(r.m.ReaderStarted(at(s))) }

// changing sends a new value every 0.5 s from 'from' to 'to' (inclusive),
// with a tick between frames.
func (r *rec) changing(from, to float64) {
	for s := from; s <= to+1e-9; s += 0.5 {
		r.v += 10
		r.frameAt(s, frame(r.v))
		r.tick(s + 0.25)
	}
}

// still repeats the last value every 0.5 s from 'from' to 'to', with ticks.
func (r *rec) still(from, to float64) {
	for s := from; s <= to+1e-9; s += 0.5 {
		r.frameAt(s, frame(r.v))
		r.tick(s + 0.25)
	}
}

// healthy brings a fresh machine to HEALTHY at t=2 (first frame at 0.5 is
// neutral, then 3 changed frames) and keeps it changing until 'until'.
func (r *rec) healthy(until float64) {
	r.changing(0.5, until)
	if r.m.Status().State != Healthy {
		r.t.Fatalf("setup: state %s, want HEALTHY", r.m.Status().State)
	}
}

func (r *rec) states() []State {
	var s []State
	for _, tr := range r.got {
		s = append(s, tr.To)
	}
	return s
}

func (r *rec) want(states ...State) {
	r.t.Helper()
	r.checkChain()
	got := r.states()
	if len(got) != len(states) {
		r.t.Fatalf("transitions %v, want %v", got, states)
	}
	for i := range got {
		if got[i] != states[i] {
			r.t.Fatalf("transitions %v, want %v", got, states)
		}
	}
}

func (r *rec) checkChain() {
	r.t.Helper()
	prev := Unknown
	for i, tr := range r.got {
		if tr.From != prev || tr.To == tr.From {
			r.t.Fatalf("transition %d %s->%s breaks the chain (previous state %s): %v", i, tr.From, tr.To, prev, r.got)
		}
		prev = tr.To
	}
}

func (r *rec) last() Transition {
	r.t.Helper()
	if len(r.got) == 0 {
		r.t.Fatal("no transitions")
	}
	return r.got[len(r.got)-1]
}

func TestStartsUnknown(t *testing.T) {
	m := NewMachine(p, at(0))
	if s := m.Status().State; s != Unknown {
		t.Fatalf("state = %s", s)
	}
}

func TestUnknownToHealthyAfterThreeChanged(t *testing.T) {
	r := newRec(t)
	r.frameAt(0.5, frame(0)) // neutral: becomes the reference
	r.frameAt(1.0, frame(10))
	r.frameAt(1.5, frame(20))
	r.want()
	r.frameAt(2.0, frame(30))
	r.want(Healthy)
	if !r.last().At.Equal(at(2.0)) {
		t.Fatalf("At = %v", r.last().At)
	}
}

func TestDisconnectedExactlyAtGrace(t *testing.T) {
	r := newRec(t)
	r.healthy(10)
	r.exit(10.5, "Server returned 404 Not Found")
	r.tick(12.75)
	r.add(r.m.Tick(at(13).Add(-time.Millisecond)))
	r.want(Healthy)
	r.tick(13)
	r.want(Healthy, Disconnected)
	if !strings.Contains(r.last().Reason, "404 Not Found") {
		t.Fatalf("reason %q should carry the exit reason", r.last().Reason)
	}
	if s := r.m.Status(); s.Connected {
		t.Fatal("Connected must be false after the reader exited")
	}
}

func TestShortDropInvisible(t *testing.T) {
	r := newRec(t)
	r.healthy(10)
	r.exit(10.3, "terminated")
	r.tick(10.55)
	r.start(10.55)
	r.tick(11.0)
	r.v += 10
	r.frameAt(12.0, frame(r.v)) // 1.7 s after the drop
	r.changing(12.3, 20)
	r.want(Healthy)
}

func TestStaleAfterFreshness(t *testing.T) {
	r := newRec(t)
	r.healthy(10) // last frame at 10
	r.tick(14.9)
	r.want(Healthy)
	r.tick(15)
	r.want(Healthy, Stale)
}

func TestStaleThenDisconnected(t *testing.T) {
	r := newRec(t)
	r.healthy(10)
	r.tick(15)
	r.exit(20, "terminated")
	r.tick(22.49)
	r.want(Healthy, Stale)
	r.tick(22.5)
	r.want(Healthy, Stale, Disconnected)
}

func TestFrozenAfterWindow(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5) // last change at 4.5
	r.still(5.0, 9.0)
	r.want(Healthy)
	r.frameAt(9.5, frame(r.v))
	r.want(Healthy, Frozen)
	if !r.last().At.Equal(at(9.5)) {
		t.Fatalf("At = %v, want 9.5 s", r.last().At)
	}
	if !strings.Contains(r.last().Reason, "0.00") {
		t.Fatalf("reason %q should show the difference", r.last().Reason)
	}
}

func TestFrozenSurvivesHiddenDrop(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5)
	r.still(5.0, 6.0)
	r.exit(6.3, "terminated") // publisher swap
	r.start(6.55)
	r.still(8.0, 10.0) // same image again, 1.7 s later
	r.want(Healthy, Frozen)
	if r.last().At.After(at(10.0)) {
		t.Fatalf("FROZEN at %v, want by 10 s", r.last().At)
	}
}

func TestFrozenToRecoveringToHealthy(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5)
	r.still(5.0, 11.5)
	r.want(Healthy, Frozen)
	r.v += 10
	r.frameAt(12.0, frame(r.v))
	r.want(Healthy, Frozen, Recovering)
	r.changing(12.5, 12.5)
	r.want(Healthy, Frozen, Recovering)
	r.changing(13.0, 13.0)
	r.want(Healthy, Frozen, Recovering, Healthy)
}

func TestRecoveringStreakResets(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5)
	r.still(5.0, 11.5)
	r.changing(12.0, 12.0) // Recovering, streak 1
	r.still(12.5, 12.5)    // unchanged: streak 0
	r.changing(13.0, 13.5) // streak 2
	r.want(Healthy, Frozen, Recovering)
	r.changing(14.0, 14.0) // streak 3
	r.want(Healthy, Frozen, Recovering, Healthy)
}

func TestRecoveringBackToFrozen(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5)
	r.still(5.0, 11.5)
	r.changing(12.0, 12.0) // last change at 12
	r.still(12.5, 16.5)
	r.want(Healthy, Frozen, Recovering)
	r.frameAt(17.0, frame(r.v))
	r.want(Healthy, Frozen, Recovering, Frozen)
}

func TestDisconnectedReturnsFrozen(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5) // last change at 4.5
	r.exit(5.0, "terminated")
	r.tick(7.5)
	r.want(Healthy, Disconnected)
	r.start(30)
	r.frameAt(30.5, frame(r.v)) // identical to the reference
	r.want(Healthy, Disconnected, Frozen)
}

func TestStaleReturnsFrozen(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5) // last frame and change at 4.5
	r.tick(9.5)
	r.want(Healthy, Stale)
	r.frameAt(12, frame(r.v))
	r.want(Healthy, Stale, Frozen)
}

func TestDisconnectedToRecoveringUnchangedRecent(t *testing.T) {
	r := newRec(t)
	r.healthy(10) // last change at 10
	r.exit(10.5, "terminated")
	r.tick(13.0)
	r.want(Healthy, Disconnected)
	r.start(13.25)
	r.frameAt(14, frame(r.v)) // unchanged, but only 4 s since the last change
	r.want(Healthy, Disconnected, Recovering)
	r.changing(14.5, 15.0)
	r.want(Healthy, Disconnected, Recovering)
	r.changing(15.5, 15.5)
	r.want(Healthy, Disconnected, Recovering, Healthy)
}

func TestSlowDriftCountsAsChange(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5)
	base := r.v
	// Each frame raises 12 more pixels by 1: 12/576 = 0.021 per step, below
	// the 0.05 threshold, but 0.0625 against a reference 3 frames old.
	for k := 1; k <= 30; k++ {
		b := frame(base)
		for i := 0; i < 12*k && i < frameSize; i++ {
			b[i] = base + 1
		}
		s := 4.5 + 0.5*float64(k)
		r.frameAt(s, b)
		r.tick(s + 0.25)
	}
	r.want(Healthy)
}

func TestStartDuringFreeze(t *testing.T) {
	r := newRec(t)
	r.still(0.5, 5.0) // first frame neutral at 0.5
	r.want()
	r.frameAt(5.5, frame(r.v))
	r.want(Frozen)
}

func TestUnknownToDisconnected(t *testing.T) {
	r := &rec{t: t, m: NewMachine(p, at(0))} // no reader ever starts
	r.tick(2.49)
	r.want()
	r.tick(2.5)
	r.want(Disconnected)
}

func TestUnknownToDisconnectedWithFailingReaders(t *testing.T) {
	r := &rec{t: t, m: NewMachine(p, at(0))}
	for s := 0.0; s < 2.5; s += 0.25 { // fast retries, each failing at once
		r.start(s)
		r.exit(s+0.01, "Connection refused")
		r.tick(s + 0.2)
	}
	r.tick(2.5)
	r.want(Disconnected)
	if !strings.Contains(r.last().Reason, "Connection refused") {
		t.Fatalf("reason %q", r.last().Reason)
	}
}

func TestNoDuplicateTransitions(t *testing.T) {
	r := newRec(t)
	r.healthy(4.5)
	r.still(5.0, 11.5) // FROZEN
	r.exit(12.0, "terminated")
	r.tick(14.5) // DISCONNECTED
	r.tick(20)
	r.start(20)
	r.changing(20.5, 22.0) // RECOVERING then HEALTHY
	r.tick(30)             // STALE
	r.tick(31)
	r.changing(32, 34)
	r.checkChain()
	r.want(Healthy, Frozen, Disconnected, Recovering, Healthy, Stale, Recovering, Healthy)
}

func TestBurstAfterPause(t *testing.T) {
	r := newRec(t)
	r.healthy(10)
	r.tick(13.9) // 3.9 s without frames: below freshness
	for i := 0; i < 20; i++ {
		r.v += 10
		r.frameAt(14+0.01*float64(i), frame(r.v))
	}
	r.tick(14.5)
	r.want(Healthy)
	if fps := r.m.Status().ObservedFPS; fps <= 0 {
		t.Fatalf("ObservedFPS = %v", fps)
	}
}

func TestStatusFields(t *testing.T) {
	r := newRec(t)
	st := r.m.Status()
	if !st.LastFrameAt.IsZero() || st.Connected {
		t.Fatalf("fresh status %+v", st)
	}
	r.healthy(10)
	st = r.m.Status()
	if st.State != Healthy || st.Previous != Unknown || !st.Since.Equal(at(2)) {
		t.Fatalf("status %+v", st)
	}
	if !st.LastFrameAt.Equal(at(10)) || !st.Connected {
		t.Fatalf("status %+v", st)
	}
	// 20 frames between 0.5 s and 10 s, all inside the last 10 s window.
	if st.ObservedFPS != 2.0 {
		t.Fatalf("ObservedFPS = %v, want 2", st.ObservedFPS)
	}
}

func TestMachineCopiesFrame(t *testing.T) {
	r := newRec(t)
	b := frame(0)
	r.frameAt(0.5, b) // reference
	for i := range b {
		b[i] = 200 // caller reuses its buffer
	}
	r.frameAt(1.0, frame(0)) // identical to the true reference
	if d := r.m.Status().LastDiff; d != 0 {
		t.Fatalf("LastDiff = %v: machine kept the caller's buffer", d)
	}
}
