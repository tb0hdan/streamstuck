package monitor

import (
	"sync"
	"testing"
	"time"

	"github.com/tb0hdan/streamstuck/internal/detect"
)

type collector struct {
	mu     sync.Mutex
	events []detect.Event
}

func (c *collector) Emit(e detect.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, e)
}

func (c *collector) all() []detect.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]detect.Event, len(c.events))
	copy(out, c.events)
	return out
}

func (c *collector) count(kind detect.Kind) int {
	n := 0
	for _, e := range c.all() {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

func TestTrackerDedupesRepeatedStuck(t *testing.T) {
	out := &collector{}
	tr := newTracker(out)

	for range 5 {
		tr.Emit(detect.Event{Detector: "connection", Kind: detect.KindStuck, Reason: "refused"})
	}

	if n := out.count(detect.KindStuck); n != 1 {
		t.Fatalf("emitted %d stuck events for one ongoing problem, want 1", n)
	}
	if tr.Healthy() {
		t.Error("Healthy() = true while a problem is open")
	}
}

func TestTrackerDowngradesUnmatchedRecovery(t *testing.T) {
	out := &collector{}
	tr := newTracker(out)

	tr.Emit(detect.Event{Detector: "connection", Kind: detect.KindRecovered, Reason: "connected"})

	events := out.all()
	if len(events) != 1 {
		t.Fatalf("got %d events, want the recovery kept as an observation", len(events))
	}
	// Not an all-clear worth alerting on, but the first successful connect
	// arrives this way and must still be visible.
	if events[0].Kind != detect.KindInfo {
		t.Errorf("kind = %v, want info", events[0].Kind)
	}
	if n := out.count(detect.KindRecovered); n != 0 {
		t.Errorf("emitted %d recoveries for a problem that was never reported, want 0", n)
	}
}

func TestTrackerReportsDownDuration(t *testing.T) {
	out := &collector{}
	tr := newTracker(out)

	start := time.Now()
	tr.Emit(detect.Event{Detector: "stall", Kind: detect.KindStuck, At: start})
	tr.Emit(detect.Event{Detector: "silence", Kind: detect.KindStuck, At: start.Add(10 * time.Second)})
	tr.Emit(detect.Event{Detector: "stall", Kind: detect.KindRecovered, At: start.Add(30 * time.Second)})
	tr.Emit(detect.Event{Detector: "silence", Kind: detect.KindRecovered, At: start.Add(60 * time.Second)})

	events := out.all()
	if len(events) != 4 {
		t.Fatalf("got %d events, want 4", len(events))
	}

	// The stream is only healthy again once the last problem clears.
	if events[2].Fields["stream_healthy"] != false {
		t.Errorf("stream reported healthy while silence was still open")
	}
	if got := events[3].Fields["stream_down_for"]; got != "1m0s" {
		t.Errorf("stream_down_for = %v, want 1m0s", got)
	}
	if got := events[3].Fields["problem_duration"]; got != "50s" {
		t.Errorf("problem_duration = %v, want 50s", got)
	}
	if !tr.Healthy() {
		t.Error("Healthy() = false after everything recovered")
	}
}

func TestTrackerListsOpenProblems(t *testing.T) {
	out := &collector{}
	tr := newTracker(out)

	tr.Emit(detect.Event{Detector: "silence", Kind: detect.KindStuck})
	tr.Emit(detect.Event{Detector: "stall", Kind: detect.KindStuck})

	events := out.all()
	names, ok := events[1].Fields["open_problems"].([]string)
	if !ok {
		t.Fatalf("open_problems = %v, want []string", events[1].Fields["open_problems"])
	}
	if len(names) != 2 || names[0] != "silence" || names[1] != "stall" {
		t.Errorf("open_problems = %v, want sorted [silence stall]", names)
	}
}

func TestTrackerClearReleasesSessionState(t *testing.T) {
	out := &collector{}
	tr := newTracker(out)

	// A detector reports a problem, then its session ends and it is closed.
	tr.Emit(detect.Event{Detector: "stall", Kind: detect.KindStuck, Reason: "first session"})
	tr.clear([]string{"stall", "silence"})

	if !tr.Healthy() {
		t.Error("stream still unhealthy after the detectors that complained were closed")
	}
	// The next session's fresh detector must be able to report the same
	// problem again rather than being deduplicated against a dead one.
	tr.Emit(detect.Event{Detector: "stall", Kind: detect.KindStuck, Reason: "second session"})

	if n := out.count(detect.KindStuck); n != 2 {
		t.Fatalf("got %d stuck events across two sessions, want 2", n)
	}
	if out.all()[1].Reason != "second session" {
		t.Errorf("second session's report was swallowed: %q", out.all()[1].Reason)
	}
}

func TestTrackerMeasuresOutageAcrossSessions(t *testing.T) {
	out := &collector{}
	tr := newTracker(out)
	start := time.Now()

	// A stall, then the connection drops, then it comes back clean. The
	// outage started with the stall, not with the disconnect.
	tr.Emit(detect.Event{Detector: "stall", Kind: detect.KindStuck, At: start})
	tr.clear([]string{"stall"})
	tr.Emit(detect.Event{Detector: "connection", Kind: detect.KindStuck, At: start.Add(20 * time.Second)})
	tr.Emit(detect.Event{Detector: "connection", Kind: detect.KindRecovered, At: start.Add(50 * time.Second)})

	last := out.all()[len(out.all())-1]
	if got := last.Fields["stream_down_for"]; got != "50s" {
		t.Errorf("stream_down_for = %v, want 50s measured from the stall, not the disconnect", got)
	}
}
