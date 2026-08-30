package monitor

import (
	"slices"
	"sync"
	"time"

	"github.com/tb0hdan/streamstuck/internal/detect"
)

// tracker sits between the detectors and the outward-facing sink. It holds the
// per-stream view that no single detector has: which problems are currently
// open, and how long the stream has been unhealthy overall.
//
// It also deduplicates. Detectors already report transitions rather than
// levels, but the connection pseudo-detector fires on every failed reconnect,
// and an origin that is down for an hour should produce one alert, not several
// hundred.
type tracker struct {
	out detect.EventSink

	mu        sync.Mutex
	open      map[string]time.Time // detector name -> when it went bad
	downSince time.Time
}

func newTracker(out detect.EventSink) *tracker {
	return &tracker{out: out, open: make(map[string]time.Time)}
}

// Emit implements detect.EventSink.
func (t *tracker) Emit(e detect.Event) {
	if e.At.IsZero() {
		e.At = time.Now()
	}

	switch e.Kind {
	case detect.KindStuck:
		if !t.openProblem(&e) {
			return
		}
	case detect.KindRecovered:
		if !t.closeProblem(&e) {
			// Nothing was broken, so this is not an all-clear worth
			// paging anyone about. It is still worth seeing in the
			// log: the first successful connect to a stream arrives
			// this way, and silently dropping it makes a working
			// monitor look like a dead one.
			e.Kind = detect.KindInfo
		}
	}
	t.out.Emit(e)
}

// openProblem records a new problem and reports whether it is worth emitting.
func (t *tracker) openProblem(e *detect.Event) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if _, dup := t.open[e.Detector]; dup {
		return false
	}
	t.open[e.Detector] = e.At
	if t.downSince.IsZero() {
		t.downSince = e.At
	}
	t.annotate(e)
	return true
}

// closeProblem clears a problem, reporting false for a recovery of something
// that was never reported as broken.
func (t *tracker) closeProblem(e *detect.Event) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	since, open := t.open[e.Detector]
	if !open {
		return false
	}
	delete(t.open, e.Detector)

	if e.Fields == nil {
		e.Fields = map[string]any{}
	}
	e.Fields["problem_duration"] = e.At.Sub(since).Round(time.Second).String()
	if len(t.open) == 0 {
		e.Fields["stream_down_for"] = e.At.Sub(t.downSince).Round(time.Second).String()
		t.downSince = time.Time{}
	}
	t.annotate(e)
	return true
}

// annotate stamps the current aggregate state onto an event. Caller holds mu.
func (t *tracker) annotate(e *detect.Event) {
	if e.Fields == nil {
		e.Fields = map[string]any{}
	}
	e.Fields["stream_healthy"] = len(t.open) == 0
	if len(t.open) > 0 {
		names := make([]string, 0, len(t.open))
		for n := range t.open {
			names = append(names, n)
		}
		slices.Sort(names)
		e.Fields["open_problems"] = names
	}
}

// clear silently drops problems owned by detectors that no longer exist, which
// happens at the end of every session: the next connection builds fresh
// detectors with no memory of what the previous ones reported.
//
// Without this, one stall verdict would suppress every later one for the life
// of the process, because the tracker would keep deduplicating against a
// problem that nothing was left to close. The stream would also never be
// reported healthy again.
//
// No event is emitted. A session ending is not evidence that the problem went
// away, and the next session's detectors will re-report it if it persists.
func (t *tracker) clear(detectors []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, name := range detectors {
		delete(t.open, name)
	}
}

// Healthy reports whether the stream currently has no open problems.
func (t *tracker) Healthy() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.open) == 0
}
