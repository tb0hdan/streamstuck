package detect

import (
	"context"
	"sync"
	"testing"
	"time"
)

// collector is a test EventSink that records everything it is given.
type collector struct {
	mu     sync.Mutex
	events []Event
	ch     chan Event
}

func newCollector() *collector {
	return &collector{ch: make(chan Event, 64)}
}

func (c *collector) Emit(e Event) {
	c.mu.Lock()
	c.events = append(c.events, e)
	c.mu.Unlock()
	select {
	case c.ch <- e:
	default:
	}
}

// await waits for the next event of the given kind.
func (c *collector) await(t *testing.T, kind Kind, timeout time.Duration) Event {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case e := <-c.ch:
			if e.Kind == kind {
				return e
			}
		case <-deadline:
			c.mu.Lock()
			got := len(c.events)
			c.mu.Unlock()
			t.Fatalf("timed out waiting for %s event (saw %d events)", kind, got)
		}
	}
}

func (c *collector) count(kind Kind) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.events {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

// fastStall is scaled down so the tests run in milliseconds rather than
// minutes; the state machine under test is the same either way.
func fastStall() StallConfig {
	return StallConfig{
		MinBytesPerSec: 1000,
		RateFactor:     0,
		Window:         50 * time.Millisecond,
		StallAfter:     50 * time.Millisecond,
		Interval:       10 * time.Millisecond,
		Warmup:         0,
	}
}

func TestStallDetectsSilentSocket(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sink := newCollector()
	d := NewStall(fastStall())
	if err := d.Open(ctx, Stream{Name: "test"}, sink); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	// Comfortably above the 1000 B/s floor.
	feed := time.NewTicker(10 * time.Millisecond)
	stop := make(chan struct{})
	go func() {
		defer feed.Stop()
		payload := make([]byte, 100) // 100 bytes per 10ms = 10 kB/s
		for {
			select {
			case <-stop:
				return
			case <-feed.C:
				d.Write(payload)
			}
		}
	}()

	time.Sleep(150 * time.Millisecond)
	if n := sink.count(KindStuck); n != 0 {
		t.Fatalf("healthy stream reported stuck %d time(s)", n)
	}

	close(stop)
	e := sink.await(t, KindStuck, 2*time.Second)
	if e.Detector != "stall" {
		t.Errorf("detector = %q, want %q", e.Detector, "stall")
	}
	if e.Fields["floor"] != int64(1000) {
		t.Errorf("floor = %v, want 1000", e.Fields["floor"])
	}
}

func TestStallRecovers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sink := newCollector()
	d := NewStall(fastStall())
	if err := d.Open(ctx, Stream{Name: "test"}, sink); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	sink.await(t, KindStuck, 2*time.Second)

	// One oversized write lifts the windowed average back over the floor.
	d.Write(make([]byte, 64*1024))
	e := sink.await(t, KindRecovered, 2*time.Second)
	if e.Detector != "stall" {
		t.Errorf("detector = %q, want %q", e.Detector, "stall")
	}
}

func TestStallUsesAdvertisedBitrate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := fastStall()
	cfg.RateFactor = 0.5
	d := NewStall(cfg)
	// 128 kbit/s is 16000 B/s; half of that is the floor, which beats the
	// 1000 B/s absolute minimum.
	if err := d.Open(ctx, Stream{Name: "test", BitrateKbps: 128}, newCollector()); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	if d.floor != 8000 {
		t.Errorf("floor = %v, want 8000", d.floor)
	}
}

func TestStallWarmupSuppressesEarlyVerdict(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := fastStall()
	cfg.Warmup = 500 * time.Millisecond
	sink := newCollector()
	d := NewStall(cfg)
	if err := d.Open(ctx, Stream{Name: "test"}, sink); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	// Nothing is written at all, yet the warmup must hold the verdict back.
	time.Sleep(200 * time.Millisecond)
	if n := sink.count(KindStuck); n != 0 {
		t.Fatalf("got %d stuck event(s) during warmup, want 0", n)
	}
	sink.await(t, KindStuck, 2*time.Second)
}

func TestRingRateUsesElapsedNotWindow(t *testing.T) {
	// A half-filled window must not read as a half-speed stream.
	r := newRing(10)
	r.push(1000)
	r.push(1000)
	if got := r.rate(time.Second); got != 1000 {
		t.Errorf("rate = %v, want 1000", got)
	}

	for range 10 {
		r.push(500)
	}
	if got := r.rate(time.Second); got != 500 {
		t.Errorf("rate after wrap = %v, want 500", got)
	}
}
