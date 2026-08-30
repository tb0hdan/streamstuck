package detect

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// StallConfig tunes the byte-rate watchdog.
type StallConfig struct {
	// MinBytesPerSec is an absolute floor, used as-is when the origin does
	// not advertise a bitrate.
	MinBytesPerSec float64
	// RateFactor is the fraction of the advertised bitrate the stream must
	// sustain. 0.5 tolerates a stream running at half speed but catches one
	// that has essentially stopped. Ignored when icy-br is absent.
	RateFactor float64
	// Window is the sliding window the rate is averaged over. Too short and
	// normal server-side burstiness looks like a stall.
	Window time.Duration
	// StallAfter is how long the rate must stay under the floor before the
	// stream is called stuck. Should be at least Window, otherwise the
	// verdict is made on a partly-filled window.
	StallAfter time.Duration
	// Interval is how often the rate is evaluated, and the granularity of
	// the sliding window.
	Interval time.Duration
	// Warmup suppresses verdicts for this long after connecting, covering
	// the gap before the first bytes arrive.
	Warmup time.Duration
}

// DefaultStallConfig is a conservative starting point: alert after a minute of
// a stream delivering less than half its advertised bitrate.
func DefaultStallConfig() StallConfig {
	return StallConfig{
		MinBytesPerSec: 1024,
		RateFactor:     0.5,
		Window:         30 * time.Second,
		StallAfter:     60 * time.Second,
		Interval:       time.Second,
		Warmup:         15 * time.Second,
	}
}

func (c StallConfig) normalize() StallConfig {
	if c.Interval <= 0 {
		c.Interval = time.Second
	}
	if c.Window < c.Interval {
		c.Window = c.Interval
	}
	if c.StallAfter < c.Window {
		c.StallAfter = c.Window
	}
	if c.MinBytesPerSec < 0 {
		c.MinBytesPerSec = 0
	}
	return c
}

// Stall watches how fast bytes are arriving and reports a stream that has gone
// quiet without the connection actually closing.
//
// This catches the common half-open socket, where the origin has gone away but
// no FIN or RST ever reaches us, and the gradual case where a struggling
// server trickles out a few hundred bytes a second. It cannot see a stream
// that is delivering a perfectly healthy byte rate of silence or of the same
// thirty seconds on a loop, which is what the other detectors are for.
type Stall struct {
	cfg   StallConfig
	bytes atomic.Uint64

	// Set in Open, read only by run.
	stream Stream
	sink   EventSink
	floor  float64

	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}
}

// NewStall builds a byte-rate watchdog.
func NewStall(cfg StallConfig) *Stall {
	return &Stall{cfg: cfg.normalize()}
}

// Name implements Detector.
func (d *Stall) Name() string { return "stall" }

// Open implements Detector.
func (d *Stall) Open(ctx context.Context, s Stream, sink EventSink) error {
	d.stream = s
	d.sink = sink
	d.floor = d.cfg.MinBytesPerSec
	if s.BitrateKbps > 0 && d.cfg.RateFactor > 0 {
		// icy-br is in kbit/s; the floor is in bytes/s.
		if f := d.cfg.RateFactor * float64(s.BitrateKbps) * 1000 / 8; f > d.floor {
			d.floor = f
		}
	}
	d.stop = make(chan struct{})
	d.done = make(chan struct{})
	go d.run(ctx)
	return nil
}

// Write implements Detector. It only counts, so it is safe to call from the
// read loop.
func (d *Stall) Write(p []byte) (int, error) {
	d.bytes.Add(uint64(len(p)))
	return len(p), nil
}

// Close implements Detector. It stops the watchdog on its own rather than
// waiting for the context, because callers close detectors before cancelling
// the session context and the other order would deadlock.
func (d *Stall) Close() error {
	if d.stop == nil {
		return nil // never opened
	}
	d.stopOnce.Do(func() { close(d.stop) })
	<-d.done
	return nil
}

func (d *Stall) run(ctx context.Context) {
	defer close(d.done)

	slots := int(d.cfg.Window / d.cfg.Interval)
	if slots < 1 {
		slots = 1
	}
	win := newRing(slots)

	tick := time.NewTicker(d.cfg.Interval)
	defer tick.Stop()

	start := time.Now()
	var lowSince time.Time
	stuck := false

	for {
		select {
		case <-ctx.Done():
			return
		case <-d.stop:
			return
		case now := <-tick.C:
			win.push(d.bytes.Swap(0))
			if now.Sub(start) < d.cfg.Warmup {
				continue
			}
			rate := win.rate(d.cfg.Interval)
			if rate < d.floor {
				if lowSince.IsZero() {
					lowSince = now
				}
				if !stuck && now.Sub(lowSince) >= d.cfg.StallAfter {
					stuck = true
					d.emit(KindStuck, now, rate, fmt.Sprintf(
						"byte rate %.0f B/s below floor %.0f B/s for %s",
						rate, d.floor, now.Sub(lowSince).Round(time.Second)))
				}
				continue
			}
			lowSince = time.Time{}
			if stuck {
				stuck = false
				d.emit(KindRecovered, now, rate, fmt.Sprintf(
					"byte rate recovered to %.0f B/s", rate))
			}
		}
	}
}

func (d *Stall) emit(k Kind, at time.Time, rate float64, reason string) {
	d.sink.Emit(Event{
		Stream:   d.stream.Name,
		Detector: d.Name(),
		Kind:     k,
		Reason:   reason,
		At:       at,
		Fields: map[string]any{
			"bytes_per_sec": int64(rate),
			"floor":         int64(d.floor),
		},
	})
}

// ring is a fixed-size window of per-interval byte counts.
type ring struct {
	buf []uint64
	i   int
	n   int
}

func newRing(size int) *ring { return &ring{buf: make([]uint64, size)} }

func (r *ring) push(v uint64) {
	r.buf[r.i] = v
	r.i = (r.i + 1) % len(r.buf)
	if r.n < len(r.buf) {
		r.n++
	}
}

// rate averages the window in bytes per second. Before the window has filled
// it divides by the elapsed time rather than the full window, so a freshly
// opened connection is not reported as running slow.
func (r *ring) rate(interval time.Duration) float64 {
	if r.n == 0 {
		return 0
	}
	var sum uint64
	for _, v := range r.buf {
		sum += v
	}
	covered := time.Duration(r.n) * interval
	return float64(sum) / covered.Seconds()
}
