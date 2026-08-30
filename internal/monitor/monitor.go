// Package monitor owns one long-lived connection per radio stream: connecting,
// fanning the bytes out to the detectors, and reconnecting when the origin
// drops us.
package monitor

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/tb0hdan/streamstuck/internal/config"
	"github.com/tb0hdan/streamstuck/internal/detect"
)

var (
	errTooManyRedirects = errors.New("too many redirects")
	// errIdleTimeout is the cancellation cause set by the idle watchdog, so
	// the read loop can tell a stalled origin apart from a shutdown.
	errIdleTimeout = errors.New("idle timeout")
	errSessionEnd  = errors.New("session ended")
)

// connDetector is the name used for events about the connection itself, so
// they flow through the same dedup and health tracking as real detectors.
const connDetector = "connection"

// stableSession is how long a connection must survive before the reconnect
// backoff is considered forgiven and reset to its minimum.
const stableSession = 60 * time.Second

// Monitor watches a single stream.
type Monitor struct {
	stream    config.Stream
	cfg       config.Monitor
	factories []detect.Factory
	client    *http.Client
	sink      *tracker
}

// New builds a Monitor. The factories are called once per connection attempt,
// so each session gets detectors with clean state.
func New(stream config.Stream, cfg config.Monitor, factories []detect.Factory, out detect.EventSink) *Monitor {
	return &Monitor{
		stream:    stream,
		cfg:       cfg,
		factories: factories,
		client:    newClient(cfg),
		sink:      newTracker(out),
	}
}

// Name returns the configured stream name.
func (m *Monitor) Name() string { return m.stream.Name }

// Healthy reports whether the stream currently has no open problems.
func (m *Monitor) Healthy() bool { return m.sink.Healthy() }

// Run connects and reconnects until the context is cancelled. It only returns
// on cancellation: a stream that cannot be reached is a detection result, not
// a reason to give up watching it.
func (m *Monitor) Run(ctx context.Context) {
	backoff := m.cfg.ReconnectMin.D()

	for ctx.Err() == nil {
		start := time.Now()
		err := m.session(ctx)
		elapsed := time.Since(start)

		if ctx.Err() != nil {
			return
		}

		reason := "stream ended cleanly"
		if err != nil {
			reason = err.Error()
		}
		m.emit(detect.Event{
			Detector: connDetector,
			Kind:     detect.KindStuck,
			Reason:   fmt.Sprintf("disconnected after %s: %s", elapsed.Round(time.Second), reason),
			Fields:   map[string]any{"session_duration": elapsed.Round(time.Second).String()},
		})

		if elapsed >= stableSession {
			backoff = m.cfg.ReconnectMin.D()
		}
		if !sleepCtx(ctx, jitter(backoff)) {
			return
		}
		if backoff *= 2; backoff > m.cfg.ReconnectMax.D() {
			backoff = m.cfg.ReconnectMax.D()
		}
	}
}

// session holds one connection open until it fails or the context ends.
func (m *Monitor) session(ctx context.Context) error {
	// A cancellable child context is the only way to interrupt a blocked
	// read on an HTTP response body: net/http exposes no per-read deadline
	// to clients. The idle watchdog below cancels it.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(errSessionEnd)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.stream.URL, nil)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("User-Agent", m.cfg.UserAgent)
	req.Header.Set("Accept", "*/*")
	// Deliberately not requesting ICY metadata. With Icy-MetaData: 1 the
	// server interleaves metadata blocks into the audio every icy-metaint
	// bytes, which would corrupt everything handed to a decoder unless we
	// stripped them back out first.
	req.Header.Set("Icy-MetaData", "0")

	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %s", resp.Status)
	}

	info := detect.Stream{
		Name:        m.stream.Name,
		URL:         m.stream.URL,
		ContentType: resp.Header.Get("Content-Type"),
		BitrateKbps: parseBitrate(resp.Header.Get("icy-br")),
	}

	dets := m.openDetectors(ctx, info)
	defer func() {
		names := make([]string, 0, len(dets))
		for _, d := range dets {
			names = append(names, d.Name())
			if err := d.Close(); err != nil {
				m.emit(detect.Event{
					Detector: d.Name(),
					Kind:     detect.KindInfo,
					Reason:   fmt.Sprintf("close: %v", err),
				})
			}
		}
		// Whatever these detectors reported died with them.
		m.sink.clear(names)
	}()
	if len(dets) == 0 {
		return errors.New("no detectors could be started")
	}

	m.emit(detect.Event{
		Detector: connDetector,
		Kind:     detect.KindRecovered,
		Reason:   "connected",
		Fields: map[string]any{
			"content_type": info.ContentType,
			"icy_br":       info.BitrateKbps,
			"icy_name":     resp.Header.Get("icy-name"),
		},
	})

	return m.readLoop(ctx, cancel, resp, dets)
}

// readLoop pumps the response body into every detector until it fails.
func (m *Monitor) readLoop(ctx context.Context, cancel context.CancelCauseFunc, resp *http.Response, dets []detect.Detector) error {
	// The idle watchdog only exists to unblock the read. A half-open socket
	// delivers no bytes and no error, so without it this loop would sit
	// here forever while the stall detector correctly alerted about a
	// stream we were never going to reconnect to.
	idle := time.AfterFunc(m.cfg.IdleTimeout.D(), func() { cancel(errIdleTimeout) })
	defer idle.Stop()

	buf := make([]byte, m.cfg.ReadBufferBytes)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			idle.Reset(m.cfg.IdleTimeout.D())
			for _, d := range dets {
				if _, werr := d.Write(buf[:n]); werr != nil {
					m.emit(detect.Event{
						Detector: d.Name(),
						Kind:     detect.KindInfo,
						Reason:   fmt.Sprintf("write failed: %v", werr),
					})
				}
			}
		}
		if err != nil {
			if errors.Is(context.Cause(ctx), errIdleTimeout) {
				return fmt.Errorf("no data for %s", m.cfg.IdleTimeout.D())
			}
			return err
		}
	}
}

// openDetectors starts every configured detector, skipping any that refuses to
// start. One unavailable detector, a missing ffmpeg say, must not take the
// others down with it.
func (m *Monitor) openDetectors(ctx context.Context, info detect.Stream) []detect.Detector {
	dets := make([]detect.Detector, 0, len(m.factories))
	for _, f := range m.factories {
		d := f()
		if !m.wants(d.Name()) {
			continue
		}
		if err := d.Open(ctx, info, m.sink); err != nil {
			m.emit(detect.Event{
				Detector: d.Name(),
				Kind:     detect.KindInfo,
				Reason:   fmt.Sprintf("detector unavailable: %v", err),
			})
			continue
		}
		dets = append(dets, d)
	}
	return dets
}

// wants reports whether this stream opted into a detector. An empty list means
// every globally enabled detector runs.
func (m *Monitor) wants(name string) bool {
	if len(m.stream.Detectors) == 0 {
		return true
	}
	for _, want := range m.stream.Detectors {
		if want == name {
			return true
		}
	}
	return false
}

func (m *Monitor) emit(e detect.Event) {
	e.Stream = m.stream.Name
	if e.At.IsZero() {
		e.At = time.Now()
	}
	m.sink.Emit(e)
}

// parseBitrate reads the icy-br header, which is a bare number of kbit/s and
// is absent more often than not.
func parseBitrate(v string) int {
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// jitter spreads reconnect attempts so a shared origin coming back up is not
// hit by every monitor at the same instant.
func jitter(d time.Duration) time.Duration {
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

// sleepCtx waits, reporting false if the context ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
