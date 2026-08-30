// Package detect contains the stuck-stream detectors and the interface they
// share. Detectors are deliberately narrow: each one watches a single symptom
// and reports transitions into and out of a bad state. Deciding what those
// transitions mean for a stream as a whole is the monitor's job.
package detect

import (
	"context"
	"time"
)

// Kind classifies an Event.
type Kind int

const (
	// KindStuck means the detector believes the stream has gone bad.
	KindStuck Kind = iota
	// KindRecovered means a previously reported problem has cleared.
	KindRecovered
	// KindInfo is a non-alerting observation: a reconnect, a degraded
	// detector, a dropped buffer.
	KindInfo
)

func (k Kind) String() string {
	switch k {
	case KindStuck:
		return "stuck"
	case KindRecovered:
		return "recovered"
	case KindInfo:
		return "info"
	default:
		return "unknown"
	}
}

// Event is a single observation about a stream.
type Event struct {
	Stream   string
	Detector string
	Kind     Kind
	Reason   string
	At       time.Time
	// Fields carries detector-specific numbers for structured logging.
	Fields map[string]any
}

// EventSink receives events. Implementations must be safe for concurrent use:
// every detector emits from its own goroutine.
type EventSink interface {
	Emit(Event)
}

// SinkFunc adapts a function to EventSink.
type SinkFunc func(Event)

// Emit implements EventSink.
func (f SinkFunc) Emit(e Event) { f(e) }

// Stream describes the connection a Detector has been attached to. Bitrate and
// content type come from the response headers and are frequently absent, so
// detectors must cope with the zero value.
type Stream struct {
	Name        string
	URL         string
	ContentType string
	// BitrateKbps is the advertised bitrate from the icy-br header, or 0
	// when the origin did not tell us.
	BitrateKbps int
}

// Detector inspects one connection's worth of stream data.
//
// Lifecycle is Open, then zero or more Write calls, then Close. A fresh
// Detector is built for every connection attempt, so implementations never
// need to reset themselves.
//
// Write is only ever called from the monitor's read goroutine, so it does not
// need to be safe against itself, but any state shared with a background
// goroutine does need synchronizing.
//
// Write must return promptly. A detector feeding a slow consumer such as a
// subprocess is responsible for its own buffering: blocking here stalls the
// read loop, the socket buffer fills, and the origin eventually drops us for
// being a slow client. That would turn the detector into the outage it is
// supposed to be watching for.
type Detector interface {
	// Name identifies the detector in events. Must be stable, it is the
	// key the monitor tracks state under.
	Name() string
	// Open starts detection. The context is cancelled when the connection
	// ends; a detector that runs a background goroutine should use it.
	Open(ctx context.Context, s Stream, sink EventSink) error
	// Write feeds raw stream bytes to the detector.
	Write(p []byte) (int, error)
	// Close releases resources. It is always called if Open succeeded.
	Close() error
}

// Factory builds a fresh Detector for a connection.
type Factory func() Detector
