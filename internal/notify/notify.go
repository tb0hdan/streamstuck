// Package notify turns detector events into something a human or another
// system will see.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/tb0hdan/streamstuck/internal/detect"
)

// Multi fans an event out to several sinks.
func Multi(sinks ...detect.EventSink) detect.EventSink {
	return detect.SinkFunc(func(e detect.Event) {
		for _, s := range sinks {
			s.Emit(e)
		}
	})
}

// NewLogger writes events through slog, mapping a stuck stream to error level
// so it stands out in whatever collects the logs.
func NewLogger(log *slog.Logger) detect.EventSink {
	return detect.SinkFunc(func(e detect.Event) {
		attrs := []any{
			slog.String("stream", e.Stream),
			slog.String("detector", e.Detector),
			slog.String("state", e.Kind.String()),
		}
		for k, v := range e.Fields {
			attrs = append(attrs, slog.Any(k, v))
		}
		switch e.Kind {
		case detect.KindStuck:
			log.Error(e.Reason, attrs...)
		case detect.KindRecovered:
			log.Warn(e.Reason, attrs...)
		default:
			log.Info(e.Reason, attrs...)
		}
	})
}

// Webhook POSTs alerting events as JSON.
//
// Delivery runs on its own goroutine behind a bounded queue: a detector must
// never wait on a slow HTTP endpoint, because the goroutine it would block is
// the one doing the detecting.
type Webhook struct {
	url    string
	client *http.Client
	log    *slog.Logger

	queue     chan detect.Event
	done      chan struct{}
	closeOnce sync.Once
}

type webhookPayload struct {
	Stream   string         `json:"stream"`
	Detector string         `json:"detector"`
	State    string         `json:"state"`
	Reason   string         `json:"reason"`
	At       time.Time      `json:"at"`
	Fields   map[string]any `json:"fields,omitempty"`
}

// NewWebhook starts a webhook sink. Info events are not delivered; the log is
// the right place for those.
func NewWebhook(url string, log *slog.Logger) *Webhook {
	w := &Webhook{
		url:    url,
		client: &http.Client{Timeout: 10 * time.Second},
		log:    log,
		queue:  make(chan detect.Event, 256),
		done:   make(chan struct{}),
	}
	go w.run()
	return w
}

// Emit implements detect.EventSink. It drops the event rather than blocking if
// the queue has backed up.
func (w *Webhook) Emit(e detect.Event) {
	if e.Kind == detect.KindInfo {
		return
	}
	select {
	case w.queue <- e:
	default:
		w.log.Warn("webhook queue full, dropping event",
			slog.String("stream", e.Stream),
			slog.String("detector", e.Detector))
	}
}

func (w *Webhook) run() {
	defer close(w.done)
	for e := range w.queue {
		w.post(e)
	}
}

func (w *Webhook) post(e detect.Event) {
	body, err := json.Marshal(webhookPayload{
		Stream:   e.Stream,
		Detector: e.Detector,
		State:    e.Kind.String(),
		Reason:   e.Reason,
		At:       e.At,
		Fields:   e.Fields,
	})
	if err != nil {
		w.log.Error("webhook marshal failed", slog.Any("err", err))
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(body))
	if err != nil {
		w.log.Error("webhook request failed", slog.Any("err", err))
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := w.client.Do(req)
	if err != nil {
		w.log.Error("webhook delivery failed", slog.Any("err", err))
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		w.log.Error("webhook rejected", slog.String("status", resp.Status))
	}
}

// Close drains the queue and stops the delivery goroutine.
func (w *Webhook) Close() {
	w.closeOnce.Do(func() {
		close(w.queue)
		<-w.done
	})
}
