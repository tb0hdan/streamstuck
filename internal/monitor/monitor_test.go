package monitor

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tb0hdan/streamstuck/internal/config"
	"github.com/tb0hdan/streamstuck/internal/detect"
)

// inertStall is the byte-rate watchdog configured never to fire, so tests of
// the connection layer are not disturbed by it.
func inertStall() []detect.Factory {
	cfg := detect.DefaultStallConfig()
	cfg.StallAfter = time.Hour
	cfg.Warmup = time.Hour
	return []detect.Factory{func() detect.Detector { return detect.NewStall(cfg) }}
}

func TestMonitorReconnectsAfterOriginDrops(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "audio/mpeg")
		w.Header().Set("icy-br", "128")
		w.Write(bytes.Repeat([]byte{0x55}, 4096))
	}))
	defer srv.Close()

	out := &collector{}
	m := New(config.Stream{Name: "test", URL: srv.URL}, testMonitorConfig(), inertStall(), out)

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	m.Run(ctx)

	if got := hits.Load(); got < 2 {
		t.Fatalf("connected %d time(s), want the monitor to keep reconnecting", got)
	}

	var sawDisconnect bool
	for _, e := range out.all() {
		if e.Kind == detect.KindStuck && e.Detector == connDetector {
			sawDisconnect = true
		}
	}
	if !sawDisconnect {
		t.Error("no stuck event reported for the dropped connection")
	}
}

func TestMonitorReportsIdleOrigin(t *testing.T) {
	// A server that sends headers and then simply never sends a body: the
	// half-open socket case, which no read error will ever surface.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()

	out := &collector{}
	m := New(config.Stream{Name: "test", URL: srv.URL}, testMonitorConfig(), inertStall(), out)

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	m.Run(ctx)

	var reason string
	for _, e := range out.all() {
		if e.Kind == detect.KindStuck && e.Detector == connDetector {
			reason = e.Reason
			break
		}
	}
	if reason == "" {
		t.Fatal("idle origin never reported as stuck")
	}
	if !bytes.Contains([]byte(reason), []byte("no data for")) {
		t.Errorf("reason = %q, want it to name the idle timeout", reason)
	}
}

func TestMonitorReportsBadStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "gone", http.StatusNotFound)
	}))
	defer srv.Close()

	out := &collector{}
	m := New(config.Stream{Name: "test", URL: srv.URL}, testMonitorConfig(), inertStall(), out)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	m.Run(ctx)

	if n := out.count(detect.KindStuck); n != 1 {
		t.Fatalf("got %d stuck events for a persistently 404ing origin, want exactly 1", n)
	}
}

func TestMonitorRespectsPerStreamDetectorList(t *testing.T) {
	m := New(
		config.Stream{Name: "test", URL: "http://example.invalid", Detectors: []string{"silence"}},
		testMonitorConfig(), inertStall(), &collector{},
	)
	if m.wants("stall") {
		t.Error("stall ran for a stream that only asked for silence")
	}
	if !m.wants("silence") {
		t.Error("silence did not run for a stream that asked for it")
	}
}

func TestParseBitrate(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want int
	}{
		{"128", 128},
		{"", 0},
		{"not-a-number", 0},
		{"0", 0},
		{"-5", 0},
	} {
		if got := parseBitrate(tc.in); got != tc.want {
			t.Errorf("parseBitrate(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
