// Package config defines the on-disk configuration file and converts it into
// the plain Go values the rest of the program uses. Keeping JSON concerns here
// leaves the detectors free of serialization tags.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/tb0hdan/streamstuck/internal/detect"
)

// Duration is a time.Duration written in the config as a Go duration string
// ("30s", "2m"), which is far more readable than a nanosecond count.
type Duration time.Duration

// UnmarshalJSON accepts either a duration string or a number of seconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	switch val := v.(type) {
	case string:
		parsed, err := time.ParseDuration(val)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", val, err)
		}
		*d = Duration(parsed)
	case float64:
		*d = Duration(time.Duration(val) * time.Second)
	default:
		return fmt.Errorf("invalid duration %v", v)
	}
	return nil
}

// MarshalJSON writes the duration back as a string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// D converts back to a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Config is the whole configuration file.
type Config struct {
	LogLevel   string   `json:"log_level"`
	LogFormat  string   `json:"log_format"`
	WebhookURL string   `json:"webhook_url"`
	Monitor    Monitor  `json:"monitor"`
	Stall      Stall    `json:"stall"`
	Silence    Silence  `json:"silence"`
	Streams    []Stream `json:"streams"`
}

// Monitor holds connection and reconnect behaviour.
type Monitor struct {
	UserAgent string `json:"user_agent"`
	// ConnectTimeout bounds DNS, TCP and TLS setup.
	ConnectTimeout Duration `json:"connect_timeout"`
	// ResponseHeaderTimeout bounds the wait for response headers. It must
	// not cover the body, which is infinite by design.
	ResponseHeaderTimeout Duration `json:"response_header_timeout"`
	// IdleTimeout forces a reconnect when no bytes at all arrive for this
	// long. The stall detector decides whether that is worth alerting on;
	// this exists so a half-open socket does not block the read forever.
	IdleTimeout Duration `json:"idle_timeout"`
	// ReadBufferBytes is the size of each read from the response body.
	ReadBufferBytes int `json:"read_buffer_bytes"`
	// ReconnectMin and ReconnectMax bound the exponential backoff.
	ReconnectMin Duration `json:"reconnect_min"`
	ReconnectMax Duration `json:"reconnect_max"`
	// MaxRedirects guards against a redirect loop dressed up as a stream.
	MaxRedirects int `json:"max_redirects"`
}

// Stall mirrors detect.StallConfig.
type Stall struct {
	Enabled        bool     `json:"enabled"`
	MinBytesPerSec float64  `json:"min_bytes_per_sec"`
	RateFactor     float64  `json:"rate_factor"`
	Window         Duration `json:"window"`
	StallAfter     Duration `json:"stall_after"`
	Interval       Duration `json:"interval"`
	Warmup         Duration `json:"warmup"`
}

// Silence mirrors detect.SilenceConfig.
type Silence struct {
	Enabled     bool     `json:"enabled"`
	FFmpegPath  string   `json:"ffmpeg_path"`
	ThresholdDB float64  `json:"threshold_db"`
	MinDuration Duration `json:"min_duration"`
	QueueDepth  int      `json:"queue_depth"`
	InputArgs   []string `json:"input_args"`
}

// Stream is one radio station to watch.
type Stream struct {
	Name string `json:"name"`
	URL  string `json:"url"`
	// Detectors optionally narrows which detectors run for this stream.
	// Empty means every globally enabled detector.
	Detectors []string `json:"detectors"`
}

// Default returns the configuration used when a file omits a field.
func Default() Config {
	stall := detect.DefaultStallConfig()
	silence := detect.DefaultSilenceConfig()
	return Config{
		LogLevel:  "info",
		LogFormat: "text",
		Monitor: Monitor{
			UserAgent:             "streamstuck/1.0",
			ConnectTimeout:        Duration(10 * time.Second),
			ResponseHeaderTimeout: Duration(15 * time.Second),
			IdleTimeout:           Duration(30 * time.Second),
			ReadBufferBytes:       32 * 1024,
			ReconnectMin:          Duration(2 * time.Second),
			ReconnectMax:          Duration(2 * time.Minute),
			MaxRedirects:          5,
		},
		Stall: Stall{
			Enabled:        true,
			MinBytesPerSec: stall.MinBytesPerSec,
			RateFactor:     stall.RateFactor,
			Window:         Duration(stall.Window),
			StallAfter:     Duration(stall.StallAfter),
			Interval:       Duration(stall.Interval),
			Warmup:         Duration(stall.Warmup),
		},
		Silence: Silence{
			Enabled:     true,
			FFmpegPath:  silence.FFmpegPath,
			ThresholdDB: silence.ThresholdDB,
			MinDuration: Duration(silence.MinDuration),
			QueueDepth:  silence.QueueDepth,
		},
	}
}

// Load reads a config file on top of the defaults, so a short file only has to
// state what it changes.
func Load(path string) (Config, error) {
	cfg := Default()
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Validate rejects a config that would produce a monitor that cannot work.
func (c Config) Validate() error {
	if len(c.Streams) == 0 {
		return errors.New("config: no streams defined")
	}
	seen := make(map[string]bool, len(c.Streams))
	for i, s := range c.Streams {
		if s.Name == "" {
			return fmt.Errorf("config: streams[%d]: name is required", i)
		}
		if seen[s.Name] {
			return fmt.Errorf("config: duplicate stream name %q", s.Name)
		}
		seen[s.Name] = true
		if s.URL == "" {
			return fmt.Errorf("config: stream %q: url is required", s.Name)
		}
		for _, d := range s.Detectors {
			if d != "stall" && d != "silence" {
				return fmt.Errorf("config: stream %q: unknown detector %q", s.Name, d)
			}
		}
	}
	if !c.Stall.Enabled && !c.Silence.Enabled {
		return errors.New("config: every detector is disabled")
	}
	if c.Monitor.ReadBufferBytes <= 0 {
		return errors.New("config: monitor.read_buffer_bytes must be positive")
	}
	return nil
}

// StallConfig converts to the detector's own config type.
func (c Config) StallConfig() detect.StallConfig {
	return detect.StallConfig{
		MinBytesPerSec: c.Stall.MinBytesPerSec,
		RateFactor:     c.Stall.RateFactor,
		Window:         c.Stall.Window.D(),
		StallAfter:     c.Stall.StallAfter.D(),
		Interval:       c.Stall.Interval.D(),
		Warmup:         c.Stall.Warmup.D(),
	}
}

// SilenceConfig converts to the detector's own config type.
func (c Config) SilenceConfig() detect.SilenceConfig {
	return detect.SilenceConfig{
		FFmpegPath:  c.Silence.FFmpegPath,
		ThresholdDB: c.Silence.ThresholdDB,
		MinDuration: c.Silence.MinDuration.D(),
		QueueDepth:  c.Silence.QueueDepth,
		InputArgs:   c.Silence.InputArgs,
	}
}
