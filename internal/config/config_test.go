package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestDurationUnmarshal(t *testing.T) {
	var d Duration

	if err := json.Unmarshal([]byte(`"90s"`), &d); err != nil {
		t.Fatalf("string duration: %v", err)
	}
	if d.D() != 90*time.Second {
		t.Errorf("got %v, want 90s", d.D())
	}

	// A bare number is read as seconds, which is what anyone writing 30
	// instead of "30s" meant.
	if err := json.Unmarshal([]byte(`30`), &d); err != nil {
		t.Fatalf("numeric duration: %v", err)
	}
	if d.D() != 30*time.Second {
		t.Errorf("got %v, want 30s", d.D())
	}

	if err := json.Unmarshal([]byte(`"nonsense"`), &d); err == nil {
		t.Error("accepted an unparseable duration")
	}
}

func TestDurationRoundTrip(t *testing.T) {
	in := Duration(2 * time.Minute)
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(b) != `"2m0s"` {
		t.Fatalf("marshal = %s, want \"2m0s\"", b)
	}
	var out Duration
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out != in {
		t.Errorf("round trip lost the value: %v != %v", out, in)
	}
}

func TestLoadKeepsDefaultsForOmittedFields(t *testing.T) {
	path := writeConfig(t, `{
		"streams": [{"name": "one", "url": "http://example.com/stream"}],
		"silence": {"enabled": true, "threshold_db": -45}
	}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Silence.ThresholdDB != -45 {
		t.Errorf("threshold_db = %v, want -45", cfg.Silence.ThresholdDB)
	}
	// Untouched fields must survive, both in the section that was written
	// to and in the ones that were not.
	if cfg.Silence.MinDuration.D() != 30*time.Second {
		t.Errorf("min_duration = %v, want the 30s default", cfg.Silence.MinDuration.D())
	}
	if !cfg.Stall.Enabled {
		t.Error("stall detector was disabled by a config that never mentioned it")
	}
	if cfg.Monitor.ReadBufferBytes != 32*1024 {
		t.Errorf("read_buffer_bytes = %d, want the 32768 default", cfg.Monitor.ReadBufferBytes)
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	path := writeConfig(t, `{
		"streams": [{"name": "one", "url": "http://example.com/stream"}],
		"silense": {"threshold_db": -45}
	}`)

	if _, err := Load(path); err == nil {
		t.Fatal("a misspelled section was accepted silently")
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:    "no streams",
			mutate:  func(c *Config) { c.Streams = nil },
			wantErr: "no streams",
		},
		{
			name: "duplicate names",
			mutate: func(c *Config) {
				c.Streams = append(c.Streams, c.Streams[0])
			},
			wantErr: "duplicate stream name",
		},
		{
			name:    "missing url",
			mutate:  func(c *Config) { c.Streams[0].URL = "" },
			wantErr: "url is required",
		},
		{
			name:    "missing name",
			mutate:  func(c *Config) { c.Streams[0].Name = "" },
			wantErr: "name is required",
		},
		{
			name:    "unknown detector",
			mutate:  func(c *Config) { c.Streams[0].Detectors = []string{"fingerprint"} },
			wantErr: "unknown detector",
		},
		{
			name: "everything disabled",
			mutate: func(c *Config) {
				c.Stall.Enabled = false
				c.Silence.Enabled = false
			},
			wantErr: "every detector is disabled",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			cfg.Streams = []Stream{{Name: "one", URL: "http://example.com/stream"}}
			tc.mutate(&cfg)

			err := cfg.Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want an error mentioning %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Validate() = %q, want it to mention %q", err, tc.wantErr)
			}
		})
	}
}

func TestValidateAcceptsAGoodConfig(t *testing.T) {
	cfg := Default()
	cfg.Streams = []Stream{
		{Name: "one", URL: "http://example.com/a"},
		{Name: "two", URL: "http://example.com/b", Detectors: []string{"stall"}},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestDetectorConfigConversion(t *testing.T) {
	cfg := Default()
	cfg.Stall.Window = Duration(45 * time.Second)
	cfg.Silence.MinDuration = Duration(20 * time.Second)

	if got := cfg.StallConfig().Window; got != 45*time.Second {
		t.Errorf("stall window = %v, want 45s", got)
	}
	if got := cfg.SilenceConfig().MinDuration; got != 20*time.Second {
		t.Errorf("silence min duration = %v, want 20s", got)
	}
}
