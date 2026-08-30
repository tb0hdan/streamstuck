package detect

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestSilenceLineParsing(t *testing.T) {
	start := "[silencedetect @ 0x5581f4a] silence_start: 12.345"
	m := silenceStartRE.FindStringSubmatch(start)
	if m == nil {
		t.Fatalf("silence_start line not matched")
	}
	if m[1] != "12.345" {
		t.Errorf("start timestamp = %q, want 12.345", m[1])
	}

	end := "[silencedetect @ 0x5581f4a] silence_end: 42.5 | silence_duration: 30.155"
	m = silenceEndRE.FindStringSubmatch(end)
	if m == nil {
		t.Fatalf("silence_end line not matched")
	}
	if m[1] != "42.5" || m[2] != "30.155" {
		t.Errorf("end match = %v, want [42.5 30.155]", m[1:])
	}

	// ffmpeg reports a negative start when silence precedes the first PTS.
	if m := silenceStartRE.FindStringSubmatch("silence_start: -0.001"); m == nil || m[1] != "-0.001" {
		t.Errorf("negative silence_start not matched: %v", m)
	}

	// A silence_end line must not be misread as a start.
	if silenceStartRE.MatchString(end) {
		t.Errorf("silence_end line matched the silence_start pattern")
	}
}

// genAudio renders a few seconds of a lavfi source to a WAV file and returns
// its bytes, giving the detector something real to chew on.
func genAudio(t *testing.T, source string, seconds int) []byte {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}

	out := filepath.Join(t.TempDir(), "audio.wav")
	cmd := exec.Command("ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", source,
		"-t", strconv.Itoa(seconds),
		"-c:a", "pcm_s16le", out)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generate audio: %v\n%s", err, output)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read generated audio: %v", err)
	}
	return b
}

// runSilence feeds audio through the detector and returns everything it said.
func runSilence(t *testing.T, audio []byte, cfg SilenceConfig) *collector {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sink := newCollector()
	d := NewSilence(cfg)
	if err := d.Open(ctx, Stream{Name: "test"}, sink); err != nil {
		t.Skipf("cannot start ffmpeg: %v", err)
	}

	const chunk = 32 * 1024
	for i := 0; i < len(audio); i += chunk {
		end := min(i+chunk, len(audio))
		if _, err := d.Write(audio[i:end]); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}

	// Close waits for ffmpeg to drain and exit, so every event it was ever
	// going to emit has arrived by the time this returns.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return sink
}

func TestSilenceDetectsDeadAir(t *testing.T) {
	audio := genAudio(t, "anullsrc=r=44100:cl=mono", 5)

	cfg := DefaultSilenceConfig()
	cfg.MinDuration = time.Second
	sink := runSilence(t, audio, cfg)

	if n := sink.count(KindStuck); n != 1 {
		t.Fatalf("got %d stuck event(s) for five seconds of silence, want 1", n)
	}
}

func TestSilenceIgnoresRealAudio(t *testing.T) {
	audio := genAudio(t, "sine=frequency=440:sample_rate=44100", 5)

	cfg := DefaultSilenceConfig()
	cfg.MinDuration = time.Second
	sink := runSilence(t, audio, cfg)

	if n := sink.count(KindStuck); n != 0 {
		t.Fatalf("got %d stuck event(s) for a 440 Hz tone, want 0", n)
	}
}

func TestSilenceMissingBinaryIsAnError(t *testing.T) {
	cfg := DefaultSilenceConfig()
	cfg.FFmpegPath = filepath.Join(t.TempDir(), "definitely-not-ffmpeg")

	d := NewSilence(cfg)
	err := d.Open(context.Background(), Stream{Name: "test"}, newCollector())
	if err == nil {
		d.Close()
		t.Fatal("Open succeeded with a missing binary, want an error so the monitor can carry on without this detector")
	}
}
