package detect

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SilenceConfig tunes the dead-air detector.
type SilenceConfig struct {
	// FFmpegPath is the binary to run. Defaults to "ffmpeg" on PATH.
	FFmpegPath string
	// ThresholdDB is the level below which audio counts as silence.
	// -50 catches true digital silence and most dead-air-with-hum cases;
	// go closer to -60 if an encoder adds noise, closer to -40 to catch a
	// very quiet feed.
	ThresholdDB float64
	// MinDuration is how long the audio must stay below the threshold
	// before ffmpeg reports it. This is also the detector's alert latency.
	MinDuration time.Duration
	// QueueDepth is how many read-loop chunks may be in flight to ffmpeg
	// before chunks start being dropped.
	QueueDepth int
	// InputArgs are extra ffmpeg arguments placed before -i, for cases
	// where probing needs help, e.g. ["-f", "mp3"].
	InputArgs []string
}

// DefaultSilenceConfig alerts on 30 seconds below -50 dB.
func DefaultSilenceConfig() SilenceConfig {
	return SilenceConfig{
		FFmpegPath:  "ffmpeg",
		ThresholdDB: -50,
		MinDuration: 30 * time.Second,
		QueueDepth:  256,
	}
}

func (c SilenceConfig) normalize() SilenceConfig {
	if c.FFmpegPath == "" {
		c.FFmpegPath = "ffmpeg"
	}
	if c.ThresholdDB == 0 {
		c.ThresholdDB = -50
	}
	if c.MinDuration <= 0 {
		c.MinDuration = 30 * time.Second
	}
	if c.QueueDepth <= 0 {
		c.QueueDepth = 256
	}
	return c
}

var (
	silenceStartRE = regexp.MustCompile(`silence_start:\s*(-?[0-9]+(?:\.[0-9]+)?)`)
	silenceEndRE   = regexp.MustCompile(`silence_end:\s*(-?[0-9]+(?:\.[0-9]+)?)\s*\|\s*silence_duration:\s*([0-9]+(?:\.[0-9]+)?)`)
)

// Silence reports dead air by piping the stream through ffmpeg's silencedetect
// filter and watching its log output.
//
// This is the detector that catches the failure a byte-rate watchdog cannot: a
// stream that is connected, delivering its full bitrate, and encoding nothing
// but a flat line. Note that alerting is inherently delayed by MinDuration,
// because that is how long ffmpeg waits before it will call a quiet passage
// silence.
type Silence struct {
	cfg SilenceConfig

	stream Stream
	sink   EventSink

	cmd  *exec.Cmd
	pipe *asyncPipe

	waitDone  chan struct{}
	closeOnce sync.Once

	// tail holds the most recent ffmpeg stderr lines. Written and read
	// only by the watch goroutine.
	tail []string
}

// tailLines is how much ffmpeg stderr to keep for diagnostics. Enough to carry
// the actual error and the stream description above it.
const tailLines = 8

// NewSilence builds a dead-air detector.
func NewSilence(cfg SilenceConfig) *Silence {
	return &Silence{cfg: cfg.normalize()}
}

// Name implements Detector.
func (d *Silence) Name() string { return "silence" }

// Open implements Detector. It starts ffmpeg; a missing binary or an immediate
// failure to start is returned so the monitor can run without this detector
// rather than failing the whole stream.
func (d *Silence) Open(ctx context.Context, s Stream, sink EventSink) error {
	d.stream = s
	d.sink = sink

	args := []string{"-hide_banner", "-nostats", "-loglevel", "info"}
	args = append(args, d.cfg.InputArgs...)
	args = append(args,
		"-i", "pipe:0",
		"-af", fmt.Sprintf("silencedetect=noise=%sdB:d=%s",
			strconv.FormatFloat(d.cfg.ThresholdDB, 'f', -1, 64),
			strconv.FormatFloat(d.cfg.MinDuration.Seconds(), 'f', -1, 64)),
		"-f", "null", "-",
	)

	// Not CommandContext: cancelling the context kills ffmpeg mid-write and
	// the resulting broken pipe races with our own shutdown. Close drives
	// the teardown instead, and the monitor always calls it.
	d.cmd = exec.Command(d.cfg.FFmpegPath, args...)

	stdin, err := d.cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("silence: stdin pipe: %w", err)
	}
	stderr, err := d.cmd.StderrPipe()
	if err != nil {
		stdin.Close()
		return fmt.Errorf("silence: stderr pipe: %w", err)
	}
	if err := d.cmd.Start(); err != nil {
		stdin.Close()
		return fmt.Errorf("silence: start %s: %w", d.cfg.FFmpegPath, err)
	}

	d.pipe = newAsyncPipe(stdin, d.cfg.QueueDepth, func(err error) {
		d.info("ffmpeg stdin closed: %v", err)
	})

	d.waitDone = make(chan struct{})
	go d.watch(stderr)

	return nil
}

// Write implements Detector. The bytes are queued, never written to ffmpeg
// synchronously, so a wedged subprocess cannot stall the read loop.
func (d *Silence) Write(p []byte) (int, error) { return d.pipe.Write(p) }

// Close implements Detector. It closes ffmpeg's stdin, which makes ffmpeg
// finish and exit on its own, then reaps it, killing if it overstays.
func (d *Silence) Close() error {
	var err error
	d.closeOnce.Do(func() {
		if d.pipe != nil {
			err = d.pipe.Close()
		}
		if d.waitDone == nil {
			return
		}
		select {
		case <-d.waitDone:
		case <-time.After(5 * time.Second):
			_ = d.cmd.Process.Kill()
			<-d.waitDone
		}
	})
	return err
}

// watch consumes ffmpeg's stderr to EOF, translating silencedetect lines into
// events, then reaps the process.
func (d *Silence) watch(stderr io.ReadCloser) {
	defer close(d.waitDone)

	silent := false
	sc := bufio.NewScanner(stderr)
	for sc.Scan() {
		line := sc.Text()
		d.remember(line)

		if m := silenceStartRE.FindStringSubmatch(line); m != nil {
			if silent {
				continue
			}
			silent = true
			at, _ := strconv.ParseFloat(m[1], 64)
			d.sink.Emit(Event{
				Stream:   d.stream.Name,
				Detector: d.Name(),
				Kind:     KindStuck,
				At:       time.Now(),
				Reason: fmt.Sprintf("dead air: below %.1f dB for at least %s",
					d.cfg.ThresholdDB, d.cfg.MinDuration),
				Fields: map[string]any{
					"stream_time_sec": at,
					"threshold_db":    d.cfg.ThresholdDB,
					"dropped_bytes":   d.pipe.Dropped(),
				},
			})
			continue
		}

		if m := silenceEndRE.FindStringSubmatch(line); m != nil {
			if !silent {
				continue
			}
			silent = false
			dur, _ := strconv.ParseFloat(m[2], 64)
			d.sink.Emit(Event{
				Stream:   d.stream.Name,
				Detector: d.Name(),
				Kind:     KindRecovered,
				At:       time.Now(),
				Reason:   fmt.Sprintf("audio returned after %.1fs of silence", dur),
				Fields:   map[string]any{"silence_duration_sec": dur},
			})
		}
	}

	// Draining stderr to EOF before Wait is required: Wait closes the pipe
	// out from under a concurrent reader.
	if waitErr := d.cmd.Wait(); waitErr != nil {
		d.info("ffmpeg exited: %v (dropped %d bytes); last output: %s",
			waitErr, d.pipe.Dropped(), strings.Join(d.tail, " | "))
	}
}

// remember keeps the last few stderr lines so a non-zero exit can say why.
// ffmpeg reports a missing codec or an unparseable stream this way and nowhere
// else, and without it every failure looks like a bare "exit status 255".
func (d *Silence) remember(line string) {
	line = strings.TrimSpace(line)
	if line == "" || silenceStartRE.MatchString(line) || silenceEndRE.MatchString(line) {
		return
	}
	d.tail = append(d.tail, line)
	if len(d.tail) > tailLines {
		d.tail = d.tail[len(d.tail)-tailLines:]
	}
}

func (d *Silence) info(format string, args ...any) {
	d.sink.Emit(Event{
		Stream:   d.stream.Name,
		Detector: d.Name(),
		Kind:     KindInfo,
		At:       time.Now(),
		Reason:   fmt.Sprintf(format, args...),
	})
}
