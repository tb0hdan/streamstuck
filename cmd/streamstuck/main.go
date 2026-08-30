// Command streamstuck watches internet radio streams and reports the ones that
// have quietly stopped working.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/tb0hdan/streamstuck/internal/config"
	"github.com/tb0hdan/streamstuck/internal/detect"
	"github.com/tb0hdan/streamstuck/internal/monitor"
	"github.com/tb0hdan/streamstuck/internal/notify"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "streamstuck:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		configPath = flag.String("config", "", "path to config file")
		url        = flag.String("url", "", "watch a single stream URL with default settings, no config file")
		checkOnly  = flag.Bool("check", false, "validate the config and exit")
	)
	flag.Parse()

	cfg, err := loadConfig(*configPath, *url)
	if err != nil {
		return err
	}
	if *checkOnly {
		fmt.Printf("config ok: %d stream(s)\n", len(cfg.Streams))
		return nil
	}

	log := newLogger(cfg)

	sinks := []detect.EventSink{notify.NewLogger(log)}
	if cfg.WebhookURL != "" {
		wh := notify.NewWebhook(cfg.WebhookURL, log)
		defer wh.Close()
		sinks = append(sinks, wh)
	}
	sink := notify.Multi(sinks...)

	factories := buildFactories(cfg)
	if len(factories) == 0 {
		return errors.New("no detectors enabled")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("starting",
		slog.Int("streams", len(cfg.Streams)),
		slog.Int("detectors", len(factories)))

	var wg sync.WaitGroup
	for _, s := range cfg.Streams {
		m := monitor.New(s, cfg.Monitor, factories, sink)
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.Run(ctx)
		}()
	}

	<-ctx.Done()
	log.Info("shutting down")
	wg.Wait()
	return nil
}

// loadConfig takes the config file, or synthesizes one from -url so a single
// stream can be checked without writing a file first.
func loadConfig(path, url string) (config.Config, error) {
	switch {
	case path != "" && url != "":
		return config.Config{}, errors.New("use -config or -url, not both")
	case path != "":
		return config.Load(path)
	case url != "":
		cfg := config.Default()
		cfg.Streams = []config.Stream{{Name: shortName(url), URL: url}}
		return cfg, cfg.Validate()
	default:
		return config.Config{}, errors.New("need -config <file> or -url <stream>")
	}
}

// buildFactories turns the enabled detectors into per-connection constructors.
// Adding a detector means adding one case here and implementing the interface;
// nothing else in the program needs to know about it.
func buildFactories(cfg config.Config) []detect.Factory {
	var factories []detect.Factory
	if cfg.Stall.Enabled {
		sc := cfg.StallConfig()
		factories = append(factories, func() detect.Detector { return detect.NewStall(sc) })
	}
	if cfg.Silence.Enabled {
		sc := cfg.SilenceConfig()
		factories = append(factories, func() detect.Detector { return detect.NewSilence(sc) })
	}
	return factories
}

func newLogger(cfg config.Config) *slog.Logger {
	level := slog.LevelInfo
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}

	if strings.EqualFold(cfg.LogFormat, "json") {
		return slog.New(slog.NewJSONHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stdout, opts))
}

// shortName derives a readable stream name from a URL for the -url mode.
func shortName(url string) string {
	s := strings.TrimPrefix(strings.TrimPrefix(url, "https://"), "http://")
	if i := strings.IndexAny(s, "/?"); i > 0 {
		s = s[:i]
	}
	if s == "" {
		return url
	}
	return s
}
