// Command shadowproxy relays TCP clients to a primary upstream and mirrors
// their traffic to shadow upstreams. See README.md for the design.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/malviska/tcp-shadow-proxy/internal/config"
	"github.com/malviska/tcp-shadow-proxy/internal/metrics"
	"github.com/malviska/tcp-shadow-proxy/internal/proxy"
	"golang.org/x/exp/slog"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "shadowproxy:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("shadowproxy", flag.ContinueOnError)
	configPath := fs.String("config", "config.json", "path to the JSON config file")
	logLevel := fs.String("log-level", "info", "log level: debug, info, warn or error")
	logJSON := fs.Bool("log-json", false, "write logs as JSON")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *showVersion {
		fmt.Println(version)
		return nil
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("invalid -log-level %q", *logLevel)
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler = slog.NewTextHandler(os.Stderr, opts)
	if *logJSON {
		handler = slog.NewJSONHandler(os.Stderr, opts)
	}
	log := slog.New(handler)

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	// Bind every socket before serving anything, so a port conflict fails
	// the start instead of leaving a half-running proxy.
	reg := metrics.NewRegistry()
	listeners := make([]*proxy.Listener, 0, len(cfg.Listeners))
	closeAll := func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}
	for _, lc := range cfg.Listeners {
		l, err := proxy.NewListener(lc, reg, log)
		if err != nil {
			closeAll()
			return err
		}
		listeners = append(listeners, l)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Info("shadowproxy started", "version", version, "listeners", len(listeners))
	var wg sync.WaitGroup
	for _, l := range listeners {
		l := l
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := l.Serve(ctx); err != nil {
				log.Error("listener stopped", "err", err)
			}
		}()
	}

	<-ctx.Done()
	stop() // restore default signal handling: a second Ctrl-C exits at once
	log.Info("shutting down, closing sessions")
	wg.Wait()
	log.Info("all sessions closed")
	return nil
}
