package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"udprouter/internal/proxy"
	"udprouter/internal/resolver"
)

func main() {
	var (
		listen      = flag.String("listen", ":1337", "UDP listen address")
		idle        = flag.Duration("idle", 60*time.Second, "idle flow eviction timeout")
		backendPort = flag.Int("backend-port", 0, "backend UDP port on each instance pod")
	)
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))

	if *backendPort <= 0 || *backendPort > 65535 {
		slog.Error("invalid -backend-port (want 1..65535)", "value", *backendPort)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	slog.Info("starting", "listen", *listen, "backendPort", *backendPort, "idle", *idle)

	res, err := resolver.NewK8s(ctx, uint16(*backendPort))
	if err != nil {
		slog.Error("resolver init failed", "err", err)
		os.Exit(1)
	}

	if err := proxy.New(proxy.Config{Listen: *listen, Idle: *idle, Resolver: res}).Run(ctx); err != nil {
		slog.Error("run failed", "err", err)
		os.Exit(1)
	}
}
