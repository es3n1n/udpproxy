package main

import (
	"context"
	"flag"
	"log"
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

	if *backendPort <= 0 || *backendPort > 65535 {
		log.Fatal("-backend-port must be 1..65535")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	res, err := resolver.NewK8s(ctx, uint16(*backendPort))
	if err != nil {
		log.Fatalf("resolver: %v", err)
	}

	p := proxy.New(proxy.Config{Listen: *listen, Idle: *idle, Resolver: res})
	log.Printf("udp-router listening on %s", *listen)
	if err := p.Run(ctx); err != nil {
		log.Fatalf("run: %v", err)
	}
}
