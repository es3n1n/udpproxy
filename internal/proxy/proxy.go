package proxy

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"udprouter/internal/resolver"
)

const (
	prefixLen = 16
	bufSize   = 2048
)

type Config struct {
	Listen   string
	Idle     time.Duration
	Resolver resolver.Resolver
}

type flow struct {
	up       *net.UDPConn
	client   netip.AddrPort
	id       [16]byte
	lastSeen atomic.Int64
	dead     atomic.Bool
}

type Proxy struct {
	cfg     Config
	returns sync.WaitGroup
}

func New(cfg Config) *Proxy {
	if cfg.Idle <= 0 {
		cfg.Idle = 60 * time.Second
	}
	return &Proxy{cfg: cfg}
}

func (p *Proxy) Run(ctx context.Context) error {
	n := runtime.GOMAXPROCS(0)
	socks := make([]*net.UDPConn, 0, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		sock, err := listenReusePort(ctx, p.cfg.Listen)
		if err != nil {
			for _, s := range socks {
				_ = s.Close()
			}
			return fmt.Errorf("listen %s: %w", p.cfg.Listen, err)
		}
		socks = append(socks, sock)
		w := &worker{
			sock:    sock,
			res:     p.cfg.Resolver,
			idle:    p.cfg.Idle,
			flows:   make(map[netip.AddrPort]*flow),
			returns: &p.returns,
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.run()
		}()
	}
	slog.Info("listening", "addr", p.cfg.Listen, "workers", n)

	<-ctx.Done()
	slog.Info("draining")
	for _, s := range socks {
		_ = s.Close()
	}
	wg.Wait()
	p.returns.Wait()
	slog.Info("stopped")
	return nil
}

type worker struct {
	sock    *net.UDPConn
	res     resolver.Resolver
	idle    time.Duration
	flows   map[netip.AddrPort]*flow
	returns *sync.WaitGroup
}

func (w *worker) run() {
	defer w.closeAll()

	buf := make([]byte, bufSize)
	sweepEvery := w.idle / 2
	if sweepEvery <= 0 {
		sweepEvery = time.Second
	}
	deadline := time.Now().Add(sweepEvery)
	_ = w.sock.SetReadDeadline(deadline)

	for {
		n, src, err := w.sock.ReadFromUDPAddrPort(buf)
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				w.sweep()
				deadline = time.Now().Add(sweepEvery)
				_ = w.sock.SetReadDeadline(deadline)
				continue
			}
			return
		}
		if n >= prefixLen {
			var id [16]byte
			copy(id[:], buf[:prefixLen])
			w.forward(src, id, buf[prefixLen:n])
		}
		if time.Now().After(deadline) {
			w.sweep()
			deadline = time.Now().Add(sweepEvery)
			_ = w.sock.SetReadDeadline(deadline)
		}
	}
}

func (w *worker) forward(src netip.AddrPort, id [16]byte, payload []byte) {
	f := w.flows[src]
	if f != nil && f.dead.Load() {
		slog.Info("flow re-keying: backend gone", "client", src)
		_ = f.up.Close()
		delete(w.flows, src)
		f = nil
	}
	if f != nil && f.id != id {
		slog.Info(
			"flow re-keying: instance changed",
			"client", src,
			"old", hex.EncodeToString(f.id[:]),
			"new", hex.EncodeToString(id[:]),
		)
		_ = f.up.Close()
		delete(w.flows, src)
		f = nil
	}
	if f == nil {
		addr, ok := w.res.Resolve(id)
		if !ok {
			slog.Info("drop: unknown instance", "client", src, "id", hex.EncodeToString(id[:]))
			return
		}
		up, err := net.DialUDP("udp", nil, net.UDPAddrFromAddrPort(addr))
		if err != nil {
			slog.Warn("dial backend failed", "backend", addr, "err", err)
			return
		}
		f = &flow{up: up, client: src, id: id}
		w.flows[src] = f
		w.returns.Add(1)
		go w.returnPath(f)
		slog.Info("flow opened", "client", src, "id", hex.EncodeToString(id[:]), "backend", addr)
	}
	f.lastSeen.Store(time.Now().UnixNano())
	_, _ = f.up.Write(payload)
}

func (w *worker) returnPath(f *flow) {
	defer w.returns.Done()
	buf := make([]byte, bufSize)
	for {
		n, err := f.up.Read(buf)
		if err != nil {
			f.dead.Store(true)
			return
		}
		_, _ = w.sock.WriteToUDPAddrPort(buf[:n], f.client)
	}
}

func (w *worker) sweep() {
	cutoff := time.Now().Add(-w.idle).UnixNano()
	for k, f := range w.flows {
		if f.dead.Load() || f.lastSeen.Load() < cutoff {
			delete(w.flows, k)
			_ = f.up.Close()
			slog.Info("flow evicted", "client", k)
		}
	}
}

func (w *worker) closeAll() {
	for _, f := range w.flows {
		_ = f.up.Close()
	}
}

func listenReusePort(ctx context.Context, addr string) (*net.UDPConn, error) {
	lc := net.ListenConfig{
		Control: func(_, _ string, c syscall.RawConn) error {
			var serr error
			if err := c.Control(func(fd uintptr) {
				serr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)
			}); err != nil {
				return err
			}
			return serr
		},
	}
	pc, err := lc.ListenPacket(ctx, "udp", addr)
	if err != nil {
		return nil, err
	}
	return pc.(*net.UDPConn), nil
}
