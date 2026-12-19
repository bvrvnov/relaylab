package guard

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrTargetForbidden = errors.New("target address is not in isolated allowlist")
	ErrDatagramTooBig  = errors.New("udp datagram exceeds 1200 bytes limit")
	ErrBudgetExhausted = errors.New("udp datagram budget exhausted")
	ErrStopped         = errors.New("operations stopped by deadline or signal")
)

type Config struct {
	AllowedIP      net.IP
	AllowedPort    int
	RatePerSec     int
	MaxDatagrams   int
	CleanupReserve int
	MaxDatagramLen int
	AllowLoopback  bool
}

type GlobalGuard struct {
	cfg            Config
	mu             sync.Mutex
	nextSendAt     time.Time
	sentOps        int64
	sentCleanup    int64
	cleanupMode    atomic.Bool
	stopped        atomic.Bool
}

func IsPrivateOrAllowedIP(ip net.IP, allowLoopback bool) bool {
	ip4 := ip.To4()
	if ip4 == nil {
		return false
	}
	if ip4.IsMulticast() || ip4.IsUnspecified() || ip4.Equal(net.IPv4bcast) {
		return false
	}
	if ip4.IsLoopback() {
		return allowLoopback
	}
	return ip4.IsPrivate()
}

func NewGlobalGuard(cfg Config) (*GlobalGuard, error) {
	if cfg.RatePerSec <= 0 || cfg.RatePerSec > 20 {
		return nil, fmt.Errorf("rate must be in 1..20, got %d", cfg.RatePerSec)
	}
	if cfg.MaxDatagrams <= 0 || cfg.MaxDatagrams > 1000 {
		return nil, fmt.Errorf("max-datagrams must be in 1..1000, got %d", cfg.MaxDatagrams)
	}
	if cfg.CleanupReserve < 0 || cfg.CleanupReserve >= cfg.MaxDatagrams {
		return nil, fmt.Errorf("invalid cleanup-reserve %d", cfg.CleanupReserve)
	}
	if cfg.MaxDatagramLen <= 0 || cfg.MaxDatagramLen > 1200 {
		cfg.MaxDatagramLen = 1200
	}
	if !IsPrivateOrAllowedIP(cfg.AllowedIP, cfg.AllowLoopback) {
		return nil, fmt.Errorf("%w: %v", ErrTargetForbidden, cfg.AllowedIP)
	}
	return &GlobalGuard{cfg: cfg}, nil
}

func (g *GlobalGuard) EnterCleanup() {
	g.cleanupMode.Store(true)
}

func (g *GlobalGuard) Stop() {
	g.stopped.Store(true)
}

func (g *GlobalGuard) IsStopped() bool {
	return g.stopped.Load()
}

func (g *GlobalGuard) Stats() (ops int64, cleanup int64, total int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sentOps, g.sentCleanup, g.sentOps + g.sentCleanup
}

func (g *GlobalGuard) CheckAndReserve(addr net.Addr, size int) error {
	if size > g.cfg.MaxDatagramLen {
		return fmt.Errorf("%w: %d bytes", ErrDatagramTooBig, size)
	}
	udpAddr, ok := addr.(*net.UDPAddr)
	if !ok || udpAddr.IP == nil {
		return fmt.Errorf("%w: non-udp target %v", ErrTargetForbidden, addr)
	}
	ip4 := udpAddr.IP.To4()
	if ip4 == nil || !ip4.Equal(g.cfg.AllowedIP.To4()) || udpAddr.Port != g.cfg.AllowedPort {
		return fmt.Errorf("%w: %s", ErrTargetForbidden, udpAddr.String())
	}

	g.mu.Lock()
	isCleanup := g.cleanupMode.Load()
	if !isCleanup && g.stopped.Load() {
		g.mu.Unlock()
		return ErrStopped
	}

	opsLimit := int64(g.cfg.MaxDatagrams - g.cfg.CleanupReserve)
	total := g.sentOps + g.sentCleanup
	if !isCleanup {
		if g.sentOps >= opsLimit || total >= int64(g.cfg.MaxDatagrams) {
			g.mu.Unlock()
			return ErrBudgetExhausted
		}
		g.sentOps++
	} else {
		if total >= int64(g.cfg.MaxDatagrams) {
			g.mu.Unlock()
			return ErrBudgetExhausted
		}
		g.sentCleanup++
	}

	interval := time.Second / time.Duration(g.cfg.RatePerSec)
	now := time.Now()
	// No burst catch-up: if nextSendAt is in the past, start from now
	if g.nextSendAt.Before(now) {
		g.nextSendAt = now
	}
	wait := time.Until(g.nextSendAt)
	g.nextSendAt = g.nextSendAt.Add(interval)
	g.mu.Unlock()

	if wait > 0 {
		time.Sleep(wait)
	}
	return nil
}

type GuardedPacketConn struct {
	net.PacketConn
	guard *GlobalGuard
}

func WrapPacketConn(conn net.PacketConn, g *GlobalGuard) *GuardedPacketConn {
	return &GuardedPacketConn{PacketConn: conn, guard: g}
}

func (c *GuardedPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if err := c.guard.CheckAndReserve(addr, len(p)); err != nil {
		return 0, err
	}
	return c.PacketConn.WriteTo(p, addr)
}
