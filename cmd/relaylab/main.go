package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/pion/logging"
	"github.com/pion/turn/v4"
	"relaylab/internal/guard"
	"relaylab/internal/payload"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func main() {
	server := flag.String("server", envOr("TURN_SERVER", "coturn:3478"), "Local TURN server host:port")
	realm := flag.String("realm", envOr("TURN_REALM", "relaylab.local"), "TURN realm")
	user := flag.String("user", os.Getenv("TURN_USER"), "TURN username")
	pass := flag.String("password", os.Getenv("TURN_PASSWORD"), "TURN password")
	rate := flag.Int("rate", envIntOr("TURN_RATE", 5), "Global datagrams/sec (1..20)")
	maxDatagrams := flag.Int("max-datagrams", 1000, "Total UDP datagram budget (<=1000)")
	cleanupReserve := flag.Int("cleanup-reserve", 100, "Reserved datagrams for cleanup")
	echoCount := flag.Int("echo-count", 5, "Echo iterations in cycle (>=5)")
	payloadLen := flag.Int("payload-len", 128, "Random payload body length (64..512)")
	dryRun := flag.Bool("dry-run", false, "Validate config without sending packets")
	allowLoopback := flag.Bool("allow-loopback", false, "Allow 127.0.0.1 target")
	flag.Parse()

	if *user == "" || *pass == "" {
		fmt.Fprintln(os.Stderr, "error: TURN_USER and TURN_PASSWORD are required")
		os.Exit(2)
	}

	host, portStr, err := net.SplitHostPort(*server)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: invalid server %q: %v\n", *server, err)
		os.Exit(2)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		fmt.Fprintf(os.Stderr, "error: invalid port %q\n", portStr)
		os.Exit(2)
	}

	ips, err := net.LookupIP(host)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: cannot resolve %q: %v\n", host, err)
		os.Exit(2)
	}
	var targetIP net.IP
	for _, ip := range ips {
		if ip4 := ip.To4(); ip4 != nil {
			targetIP = ip4
			break
		}
	}
	if targetIP == nil {
		fmt.Fprintf(os.Stderr, "error: no IPv4 address resolved for %q\n", host)
		os.Exit(2)
	}

	g, err := guard.NewGlobalGuard(guard.Config{
		AllowedIP:      targetIP,
		AllowedPort:    port,
		RatePerSec:     *rate,
		MaxDatagrams:   *maxDatagrams,
		CleanupReserve: *cleanupReserve,
		MaxDatagramLen: 1200,
		AllowLoopback:  *allowLoopback,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: guard config rejected: %v\n", err)
		os.Exit(2)
	}

	resolvedTarget := fmt.Sprintf("%s:%d", targetIP.String(), port)
	fmt.Printf("Target resolved: %s (realm=%s, rate=%d/s, budget=%d)\n", resolvedTarget, *realm, *rate, *maxDatagrams)
	if *dryRun {
		fmt.Println("Dry-run OK: zero packets sent.")
		return
	}

	sockA, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		panic(err)
	}
	defer sockA.Close()

	sockB, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		panic(err)
	}
	defer sockB.Close()

	lf := logging.NewDefaultLoggerFactory()
	clientA, err := turn.NewClient(&turn.ClientConfig{
		STUNServerAddr: resolvedTarget,
		TURNServerAddr: resolvedTarget,
		Username:       *user,
		Password:       *pass,
		Realm:          *realm,
		RTO:            500 * time.Millisecond,
		Conn:           guard.WrapPacketConn(sockA, g),
		LoggerFactory:  lf,
	})
	if err != nil {
		panic(err)
	}
	defer clientA.Close()

	clientB, err := turn.NewClient(&turn.ClientConfig{
		STUNServerAddr: resolvedTarget,
		TURNServerAddr: resolvedTarget,
		Username:       *user,
		Password:       *pass,
		Realm:          *realm,
		RTO:            500 * time.Millisecond,
		Conn:           guard.WrapPacketConn(sockB, g),
		LoggerFactory:  lf,
	})
	if err != nil {
		panic(err)
	}
	defer clientB.Close()

	if err := clientA.Listen(); err != nil {
		panic(err)
	}
	if err := clientB.Listen(); err != nil {
		panic(err)
	}

	relayConnA, err := clientA.Allocate()
	if err != nil {
		panic(err)
	}
	defer relayConnA.Close()

	relayConnB, err := clientB.Allocate()
	if err != nil {
		panic(err)
	}
	defer relayConnB.Close()

	addrRelayA := relayConnA.LocalAddr()
	addrRelayB := relayConnB.LocalAddr()
	fmt.Printf("Allocations OK: relay_A=%s, relay_B=%s\n", addrRelayA, addrRelayB)

	// Step 4: CreatePermission for each other's relay address
	if err := clientA.CreatePermission(addrRelayB); err != nil {
		panic(fmt.Errorf("CreatePermission A->B: %w", err))
	}
	if err := clientB.CreatePermission(addrRelayA); err != nil {
		panic(fmt.Errorf("CreatePermission B->A: %w", err))
	}
	fmt.Println("Permissions OK: cross-peer permissions established")

	// Goroutine for B: auto-echo worker
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bEchoErrors := make(chan error, *echoCount)
	go func() {
		buf := make([]byte, 1500)
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			_ = relayConnB.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			n, from, err := relayConnB.ReadFrom(buf)
			if err != nil {
				continue
			}
			resp, err := payload.MakeEcho(buf[:n])
			if err != nil {
				bEchoErrors <- fmt.Errorf("B MakeEcho: %w", err)
				return
			}
			if _, err := relayConnB.WriteTo(resp, from); err != nil {
				bEchoErrors <- fmt.Errorf("B WriteTo: %w", err)
				return
			}
		}
	}()

	// Client A: send random payloads and verify byte-to-byte echo
	verifiedCount := 0
	readBuf := make([]byte, 1500)
	for seq := 1; seq <= *echoCount; seq++ {
		p, err := payload.Generate(1, uint16(seq), *payloadLen)
		if err != nil {
			panic(err)
		}

		t0 := time.Now()
		if _, err := relayConnA.WriteTo(p, addrRelayB); err != nil {
			panic(fmt.Errorf("A WriteTo: %w", err))
		}

		_ = relayConnA.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, from, err := relayConnA.ReadFrom(readBuf)
		if err != nil {
			panic(fmt.Errorf("A ReadFrom timeout on seq %d: %w", seq, err))
		}
		rtt := time.Since(t0)

		if from.String() != addrRelayB.String() {
			panic(fmt.Errorf("A received echo from unexpected peer %s, expected %s", from, addrRelayB))
		}

		if err := payload.VerifyEcho(p, readBuf[:n], 1, uint16(seq)); err != nil {
			panic(fmt.Errorf("A VerifyEcho seq %d: %w", seq, err))
		}
		verifiedCount++
		fmt.Printf("Echo #%d verified byte-to-byte (len=%d, rtt=%v)\n", seq, n, rtt)
	}

	g.EnterCleanup()
	_ = relayConnA.Close()
	_ = relayConnB.Close()

	ops, cleanup, total := g.Stats()
	fmt.Printf("v0.2 OK: %d/%d echo verified, datagrams ops=%d, cleanup=%d, total=%d\n",
		verifiedCount, *echoCount, ops, cleanup, total)
}
