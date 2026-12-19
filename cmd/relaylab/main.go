package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/pion/logging"
	"github.com/pion/turn/v4"
	"relaylab/internal/guard"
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
	user := flag.String("user", os.Getenv("TURN_USER"), "TURN username (or TURN_USER env)")
	pass := flag.String("password", os.Getenv("TURN_PASSWORD"), "TURN password (or TURN_PASSWORD env)")
	rate := flag.Int("rate", envIntOr("TURN_RATE", 5), "Global client->server UDP datagrams/sec (1..20)")
	maxDatagrams := flag.Int("max-datagrams", 1000, "Total UDP datagram budget (<=1000)")
	cleanupReserve := flag.Int("cleanup-reserve", 100, "Reserved datagrams for cleanup")
	dryRun := flag.Bool("dry-run", false, "Validate config and resolve target without sending packets")
	allowLoopback := flag.Bool("allow-loopback", false, "Allow 127.0.0.1 target (local non-docker tests only)")
	flag.Parse()

	if *user == "" || *pass == "" {
		fmt.Fprintln(os.Stderr, "error: TURN_USER and TURN_PASSWORD (or --user/--password) are required")
		os.Exit(2)
	}

	host, portStr, err := net.SplitHostPort(*server)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: invalid --server %q: %v\n", *server, err)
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
	fmt.Printf("Target resolved: %s (realm=%s, rate=%d/s, budget=%d, reserve=%d)\n",
		resolvedTarget, *realm, *rate, *maxDatagrams, *cleanupReserve)

	if *dryRun {
		fmt.Println("Dry-run OK: zero packets sent.")
		return
	}

	sockA, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: listen A: %v\n", err)
		os.Exit(1)
	}
	defer sockA.Close()

	sockB, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: listen B: %v\n", err)
		os.Exit(1)
	}
	defer sockB.Close()

	fmt.Printf("Sockets opened: A=%s, B=%s\n", sockA.LocalAddr(), sockB.LocalAddr())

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
		fmt.Fprintf(os.Stderr, "error: NewClient A: %v\n", err)
		os.Exit(1)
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
		fmt.Fprintf(os.Stderr, "error: NewClient B: %v\n", err)
		os.Exit(1)
	}
	defer clientB.Close()

	if err := clientA.Listen(); err != nil {
		fmt.Fprintf(os.Stderr, "error: Listen A: %v\n", err)
		os.Exit(1)
	}
	if err := clientB.Listen(); err != nil {
		fmt.Fprintf(os.Stderr, "error: Listen B: %v\n", err)
		os.Exit(1)
	}

	mappedA, err := clientA.SendBindingRequest()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: STUN Binding A: %v\n", err)
		os.Exit(1)
	}
	mappedB, err := clientB.SendBindingRequest()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: STUN Binding B: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("STUN Binding OK: mapped_A=%s, mapped_B=%s\n", mappedA, mappedB)

	relayA, err := clientA.Allocate()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: Allocate A: %v\n", err)
		os.Exit(1)
	}
	relayB, err := clientB.Allocate()
	if err != nil {
		_ = relayA.Close()
		fmt.Fprintf(os.Stderr, "error: Allocate B: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("TURN Allocate OK: relay_A=%s, relay_B=%s\n", relayA.LocalAddr(), relayB.LocalAddr())

	if relayA.LocalAddr().String() == relayB.LocalAddr().String() {
		fmt.Fprintln(os.Stderr, "error: relay_A and relay_B are identical")
		os.Exit(1)
	}

	g.EnterCleanup()
	_ = relayA.Close()
	_ = relayB.Close()

	ops, cleanup, total := g.Stats()
	fmt.Printf("v0.1 smoke OK: datagrams ops=%d, cleanup=%d, total=%d\n", ops, cleanup, total)
}
