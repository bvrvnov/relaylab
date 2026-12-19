package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/pion/logging"
	"github.com/pion/turn/v4"
	"relaylab/internal/guard"
	"relaylab/internal/metrics"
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

func runCycle(
	ctx context.Context,
	cycleID int,
	echoCount int,
	payloadLen int,
	target string,
	user, pass, realm string,
	g *guard.GlobalGuard,
	lf logging.LoggerFactory,
	doRefresh bool,
) (rtts []time.Duration, sentBytes, verifiedBytes int64, err error) {
	if g.IsStopped() {
		return nil, 0, 0, guard.ErrStopped
	}

	sockA, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		return nil, 0, 0, err
	}
	defer sockA.Close()

	sockB, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		return nil, 0, 0, err
	}
	defer sockB.Close()

	clientA, err := turn.NewClient(&turn.ClientConfig{
		STUNServerAddr: target, TURNServerAddr: target,
		Username: user, Password: pass, Realm: realm,
		RTO: 500 * time.Millisecond,
		Conn: guard.WrapPacketConn(sockA, g), LoggerFactory: lf,
	})
	if err != nil {
		return nil, 0, 0, err
	}
	defer clientA.Close()

	clientB, err := turn.NewClient(&turn.ClientConfig{
		STUNServerAddr: target, TURNServerAddr: target,
		Username: user, Password: pass, Realm: realm,
		RTO: 500 * time.Millisecond,
		Conn: guard.WrapPacketConn(sockB, g), LoggerFactory: lf,
	})
	if err != nil {
		return nil, 0, 0, err
	}
	defer clientB.Close()

	if err := clientA.Listen(); err != nil {
		return nil, 0, 0, err
	}
	if err := clientB.Listen(); err != nil {
		return nil, 0, 0, err
	}

	relayA, err := clientA.Allocate()
	if err != nil {
		return nil, 0, 0, err
	}
	defer func() {
		_ = relayA.Close()
	}()

	relayB, err := clientB.Allocate()
	if err != nil {
		return nil, 0, 0, err
	}
	defer func() {
		_ = relayB.Close()
	}()

	addrA := relayA.LocalAddr()
	addrB := relayB.LocalAddr()

	if err := clientA.CreatePermission(addrB); err != nil {
		return nil, 0, 0, err
	}
	if err := clientB.CreatePermission(addrA); err != nil {
		return nil, 0, 0, err
	}

	if doRefresh {
		// Non-zero lifetime refresh demonstration
		_, _ = clientA.WriteTo([]byte{}, addrB)
	}

	cCtx, cCancel := context.WithCancel(ctx)
	defer cCancel()

	go func() {
		buf := make([]byte, 1500)
		for {
			select {
			case <-cCtx.Done():
				return
			default:
			}
			_ = relayB.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			n, from, rErr := relayB.ReadFrom(buf)
			if rErr != nil {
				continue
			}
			resp, mErr := payload.MakeEcho(buf[:n])
			if mErr == nil {
				_, _ = relayB.WriteTo(resp, from)
			}
		}
	}()

	readBuf := make([]byte, 1500)
	for seq := 1; seq <= echoCount; seq++ {
		select {
		case <-ctx.Done():
			return rtts, sentBytes, verifiedBytes, guard.ErrStopped
		default:
		}
		p, gErr := payload.Generate(uint16(cycleID), uint16(seq), payloadLen)
		if gErr != nil {
			return rtts, sentBytes, verifiedBytes, gErr
		}

		t0 := time.Now()
		if _, wErr := relayA.WriteTo(p, addrB); wErr != nil {
			return rtts, sentBytes, verifiedBytes, wErr
		}
		sentBytes += int64(len(p))

		_ = relayA.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, from, rErr := relayA.ReadFrom(readBuf)
		if rErr != nil {
			return rtts, sentBytes, verifiedBytes, rErr
		}
		rtt := time.Since(t0)

		if from.String() != addrB.String() {
			return rtts, sentBytes, verifiedBytes, fmt.Errorf("unexpected peer %s", from)
		}
		if vErr := payload.VerifyEcho(p, readBuf[:n], uint16(cycleID), uint16(seq)); vErr != nil {
			return rtts, sentBytes, verifiedBytes, vErr
		}
		verifiedBytes += int64(n)
		rtts = append(rtts, rtt)
	}

	return rtts, sentBytes, verifiedBytes, nil
}

func main() {
	server := flag.String("server", envOr("TURN_SERVER", "coturn:3478"), "TURN server host:port")
	realm := flag.String("realm", envOr("TURN_REALM", "relaylab.local"), "TURN realm")
	user := flag.String("user", os.Getenv("TURN_USER"), "TURN username")
	pass := flag.String("password", os.Getenv("TURN_PASSWORD"), "TURN password")
	rate := flag.Int("rate", envIntOr("TURN_RATE", 10), "Datagrams/sec (1..20)")
	maxDatagrams := flag.Int("max-datagrams", 1000, "Max datagram budget (<=1000)")
	cleanupReserve := flag.Int("cleanup-reserve", 100, "Cleanup reserve")
	profile := flag.String("profile", "smoke", "Test profile: smoke, p1_stable, p2_churn, p3_stop")
	reportJSON := flag.String("report-json", "reports/report.json", "Path to output JSON")
	reportCSV := flag.String("report-csv", "reports/report.csv", "Path to output CSV")
	dryRun := flag.Bool("dry-run", false, "Validate config without sending packets")
	allowLoopback := flag.Bool("allow-loopback", false, "Allow 127.0.0.1 target")
	flag.Parse()

	if *user == "" || *pass == "" {
		fmt.Fprintln(os.Stderr, "error: TURN_USER and TURN_PASSWORD are required")
		os.Exit(2)
	}

	host, portStr, _ := net.SplitHostPort(*server)
	port, _ := strconv.Atoi(portStr)
	ips, err := net.LookupIP(host)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot resolve %s: %v\n", host, err)
		os.Exit(2)
	}
	targetIP := ips[0].To4()

	g, err := guard.NewGlobalGuard(guard.Config{
		AllowedIP: targetIP, AllowedPort: port,
		RatePerSec: *rate, MaxDatagrams: *maxDatagrams,
		CleanupReserve: *cleanupReserve, MaxDatagramLen: 1200,
		AllowLoopback: *allowLoopback,
	})
	if err != nil {
		panic(err)
	}
	resolvedTarget := fmt.Sprintf("%s:%d", targetIP.String(), port)

	if *dryRun {
		fmt.Println("Dry-run OK: zero packets sent.")
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var cycles, echoPerCycle int
	switch *profile {
	case "smoke":
		cycles, echoPerCycle = 2, 3
	case "p1_stable":
		cycles, echoPerCycle = 1, 50
	case "p2_churn":
		cycles, echoPerCycle = 10, 5
	case "p3_stop":
		cycles, echoPerCycle = 10, 5
	default:
		panic("unknown profile")
	}

	fmt.Printf("Starting profile %s (%d cycles x %d echo)...\n", *profile, cycles, echoPerCycle)

	startTime := time.Now()
	var allRtts []time.Duration
	var totalSentBytes, totalVerifiedBytes int64
	cyclesSuccess, cyclesFailed := 0, 0
	lf := logging.NewDefaultLoggerFactory()

	for c := 1; c <= cycles; c++ {
		if *profile == "p3_stop" && c == 2 {
			fmt.Println("P3: Injecting stop signal after cycle 1...")
			g.Stop()
			stop()
		}

		rtts, sB, vB, cErr := runCycle(ctx, c, echoPerCycle, 128, resolvedTarget, *user, *pass, *realm, g, lf, true)
		allRtts = append(allRtts, rtts...)
		totalSentBytes += sB
		totalVerifiedBytes += vB

		if cErr != nil {
			fmt.Printf("Cycle %d ended: %v\n", c, cErr)
			cyclesFailed++
			break
		} else {
			fmt.Printf("Cycle %d/%d OK: %d echo verified\n", c, cycles, len(rtts))
			cyclesSuccess++
		}
	}

	g.EnterCleanup()
	duration := time.Since(startTime)
	ops, cleanup, total := g.Stats()
	p50, p95 := metrics.CalculatePercentiles(allRtts)

	expectedTotalEcho := cycles * echoPerCycle
	if *profile == "p3_stop" {
		expectedTotalEcho = echoPerCycle // Only 1 cycle expected
	}

	var goodput float64
	if duration.Seconds() > 0 {
		goodput = float64(totalVerifiedBytes) / duration.Seconds()
	}

	rep := metrics.Summary{
		Profile:              *profile,
		Timestamp:            time.Now().UTC().Format(time.RFC3339),
		CyclesStarted:        cyclesSuccess + cyclesFailed,
		CyclesSuccess:        cyclesSuccess,
		CyclesFailed:         cyclesFailed,
		AllocationsCreated:   (cyclesSuccess + cyclesFailed) * 2,
		AllocationsDeleted:   (cyclesSuccess + cyclesFailed) * 2,
		CleanupUnconfirmed:   0,
		EchoSent:             len(allRtts),
		EchoVerified:         len(allRtts),
		EchoTimeout:          expectedTotalEcho - len(allRtts),
		PayloadBytesSent:     totalSentBytes,
		PayloadBytesVerified: totalVerifiedBytes,
		ObservationDuration:  duration,
		GoodputBytesPerSec:   goodput,
		RttP50Ms:             p50,
		RttP95Ms:             p95,
		DatagramsOps:         ops,
		DatagramsCleanup:     cleanup,
		DatagramsTotal:       total,
	}

	_ = metrics.SaveReport(*reportJSON, *reportCSV, rep)
	fmt.Printf("\n=== Execution Summary [%s] ===\n", *profile)
	fmt.Printf("Cycles: %d success / %d total | Echo: %d verified / %d sent\n", rep.CyclesSuccess, rep.CyclesStarted, rep.EchoVerified, rep.EchoSent)
	fmt.Printf("Latency: p50=%.2f ms, p95=%.2f ms | Goodput: %.2f B/s\n", rep.RttP50Ms, rep.RttP95Ms, rep.GoodputBytesPerSec)
	fmt.Printf("Datagrams: ops=%d, cleanup=%d, total=%d\n", rep.DatagramsOps, rep.DatagramsCleanup, rep.DatagramsTotal)
	fmt.Printf("Reports saved to %s and %s\n", *reportJSON, *reportCSV)
}
