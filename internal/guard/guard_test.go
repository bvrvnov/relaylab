package guard

import (
	"errors"
	"net"
	"testing"
)

func TestRejectsPublicAndMulticastTargets(t *testing.T) {
	_, err := NewGlobalGuard(Config{
		AllowedIP:      net.ParseIP("8.8.8.8"),
		AllowedPort:    3478,
		RatePerSec:     5,
		MaxDatagrams:   100,
		CleanupReserve: 10,
	})
	if !errors.Is(err, ErrTargetForbidden) {
		t.Fatalf("expected ErrTargetForbidden for public IP, got %v", err)
	}

	g, err := NewGlobalGuard(Config{
		AllowedIP:      net.ParseIP("172.19.0.2"),
		AllowedPort:    3478,
		RatePerSec:     20,
		MaxDatagrams:   10,
		CleanupReserve: 4,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	err = g.CheckAndReserve(&net.UDPAddr{IP: net.ParseIP("224.0.0.1"), Port: 3478}, 64)
	if !errors.Is(err, ErrTargetForbidden) {
		t.Fatalf("expected ErrTargetForbidden for multicast, got %v", err)
	}
}

func TestBudgetAndCleanupReserve(t *testing.T) {
	g, err := NewGlobalGuard(Config{
		AllowedIP:      net.ParseIP("172.19.0.2"),
		AllowedPort:    3478,
		RatePerSec:     20,
		MaxDatagrams:   5,
		CleanupReserve: 2,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	target := &net.UDPAddr{IP: net.ParseIP("172.19.0.2"), Port: 3478}

	for i := 0; i < 3; i++ {
		if err := g.CheckAndReserve(target, 100); err != nil {
			t.Fatalf("op %d failed: %v", i, err)
		}
	}
	if err := g.CheckAndReserve(target, 100); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatalf("expected ops budget exhausted, got %v", err)
	}

	g.EnterCleanup()
	for i := 0; i < 2; i++ {
		if err := g.CheckAndReserve(target, 100); err != nil {
			t.Fatalf("cleanup %d failed: %v", i, err)
		}
	}
	if err := g.CheckAndReserve(target, 100); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatalf("expected total budget exhausted, got %v", err)
	}
}

func TestRejectsOversizedDatagram(t *testing.T) {
	g, _ := NewGlobalGuard(Config{
		AllowedIP:      net.ParseIP("172.19.0.2"),
		AllowedPort:    3478,
		RatePerSec:     20,
		MaxDatagrams:   10,
		CleanupReserve: 2,
	})
	target := &net.UDPAddr{IP: net.ParseIP("172.19.0.2"), Port: 3478}
	err := g.CheckAndReserve(target, 1201)
	if !errors.Is(err, ErrDatagramTooBig) {
		t.Fatalf("expected ErrDatagramTooBig, got %v", err)
	}
}
