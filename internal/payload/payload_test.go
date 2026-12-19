package payload

import (
	"errors"
	"testing"
)

func TestPayloadEchoSuccess(t *testing.T) {
	sent, err := Generate(1, 10, 128)
	if err != nil {
		t.Fatalf("generate failed: %v", err)
	}

	echo, err := MakeEcho(sent)
	if err != nil {
		t.Fatalf("make echo failed: %v", err)
	}

	if err := VerifyEcho(sent, echo, 1, 10); err != nil {
		t.Fatalf("verify echo failed: %v", err)
	}
}

func TestPayloadNegativeCorruptedBody(t *testing.T) {
	sent, _ := Generate(1, 1, 64)
	echo, _ := MakeEcho(sent)
	echo[len(echo)-1] ^= 0xFF // Corrupt last byte

	err := VerifyEcho(sent, echo, 1, 1)
	if !errors.Is(err, ErrMismatch) {
		t.Fatalf("expected ErrMismatch, got %v", err)
	}
}

func TestPayloadNegativeWrongSeqOrCycle(t *testing.T) {
	sent, _ := Generate(1, 5, 64)
	echo, _ := MakeEcho(sent)

	if err := VerifyEcho(sent, echo, 2, 5); !errors.Is(err, ErrUnexpectedCycle) {
		t.Fatalf("expected ErrUnexpectedCycle, got %v", err)
	}
	if err := VerifyEcho(sent, echo, 1, 6); !errors.Is(err, ErrUnexpectedSeq) {
		t.Fatalf("expected ErrUnexpectedSeq, got %v", err)
	}
}

func TestPayloadNegativeNotEchoedTwice(t *testing.T) {
	sent, _ := Generate(1, 1, 64)
	echo, _ := MakeEcho(sent)
	// B attempts to echo already responded pong:
	_, err := MakeEcho(echo)
	if !errors.Is(err, ErrInvalidMarker) {
		t.Fatalf("expected ErrInvalidMarker when echoing a pong packet, got %v", err)
	}
}
