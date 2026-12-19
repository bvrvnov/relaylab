package payload

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	MarkerPing byte = 0x01
	MarkerPong byte = 0x02
	HeaderSize      = 5 // 2 bytes cycle + 2 bytes seq + 1 byte marker
)

var (
	ErrPayloadTooShort  = errors.New("payload shorter than header")
	ErrPayloadTooLarge  = errors.New("payload exceeds 512 bytes limit")
	ErrMismatch         = errors.New("echo payload mismatch")
	ErrInvalidMarker    = errors.New("invalid payload marker")
	ErrUnexpectedSeq    = errors.New("unexpected sequence id")
	ErrUnexpectedCycle  = errors.New("unexpected cycle id")
)

type Packet struct {
	CycleID uint16
	SeqID   uint16
	Marker  byte
	Data    []byte
}

func Generate(cycleID, seqID uint16, length int) ([]byte, error) {
	if length < HeaderSize+16 {
		length = HeaderSize + 16
	}
	if length > 512 {
		return nil, ErrPayloadTooLarge
	}
	buf := make([]byte, length)
	binary.BigEndian.PutUint16(buf[0:2], cycleID)
	binary.BigEndian.PutUint16(buf[2:4], seqID)
	buf[4] = MarkerPing

	if _, err := rand.Read(buf[HeaderSize:]); err != nil {
		return nil, fmt.Errorf("crypto/rand error: %w", err)
	}
	return buf, nil
}

func MakeEcho(req []byte) ([]byte, error) {
	if len(req) < HeaderSize {
		return nil, ErrPayloadTooShort
	}
	if req[4] != MarkerPing {
		return nil, fmt.Errorf("%w: expected ping marker 0x01, got 0x%02x", ErrInvalidMarker, req[4])
	}
	resp := make([]byte, len(req))
	copy(resp, req)
	resp[4] = MarkerPong
	return resp, nil
}

func VerifyEcho(sent, received []byte, expectedCycle, expectedSeq uint16) error {
	if len(received) != len(sent) {
		return fmt.Errorf("%w: length %d != expected %d", ErrMismatch, len(received), len(sent))
	}
	if len(received) < HeaderSize {
		return ErrPayloadTooShort
	}
	cID := binary.BigEndian.Uint16(received[0:2])
	if cID != expectedCycle {
		return fmt.Errorf("%w: got %d, expected %d", ErrUnexpectedCycle, cID, expectedCycle)
	}
	sID := binary.BigEndian.Uint16(received[2:4])
	if sID != expectedSeq {
		return fmt.Errorf("%w: got %d, expected %d", ErrUnexpectedSeq, sID, expectedSeq)
	}
	if received[4] != MarkerPong {
		return fmt.Errorf("%w: expected pong marker 0x02, got 0x%02x", ErrInvalidMarker, received[4])
	}
	// Byte-to-byte verification of body
	if !bytes.Equal(sent[HeaderSize:], received[HeaderSize:]) {
		return fmt.Errorf("%w: random body corrupted", ErrMismatch)
	}
	return nil
}
