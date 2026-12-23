package quicmedia

import "testing"

func TestRTPSeqDedup(t *testing.T) {
	var d RTPSeqDedup
	if !d.Allow(10) {
		t.Fatal("first packet must be allowed")
	}
	if d.Allow(10) {
		t.Fatal("duplicate packet must be dropped")
	}
	if !d.Allow(15) {
		t.Fatal("forward packet must be allowed")
	}
	if !d.Allow(12) {
		t.Fatal("in-window out-of-order packet must be allowed")
	}
	if d.Allow(12) {
		t.Fatal("duplicate out-of-order packet must be dropped")
	}
	// Advance past 64-packet window and verify boundary + stale drop.
	if !d.Allow(79) {
		t.Fatal("far-forward packet must be allowed")
	}
	if !d.Allow(16) {
		t.Fatal("unseen ago=63 packet must be allowed (boundary)")
	}
	if d.Allow(16) {
		t.Fatal("duplicate ago=63 packet must be dropped")
	}
	if d.Allow(14) {
		t.Fatal("ago=65 stale packet must be dropped")
	}
	// Large jump (> 3000) resets window cleanly.
	if !d.Allow(5000) {
		t.Fatal("restart jump must reset window")
	}
	if d.Allow(5000) {
		t.Fatal("duplicate after restart jump must be dropped")
	}
	// uint16 wraparound: 65534 -> 1.
	d.Reset()
	if !d.Allow(65534) || !d.Allow(65535) || !d.Allow(0) || !d.Allow(1) {
		t.Fatal("wraparound sequence must be allowed")
	}
	if d.Allow(65535) || d.Allow(0) {
		t.Fatal("wraparound duplicates must be dropped")
	}
}
