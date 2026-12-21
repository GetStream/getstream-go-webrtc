package quicmedia

import (
	"bytes"
	"encoding/hex"
	"testing"
	"time"
)

func FuzzParseFlowDatagram(f *testing.F) {
	f.Add([]byte{0x00, 0x80})
	f.Add([]byte{0x02, 0x10, 0x01, 0x00})
	f.Add([]byte{})
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		flow, pkt, err := ParseFlowDatagram(data)
		if err != nil {
			return
		}
		if len(pkt) == 0 {
			t.Fatalf("ParseFlowDatagram returned empty payload without error for %x", data)
		}
		reencoded := AppendFlowDatagram(nil, flow, pkt)
		flow2, pkt2, err := ParseFlowDatagram(reencoded)
		if err != nil {
			t.Fatalf("re-encoded flow datagram failed to parse: %v", err)
		}
		if flow2 != flow || !bytes.Equal(pkt2, pkt) {
			t.Fatalf("round-trip mismatch: got (%d, %x), want (%d, %x)", flow2, pkt2, flow, pkt)
		}
	})
}

func FuzzParseStatsReport(f *testing.F) {
	for _, h := range []string{
		"1001010101538828013c0203",
		"1201010101538828013c0203010340f003",
		"110100",
		"200100",
		"140100",
		"120100",
	} {
		b, _ := hex.DecodeString(h)
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r1, err1 := ParseStatsReport(data)
		var scratch [MaxStatsTracks]TrackRxStats
		r2, err2 := ParseStatsReportInto(data, scratch[:0])
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("ParseStatsReport (%v) != ParseStatsReportInto (%v)", err1, err2)
		}
		if err1 != nil {
			return
		}
		if len(data) > MaxStatsFrame {
			t.Fatalf("accepted oversized frame: %d bytes", len(data))
		}
		if r1.Seq == 0 || len(r1.Tracks) > MaxStatsTracks || r1.Seq != r2.Seq || len(r1.Tracks) != len(r2.Tracks) {
			t.Fatalf("invalid parsed report invariant: r1=%+v r2=%+v", r1, r2)
		}
		seen := make(map[uint32]bool, len(r1.Tracks))
		for i, tr := range r1.Tracks {
			if seen[tr.TrackID] {
				t.Fatalf("duplicate track ID %d accepted", tr.TrackID)
			}
			seen[tr.TrackID] = true
			if tr.ConcealedMs > tr.PlayedMs {
				t.Fatalf("concealed %d > played %d", tr.ConcealedMs, tr.PlayedMs)
			}
			if r2.Tracks[i] != tr {
				t.Fatalf("track[%d] mismatch between ParseStatsReport and ParseStatsReportInto", i)
			}
		}
		enc, err := AppendStatsReport(nil, r1)
		if err != nil {
			t.Fatalf("valid parsed report failed to re-encode: %v", err)
		}
		r3, err := ParseStatsReport(enc)
		if err != nil {
			t.Fatalf("re-encoded report failed to parse: %v", err)
		}
		if r3.Seq != r1.Seq || r3.Final != r1.Final || r3.MaxGlitchMs != r1.MaxGlitchMs || r3.UplinkDrops != r1.UplinkDrops || len(r3.Tracks) != len(r1.Tracks) {
			t.Fatalf("round-trip mismatch: got %+v want %+v", r3, r1)
		}
	})
}

func FuzzRTPAndRED(f *testing.F) {
	f.Add([]byte{0x80, REDPayloadType, 0, 1, 0, 0, 0, 1, 0, 0, 0, 1, DefaultPayloadType, 0xaa}, uint8(DefaultPayloadType))
	f.Add([]byte{0x80, DefaultPayloadType, 0, 1, 0, 0, 0, 1, 0, 0, 0, 1, 0xaa, 0xbb}, uint8(DefaultPayloadType))
	f.Add([]byte{0x80, 200, 0, 1, 0, 0, 0, 1}, uint8(DefaultPayloadType))
	f.Add([]byte{}, uint8(0))
	f.Fuzz(func(t *testing.T, data []byte, pt uint8) {
		_ = IsRTCP(data)
		if p, ok := RTPPayload(data); ok {
			if len(p) == 0 || len(data) <= MinRTP {
				t.Fatalf("invalid RTPPayload result len(p)=%d len(data)=%d", len(p), len(data))
			}
		}
		_ = REDPrimaryPayload(data)
		if pkts := SplitRED(data, pt); pkts != nil {
			for i, p := range pkts {
				if len(p) <= MinRTP {
					t.Fatalf("SplitRED[%d] too short: %d", i, len(p))
				}
			}
		}
		_, _ = ParseCompound(data)
	})
}

func FuzzStatsGate(f *testing.F) {
	f.Add([]byte{1, 0, 0, 1, 0, 0, 1, 0, 0, 1, 0, 0, 1, 0, 0, 1, 1, 0, 1, 1, 0})
	f.Add([]byte{0, 1, 200, 2, 0, 250, 5, 1, 250, 1, 1, 250})
	f.Fuzz(func(t *testing.T, ops []byte) {
		start := time.Unix(1000, 0)
		now := start
		g := newStatsGate(start)

		var lastAcceptedSeq uint64
		var seq uint64
		var nonFinalAccepted int
		var finalBypassed int

		for i := 0; i+2 < len(ops) && i < 3*64; i += 3 {
			delta := int(ops[i]%5) - 1 // allows -1 (stale), 0 (dup), 1..3 (forward)
			if delta < 0 && seq > 0 {
				seq--
			} else if delta > 0 {
				seq += uint64(delta)
			}
			final := ops[i+1]&1 != 0
			now = now.Add(time.Duration(ops[i+2]) * 10 * time.Millisecond)

			prevTokens := g.tokens
			prevFinalSeen := g.finalSeen
			if !g.allow(seq, final, now) {
				continue
			}
			if seq <= lastAcceptedSeq {
				t.Fatalf("accepted non-monotonic seq %d after %d", seq, lastAcceptedSeq)
			}
			lastAcceptedSeq = seq
			if final {
				if !prevFinalSeen && prevTokens == 0 && g.tokens == 0 {
					finalBypassed++
					if finalBypassed > 1 {
						t.Fatalf("FINAL bypassed empty bucket %d times", finalBypassed)
					}
				}
			} else {
				nonFinalAccepted++
			}
			elapsed := now.Sub(start)
			maxAllowed := statsBurst + int(elapsed/statsRefillInterval)
			if nonFinalAccepted > maxAllowed {
				t.Fatalf("accepted %d non-final reports in %v (max %d)", nonFinalAccepted, elapsed, maxAllowed)
			}
		}
	})
}
