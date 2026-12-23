package quicmedia

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/stretchr/testify/require"
)

func TestQST1GoldenVectors(t *testing.T) {
	base := StatsReport{
		Seq: 1,
		Tracks: []TrackRxStats{{
			TrackID:          1,
			SourceEpoch:      1,
			PlayedMs:         5000,
			ConcealedMs:      40,
			Underruns:        1,
			BufferMs:         60,
			PacketsLost:      2,
			PacketsRecovered: 3,
		}},
	}
	raw, err := AppendStatsReport(nil, base)
	require.NoError(t, err)
	require.Equal(t, "1001010101538828013c0203", hex.EncodeToString(raw))

	dgram := AppendFlowDatagram(nil, FlowStats, raw)
	require.Equal(t, "021001010101538828013c0203", hex.EncodeToString(dgram))

	parsed, err := ParseStatsReport(raw)
	require.NoError(t, err)
	require.Equal(t, base, parsed)

	ext := base
	ext.MaxGlitchMs = 240
	ext.UplinkDrops = 3
	rawExt, err := AppendStatsReport(nil, ext)
	require.NoError(t, err)
	require.Equal(t, "1201010101538828013c0203010340f003", hex.EncodeToString(rawExt))

	parsedExt, err := ParseStatsReport(rawExt)
	require.NoError(t, err)
	require.Equal(t, ext, parsedExt)

	// Unknown TLV extensions are skipped cleanly in O(1).
	withUnknown := append(append([]byte(nil), rawExt...), 0x02, 0x02, 0xaa, 0xbb)
	parsedUnknown, err := ParseStatsReport(withUnknown)
	require.NoError(t, err)
	require.Equal(t, ext, parsedUnknown)
}

func TestQST1RejectsMalformedAndDuplicateTracks(t *testing.T) {
	_, err := AppendStatsReport(nil, StatsReport{Seq: 0})
	require.Error(t, err)

	_, err = AppendStatsReport(nil, StatsReport{
		Seq:    1,
		Tracks: []TrackRxStats{{TrackID: 7}, {TrackID: 7}},
	})
	require.Error(t, err)

	cases := [][]byte{
		{},
		{0x20, 0x01, 0x00},             // wrong version
		{0x14, 0x01, 0x00},             // reserved bit set
		{0x10, 0x00, 0x00},             // seq = 0
		{0x10, 0x01, 17},               // track count > 16
		{0x12, 0x01, 0x00},             // HAS_EXT with empty tail
		{0x10, 0x01, 0x00, 0x99},       // trailing bytes without HAS_EXT
		{0x12, 0x01, 0x00, 0x01, 0x05}, // truncated extension
	}
	for _, tc := range cases {
		_, err := ParseStatsReport(tc)
		require.Error(t, err, "expected error for %x", tc)
	}
}

func TestSplitREDAndRTPPayloadAndParseCompound(t *testing.T) {
	red := []byte{
		0x80, REDPayloadType | 0x80, 0x00, 0x05, 0, 0, 0x10, 0x00, 0, 0, 0, 0x42,
		0x80 | DefaultPayloadType, 0x0f, 0x00, 0x02,
		DefaultPayloadType,
		0xaa, 0xbb,
		0xcc, 0xdd,
	}
	split := SplitRED(red, DefaultPayloadType)
	require.Len(t, split, 2)
	require.Equal(t, []byte{0xaa, 0xbb}, split[0][12:])
	require.Equal(t, []byte{0xcc, 0xdd}, split[1][12:])
	require.Equal(t, []byte{0xcc, 0xdd}, REDPrimaryPayload(red[12:]))

	p, ok := RTPPayload(split[1])
	require.True(t, ok)
	require.Equal(t, []byte{0xcc, 0xdd}, p)

	rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 1}})
	require.NoError(t, err)
	pkts, err := ParseCompound(rr)
	require.NoError(t, err)
	require.Len(t, pkts, 1)

	nack, err := rtcp.Marshal([]rtcp.Packet{&rtcp.TransportLayerNack{SenderSSRC: 1, MediaSSRC: 2}})
	require.NoError(t, err)
	_, err = ParseCompound(nack)
	require.Error(t, err)
}

func TestREDNegotiatedPTCSRCExtPaddingAndBlockPTValidation(t *testing.T) {
	// Custom RED PT 112, 1 CSRC, 1-word extension, 2 bytes padding (0x00, 0x02),
	// redundant block PT 111 and primary block PT 96.
	red := []byte{
		0x80 | 0x20 | 0x10 | 0x01, 112 | 0x80, 0x00, 0x10, 0, 0, 0x20, 0x00, 0, 0, 0, 0x77,
		0x11, 0x22, 0x33, 0x44, // 1 CSRC
		0xbe, 0xde, 0x00, 0x01, // ext header (1 word)
		0xaa, 0xbb, 0xcc, 0xdd, // ext body
		0x80 | 111, 0x00, 0x00, 0x02, // redundant block header (PT 111, len 2)
		96,         // primary block header (PT 96)
		0x01, 0x02, // redundant data
		0x03, 0x04, // primary data
		0x00, 0x02, // padding (2 bytes)
	}
	require.True(t, ValidRED(red))
	// Mismatched expected PT must fail validation instead of silently rewriting block PT 111 -> 96.
	require.Nil(t, SplitRED(red, 96))
	// pt == 0 preserves each embedded block's payload type and strips P/X/CC from output headers.
	split := SplitRED(red, 0)
	require.Len(t, split, 2)
	require.Equal(t, byte(0x80), split[0][0])
	require.Equal(t, byte(111), split[0][1])
	require.Equal(t, []byte{0x01, 0x02}, split[0][12:])
	require.Equal(t, byte(0x80), split[1][0])
	require.Equal(t, byte(0x80|96), split[1][1])
	require.Equal(t, []byte{0x03, 0x04}, split[1][12:])
	// Invalid PT > 127 rejected.
	require.Nil(t, SplitRED(red, 200))
}

func TestREDPrimaryPayloadEmptyAndStatsGateClockJump(t *testing.T) {
	// Empty primary payload returns nil.
	require.Nil(t, REDPrimaryPayload([]byte{DefaultPayloadType}))
	// Redundant block covering the entire tail leaves no primary payload.
	require.Nil(t, REDPrimaryPayload([]byte{0x80 | DefaultPayloadType, 0x00, 0x00, 0x02, DefaultPayloadType, 0xaa, 0xbb}))

	// Huge forward clock jump saturates cleanly without overflow; backward jump never refills early.
	t0 := time.Unix(1000, 0)
	g := newStatsGate(t0)
	for seq := uint64(1); seq <= statsBurst; seq++ {
		require.True(t, g.allow(seq, false, t0))
	}
	require.False(t, g.allow(statsBurst+1, false, t0))
	require.False(t, g.allow(statsBurst+1, false, t0.Add(-10*time.Second)))
	tJump := t0.AddDate(300, 0, 0)
	for seq := uint64(5); seq < 5+statsBurst; seq++ {
		require.True(t, g.allow(seq, false, tJump))
	}
	require.False(t, g.allow(5+statsBurst, false, tJump))
}

func BenchmarkParseStatsReportInto(b *testing.B) {
	raw, err := AppendStatsReport(nil, StatsReport{
		Seq: 42,
		Tracks: []TrackRxStats{
			{TrackID: 1, SourceEpoch: 1, PlayedMs: 5000, ConcealedMs: 40, Underruns: 1, BufferMs: 60, PacketsLost: 2, PacketsRecovered: 3},
			{TrackID: 2, SourceEpoch: 1, PlayedMs: 4800, ConcealedMs: 20, Underruns: 0, BufferMs: 40, PacketsLost: 0, PacketsRecovered: 1},
		},
		MaxGlitchMs: 120,
		UplinkDrops: 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	var scratch [MaxStatsTracks]TrackRxStats
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseStatsReportInto(raw, scratch[:0]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendFlowDatagram(b *testing.B) {
	pkt := make([]byte, 200)
	dst := make([]byte, 0, 1+MaxRTPDatagram)
	b.ReportAllocs()
	for b.Loop() {
		dst = AppendFlowDatagram(dst[:0], FlowRTP, pkt)
	}
	_ = dst
}

func BenchmarkAppendStatsReportStack(b *testing.B) {
	r := StatsReport{
		Seq: 42,
		Tracks: []TrackRxStats{
			{TrackID: 1, SourceEpoch: 1, PlayedMs: 5000, ConcealedMs: 40, Underruns: 1, BufferMs: 60, PacketsLost: 2, PacketsRecovered: 3},
		},
		MaxGlitchMs: 120,
		UplinkDrops: 1,
	}
	var buf [1 + MaxStatsFrame]byte
	b.ReportAllocs()
	for b.Loop() {
		buf[0] = FlowStats
		if _, err := AppendStatsReport(buf[:1], r); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidRED(b *testing.B) {
	// 12 B RTP header + 1x 4 B redundant block hdr + 1 B primary hdr + 20 B red + 20 B primary.
	pkt := make([]byte, 12+4+1+20+20)
	pkt[0] = 0x80
	pkt[1] = REDPayloadType
	pkt[12] = 0x80 | DefaultPayloadType
	pkt[15] = 20
	pkt[16] = DefaultPayloadType
	if !ValidRED(pkt) {
		b.Fatal("expected valid RED packet")
	}
	b.ReportAllocs()
	for b.Loop() {
		if !ValidRED(pkt) {
			b.Fatal("unexpected invalid RED packet")
		}
	}
}
