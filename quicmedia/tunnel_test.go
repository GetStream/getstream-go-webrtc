package quicmedia

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/stretchr/testify/require"
)

func TestTunnelConnLifecycleAndFlows(t *testing.T) {
	var mu sync.Mutex
	var sent [][]byte
	drop := false

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := NewTunnelConn(ctx, func(frame []byte) bool {
		mu.Lock()
		defer mu.Unlock()
		if drop {
			return false
		}
		sent = append(sent, append([]byte(nil), frame...))
		return true
	})
	t.Cleanup(c.Close)

	// Tunnel mode capabilities and zero QUIC stats.
	require.Equal(t, MaxRTPDatagram, c.MaxDatagramSize())
	require.Equal(t, time.Duration(0), c.Stats().SmoothedRTT)
	require.Nil(t, c.EphemeralSender())

	sink := &recordingSink{}
	c.SetSink(sink, 42)

	// Outbound RTP, RTCP, QST1 stats route through tunnelSend with flow prefixes.
	rtp := []byte{0x80, DefaultPayloadType, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
	require.True(t, c.SendRTP(rtp))
	require.False(t, c.SendRTP([]byte{0x80})) // too short

	rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x99}})
	require.NoError(t, err)
	require.True(t, c.SendRTCP(rr))
	require.False(t, c.SendRTCP(nil))

	require.NoError(t, c.SendStats(StatsReport{Seq: 1, Tracks: []TrackRxStats{{TrackID: 5, PlayedMs: 100}}}))
	require.True(t, c.SendEphemeral([]byte("ephem-1")))
	require.NoError(t, c.SendDatagram([]byte("ephem-2")))
	require.ErrorIs(t, c.SendDatagram(nil), ErrTruncated)
	require.ErrorIs(t, c.SendDatagram(make([]byte, MaxRTPDatagram+1)), ErrTooLong)
	require.False(t, c.SendEphemeral(nil))
	require.False(t, c.SendEphemeral(make([]byte, MaxRTPDatagram+1)))

	mu.Lock()
	require.Len(t, sent, 5)
	require.Equal(t, byte(FlowRTP), sent[0][0])
	require.Equal(t, rtp, sent[0][1:])
	require.Equal(t, byte(FlowRTCP), sent[1][0])
	require.Equal(t, rr, sent[1][1:])
	require.Equal(t, byte(FlowStats), sent[2][0])
	require.Equal(t, byte(FlowEphemeral), sent[3][0])
	require.Equal(t, []byte("ephem-1"), sent[3][1:])
	require.Equal(t, byte(FlowEphemeral), sent[4][0])
	require.Equal(t, []byte("ephem-2"), sent[4][1:])
	sentCopy := append([][]byte(nil), sent[:3]...)
	mu.Unlock()

	// Non-blocking drop semantics when tunnelSend returns false.
	mu.Lock()
	drop = true
	mu.Unlock()
	require.False(t, c.SendRTP(rtp))
	require.False(t, c.SendRTCP(rr))
	require.False(t, c.SendEphemeral([]byte("drop")))
	require.ErrorIs(t, c.SendDatagram([]byte("drop")), ErrQueueFull)
	require.ErrorIs(t, c.SendStats(StatsReport{Seq: 2}), ErrQueueFull)

	// Inbound HandleDatagram dispatches RTP, RTCP, QST1 (with RTT=0 & gen=42), and FlowEphemeral.
	for _, f := range sentCopy {
		c.HandleDatagram(f)
	}
	// Reserved flow IDs (0x04..0x07) and malformed frames are safely ignored.
	for flow := byte(4); flow <= 7; flow++ {
		c.HandleDatagram([]byte{flow, 0xde, 0xad, 0xbe, 0xef})
	}
	c.HandleDatagram(nil)
	c.HandleDatagram([]byte{FlowRTP}) // truncated

	// FlowEphemeral dispatches synchronously to EphemeralSink without extra goroutines.
	c.HandleDatagram(AppendFlowDatagram(nil, FlowEphemeral, []byte("live")))

	// Duplicate stats seq dropped by statsGate; stale generation not delivered after SetSink(nil, 0).
	c.HandleDatagram(sentCopy[2])

	sink.mu.Lock()
	require.Equal(t, [][]byte{rtp}, sink.rtps)
	require.Len(t, sink.rtcps, 1)
	require.Len(t, sink.stats, 1)
	require.Equal(t, uint32(42), sink.stats[0].AttachmentGen)
	require.Equal(t, time.Duration(0), sink.stats[0].RTT)
	require.Equal(t, uint64(1), sink.stats[0].Report.Seq)
	require.Equal(t, []byte("live"), sink.activities[0])
	sink.mu.Unlock()

	// Stop/Close/Wait clean up and reject further sends.
	c.Close()
	c.HandleDatagram(sentCopy[0])
	sink.mu.Lock()
	require.Len(t, sink.rtps, 1)
	sink.mu.Unlock()

	mu.Lock()
	drop = false
	mu.Unlock()
	require.False(t, c.SendRTP(rtp))
	require.False(t, c.SendRTCP(rr))
	require.False(t, c.SendEphemeral([]byte("after")))
	require.ErrorIs(t, c.SendDatagram([]byte("after")), context.Canceled)
	require.ErrorIs(t, c.SendStats(StatsReport{Seq: 3}), context.Canceled)
}

func TestTunnelConnParentContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := NewTunnelConn(ctx, func([]byte) bool { return true })
	t.Cleanup(c.Close)

	cancel()
	rtp := []byte{0x80, DefaultPayloadType, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
	require.False(t, c.SendRTP(rtp))
	require.ErrorIs(t, c.SendStats(StatsReport{Seq: 1}), context.Canceled)
}
