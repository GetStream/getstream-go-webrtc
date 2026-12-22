package quicmedia

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

type recordingSink struct {
	mu         sync.Mutex
	rtps       [][]byte
	rtcps      [][]rtcp.Packet
	stats      []StatsSnapshot
	activities [][]byte
}

func (s *recordingSink) OnRTP(pkt []byte) {
	cp := append([]byte(nil), pkt...)
	s.mu.Lock()
	s.rtps = append(s.rtps, cp)
	s.mu.Unlock()
}

func (s *recordingSink) OnRTCP(pkts []rtcp.Packet) {
	s.mu.Lock()
	s.rtcps = append(s.rtcps, pkts)
	s.mu.Unlock()
}

func (s *recordingSink) OnStats(snap StatsSnapshot) {
	s.mu.Lock()
	s.stats = append(s.stats, snap)
	s.mu.Unlock()
}

func (s *recordingSink) OnEphemeral(frame []byte) {
	cp := append([]byte(nil), frame...)
	s.mu.Lock()
	s.activities = append(s.activities, cp)
	s.mu.Unlock()
}

func testQUICPair(t testing.TB) (*quic.Conn, *quic.Conn) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	srvTLS := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		NextProtos:   []string{"qcs1"},
		MinVersion:   tls.VersionTLS13,
	}
	cliTLS := &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{"qcs1"},
		MinVersion:         tls.VersionTLS13,
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	srvCh := make(chan *quic.Conn, 1)
	go func() {
		c, aErr := ln.Accept(context.Background())
		if aErr == nil {
			srvCh <- c
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cli, err := quic.DialAddr(ctx, ln.Addr().String(), cliTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	srv := <-srvCh
	t.Cleanup(func() {
		_ = cli.CloseWithError(0, "done")
		_ = srv.CloseWithError(0, "done")
	})
	return srv, cli
}

func TestConnMultiplexesAllFlowsAndRateLimitsStats(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &recordingSink{}
	srvConn.SetSink(sink, 7)
	cliSink := &recordingSink{}
	cliConn.SetSink(cliSink, 1)

	// Flow 0: valid RTP arrives; invalid dropped.
	rtp := []byte{0x80, DefaultPayloadType, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
	require.True(t, cliConn.SendRTP(rtp))
	require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowRTP, []byte{0x00, 0x01})))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == 1
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, rtp, sink.rtps[0])
	sink.mu.Unlock()

	// Flow 1: compound RTCP arrives.
	rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x99}})
	require.NoError(t, err)
	require.True(t, cliConn.SendRTCP(rr))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtcps) == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Flow 2: QST1 burst allows 4, drops 5th within 1s, ignores stale seq,
	// allows Final to bypass the empty bucket at most once per connection.
	for seq := uint64(1); seq <= 5; seq++ {
		require.NoError(t, cliConn.SendStats(StatsReport{Seq: seq}))
	}
	stale, err := AppendStatsReport(nil, StatsReport{Seq: 1})
	require.NoError(t, err)
	require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowStats, stale)))
	require.NoError(t, cliConn.SendStats(StatsReport{Seq: 6, Final: true}))
	require.NoError(t, cliConn.SendStats(StatsReport{Seq: 7, Final: true}))

	// Sentinel RTP datagram sent directly after seq 7 ensures seq 7 has been processed before checking stats.
	require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowRTP, rtp)))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == 2
	}, 2*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.stats) == 5
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	seqs := make([]uint64, len(sink.stats))
	for i, s := range sink.stats {
		seqs[i] = s.Report.Seq
	}
	require.Equal(t, []uint64{1, 2, 3, 4, 6}, seqs)
	require.True(t, sink.stats[4].Report.Final)
	require.Equal(t, uint32(7), sink.stats[4].AttachmentGen)
	sink.mu.Unlock()

	// Flow 3: EphemeralSender dispatches to client EphemeralSink.
	require.NoError(t, srvConn.EphemeralSender().SendDatagram([]byte("act")))
	require.Eventually(t, func() bool {
		cliSink.mu.Lock()
		defer cliSink.mu.Unlock()
		return len(cliSink.activities) == 1
	}, 2*time.Second, 10*time.Millisecond)
	cliSink.mu.Lock()
	require.Equal(t, []byte("act"), cliSink.activities[0])
	cliSink.mu.Unlock()

	// Closing quicmedia.Conn leaves underlying QUIC connection alive.
	srvConn.Close()
	require.NoError(t, srvQC.Context().Err())

	// SendRTP/SendRTCP/SendStats never panic after Close and return false/error.
	require.False(t, srvConn.SendRTP(rtp))
	require.False(t, srvConn.SendRTCP(rr))
	require.Error(t, srvConn.SendStats(StatsReport{Seq: 100}))
}

func TestConnStatsSnapshotNoAliasing(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &recordingSink{}
	srvConn.SetSink(sink, 1)

	require.NoError(t, cliConn.SendStats(StatsReport{
		Seq:    1,
		Tracks: []TrackRxStats{{TrackID: 11, PlayedMs: 1000}},
	}))
	require.NoError(t, cliConn.SendStats(StatsReport{
		Seq:    2,
		Tracks: []TrackRxStats{{TrackID: 22, PlayedMs: 2000}},
	}))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.stats) == 2
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, uint32(11), sink.stats[0].Report.Tracks[0].TrackID)
	require.Equal(t, uint32(22), sink.stats[1].Report.Tracks[0].TrackID)
	sink.mu.Unlock()
}

func TestFlowRTPAcceptsMarkerSetPT64To95(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &recordingSink{}
	srvConn.SetSink(sink, 1)

	// PT 72 with marker bit set produces byte[1] == 200 (would match RTCP SR under RFC 5761).
	pkt := []byte{0x80, 0x80 | 72, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xab}
	require.True(t, IsRTCP(pkt))
	require.True(t, cliConn.SendRTP(pkt))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == 1
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, pkt, sink.rtps[0])
	sink.mu.Unlock()
}

type blockingEphemeralSink struct {
	entered chan struct{}
	release chan struct{}
	mu      sync.Mutex
	frames  [][]byte
	rtps    int
}

func (s *blockingEphemeralSink) OnRTP([]byte) {
	s.mu.Lock()
	s.rtps++
	s.mu.Unlock()
}
func (s *blockingEphemeralSink) OnRTCP([]rtcp.Packet)  {}
func (s *blockingEphemeralSink) OnStats(StatsSnapshot) {}
func (s *blockingEphemeralSink) OnEphemeral(f []byte) {
	select {
	case <-s.entered:
	default:
		close(s.entered)
	}
	<-s.release
	s.mu.Lock()
	s.frames = append(s.frames, append([]byte(nil), f...))
	s.mu.Unlock()
}

func TestEphemeralMailboxDoesNotBlockRTPAndDropsOldest(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &blockingEphemeralSink{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	srvConn.SetSink(sink, 1)

	require.NoError(t, cliConn.EphemeralSender().SendDatagram([]byte("first")))
	<-sink.entered

	// Overflow the bounded ephemeral ring while OnEphemeral is blocked, and send an RTP packet.
	total := ephemQueueCap + 2
	for i := range total {
		payload := []byte(fmt.Sprintf("ev-%02d", i))
		if i == total-1 {
			payload = []byte("latest")
		}
		require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowEphemeral, payload)))
	}
	rtp := []byte{0x80, DefaultPayloadType, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
	require.True(t, cliConn.SendRTP(rtp))

	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return sink.rtps == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Wait briefly for the reader loop to enqueue the burst into the ring before unblocking.
	require.Eventually(t, func() bool {
		srvConn.mu.Lock()
		defer srvConn.mu.Unlock()
		return srvConn.ephemQueue.count == ephemQueueCap
	}, 2*time.Second, 5*time.Millisecond)

	close(sink.release)
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.frames) >= 2 && string(sink.frames[len(sink.frames)-1]) == "latest"
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, []byte("first"), sink.frames[0])
	require.Equal(t, []byte("latest"), sink.frames[len(sink.frames)-1])
	require.Equal(t, 1+ephemQueueCap, len(sink.frames))
	// Oldest two frames (ev-00, ev-01) must have been evicted.
	for _, f := range sink.frames[1:] {
		require.NotEqual(t, []byte("ev-00"), f)
		require.NotEqual(t, []byte("ev-01"), f)
	}
	sink.mu.Unlock()

	// Verify a small burst of 4 distinct frames is preserved in FIFO order without clobbering.
	burstSink := &recordingSink{}
	srvConn.SetSink(burstSink, 2)
	for _, name := range []string{"b0", "b1", "b2", "b3"} {
		require.NoError(t, cliConn.EphemeralSender().SendDatagram([]byte(name)))
	}
	require.Eventually(t, func() bool {
		burstSink.mu.Lock()
		defer burstSink.mu.Unlock()
		return len(burstSink.activities) == 4
	}, 2*time.Second, 10*time.Millisecond)
	burstSink.mu.Lock()
	require.Equal(t, [][]byte{[]byte("b0"), []byte("b1"), []byte("b2"), []byte("b3")}, burstSink.activities)
	burstSink.mu.Unlock()
}

type nopSink struct{}

func (nopSink) OnRTP([]byte)          {}
func (nopSink) OnRTCP([]rtcp.Packet)  {}
func (nopSink) OnStats(StatsSnapshot) {}

func BenchmarkSendRTP(b *testing.B) {
	srvQC, cliQC := testQUICPair(b)
	srvConn := NewConn(srvQC)
	defer srvConn.Close()
	cliConn := NewConn(cliQC)
	defer cliConn.Close()
	srvConn.SetSink(nopSink{}, 1)

	pkt := make([]byte, 12+160)
	pkt[0] = 0x80
	pkt[1] = DefaultPayloadType
	b.ReportAllocs()
	for b.Loop() {
		cliConn.SendRTP(pkt)
	}
}

func BenchmarkDispatchRTP(b *testing.B) {
	c := &Conn{doneCh: make(chan struct{}), sink: nopSink{}}
	pkt := make([]byte, 12+160)
	pkt[0] = 0x80
	pkt[1] = DefaultPayloadType
	b.ReportAllocs()
	for b.Loop() {
		c.handleRTP(pkt)
	}
}

func TestInvalidFlowAndEnqueueAfterRemoteClose(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	// Flow > maxFlowID (including unregistered flow 4 and varint max) must be rejected.
	const badFlow = ^uint64(0)
	dst := []byte{0xaa}
	require.Equal(t, dst, AppendFlowDatagram(dst, badFlow, []byte{0x01}))
	require.Equal(t, dst, AppendFlowDatagram(dst, FlowEphemeral+1, []byte{0x01}))
	badSender := NewFlowDatagramSender(cliQC, badFlow)
	require.ErrorIs(t, badSender.SendDatagram([]byte{0x01}), ErrInvalidFlow)
	unregSender := NewFlowDatagramSender(cliQC, FlowEphemeral+1)
	require.ErrorIs(t, unregSender.SendDatagram([]byte{0x01}), ErrInvalidFlow)
	_, _, err := ParseFlowDatagram([]byte{0x40, 0x00, 0x01})
	require.ErrorIs(t, err, ErrInvalidFlow)
	_, _, err = ParseFlowDatagram([]byte{0x04, 0x01})
	require.ErrorIs(t, err, ErrInvalidFlow)
	_, _, err = ParseFlowDatagram([]byte{0x00})
	require.ErrorIs(t, err, ErrTruncated)

	// Empty and oversize frames are rejected before they can pin ring-slot capacity.
	require.ErrorIs(t, cliConn.EphemeralSender().SendDatagram(nil), ErrTruncated)
	require.ErrorIs(t, cliConn.EphemeralSender().SendDatagram(make([]byte, MaxRTPDatagram+1)), ErrTooLong)

	// After remote QUIC close, SendRTP must return false instead of stranding packets.
	_ = srvQC.CloseWithError(0, "remote closed")
	require.Eventually(t, func() bool {
		return cliQC.Context().Err() != nil
	}, 2*time.Second, 5*time.Millisecond)
	pkt := make([]byte, 12+16)
	pkt[0] = 0x80
	pkt[1] = DefaultPayloadType
	require.False(t, cliConn.SendRTP(pkt))
}

func TestZeroTrackStatsDoesNotExposeScratchSlice(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	got := make(chan StatsSnapshot, 2)
	srvConn.SetSink(statsChanSink{ch: got}, 1)

	require.NoError(t, cliConn.SendStats(StatsReport{Seq: 1}))
	var first StatsSnapshot
	select {
	case first = <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first zero-track stats report")
	}
	require.Nil(t, first.Report.Tracks)
	require.Equal(t, 0, cap(first.Report.Tracks))

	// Appending to the retained snapshot slice must not race with subsequent reports.
	first.Report.Tracks = append(first.Report.Tracks, TrackRxStats{TrackID: 77, PlayedMs: 999})
	require.NoError(t, cliConn.SendStats(StatsReport{
		Seq:    2,
		Tracks: []TrackRxStats{{TrackID: 42, PlayedMs: 123}},
	}))
	select {
	case second := <-got:
		require.Len(t, second.Report.Tracks, 1)
		require.Equal(t, uint32(42), second.Report.Tracks[0].TrackID)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second stats report")
	}
	require.Equal(t, uint32(77), first.Report.Tracks[0].TrackID)
}

type statsChanSink struct{ ch chan StatsSnapshot }

func (s statsChanSink) OnRTP([]byte)               {}
func (s statsChanSink) OnRTCP([]rtcp.Packet)       {}
func (s statsChanSink) OnStats(snap StatsSnapshot) { s.ch <- snap }

func TestMaxDatagramSize(t *testing.T) {
	var nilConn *Conn
	require.Equal(t, 0, nilConn.MaxDatagramSize())
	require.Equal(t, 0, (&Conn{}).MaxDatagramSize())

	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	require.Greater(t, cliConn.MaxDatagramSize(), 0)
	require.LessOrEqual(t, cliConn.MaxDatagramSize(), MaxRTPDatagram)
	cliConn.recordDatagramErr(&quic.DatagramTooLargeError{MaxDatagramPayloadSize: 1024})
	require.Equal(t, 1024, cliConn.MaxDatagramSize())
}
