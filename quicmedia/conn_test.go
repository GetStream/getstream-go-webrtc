package quicmedia

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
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

func testQUICPair(t *testing.T) (*quic.Conn, *quic.Conn) {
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
