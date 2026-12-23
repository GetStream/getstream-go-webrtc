package piccolo

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/pion/rtcp"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type tunnelMediaEndpoint struct {
	fc     ReliableConn
	mc     *quicmedia.Conn
	frames chan []byte
	done   chan struct{}
	mu     sync.Mutex
	rtps   []uint16
}

func newTunnelMediaPair(t *testing.T) (cliFC ReliableConn, cliMC *quicmedia.Conn, srv *tunnelMediaEndpoint) {
	t.Helper()
	cRaw, sRaw := newPipePair()
	cliFC, cliMC = WrapMediaTunnel(context.Background(), cRaw)
	sFC, sMC := WrapMediaTunnel(context.Background(), sRaw)
	srv = &tunnelMediaEndpoint{
		fc:     sFC,
		mc:     sMC,
		frames: make(chan []byte, 32),
		done:   make(chan struct{}),
	}
	sMC.SetSink(sinkFunc(func(pkt []byte) {
		if len(pkt) >= 12 {
			seq := binary.BigEndian.Uint16(pkt[2:4])
			srv.mu.Lock()
			srv.rtps = append(srv.rtps, seq)
			srv.mu.Unlock()
		}
	}), 1)
	go func() {
		defer close(srv.done)
		defer close(srv.frames)
		for {
			b, err := sFC.ReadFrame(context.Background(), nil)
			if err != nil {
				return
			}
			cp := append([]byte(nil), b...)
			select {
			case srv.frames <- cp:
			default:
			}
		}
	}()
	t.Cleanup(func() {
		cliMC.Stop()
		sMC.Stop()
		_ = cliFC.Close()
		_ = sFC.Close()
		<-srv.done
	})
	return cliFC, cliMC, srv
}

type sinkFunc func([]byte)

func (f sinkFunc) OnRTP(pkt []byte)              { f(pkt) }
func (sinkFunc) OnRTCP([]rtcp.Packet)            {}
func (sinkFunc) OnStats(quicmedia.StatsSnapshot) {}

func makeTestRTP(seq uint16, ts uint32, ssrc uint32) []byte {
	pkt := make([]byte, 12+20)
	pkt[0] = 0x80
	pkt[1] = quicmedia.DefaultPayloadType & 0x7f
	binary.BigEndian.PutUint16(pkt[2:4], seq)
	binary.BigEndian.PutUint32(pkt[4:8], ts)
	binary.BigEndian.PutUint32(pkt[8:12], ssrc)
	pkt[12] = 0x48
	return pkt
}

func TestHitlessHandoverOverlapDownlinkAndUplinkBicast(t *testing.T) {
	cliA, cliAMC, srvA := newTunnelMediaPair(t)
	cliB, cliBMC, srvB := newTunnelMediaPair(t)

	conns := map[string]struct {
		fc ReliableConn
		mc *quicmedia.Conn
	}{
		"wss://sfu-a.example/signal/v2": {cliA, cliAMC},
		"wss://sfu-b.example/signal/v2": {cliB, cliBMC},
	}

	lis := &recListener{}
	cli := NewClient(ClientConfig{
		URL:             "wss://sfu-a.example/signal/v2",
		CallCID:         "default:hitless",
		Tokens:          staticToken("tok"),
		Listener:        lis,
		HandoverOverlap: 250 * time.Millisecond,
		Connector: connFunc(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			c := conns[target]
			return c.fc, c.mc, nil
		}),
	})

	type gotPkt struct {
		seq    uint16
		ssrc   uint32
		route  ResolvedMediaRoute
		routed bool
	}
	var rxMu sync.Mutex
	var rx []gotPkt
	cli.SetMediaSink(sinkFunc(func(pkt []byte) {
		seq := binary.BigEndian.Uint16(pkt[2:4])
		ssrc := binary.BigEndian.Uint32(pkt[8:12])
		pt := pkt[1] & 0x7f
		r, ok := cli.ResolveSSRCMedia(ssrc, pt)
		rxMu.Lock()
		rx = append(rx, gotPkt{seq: seq, ssrc: ssrc, route: r, routed: ok})
		rxMu.Unlock()
	}))

	// Join sfu-a with bob bound on SSRC 0x1111.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		att := readAttach(t, srvA)
		require.Equal(t, uint32(1), att.Generation)
		writeEvent(t, srvA.fc, FrameAttached, &piccolopb.Attached{
			SessionId:         "alice-s1",
			ResumeToken:       []byte("r1"),
			SelfParticipantId: 1,
			Epoch:             10,
			SessionUpdate: &piccolopb.SessionUpdate{
				InboundTracks: &piccolopb.InboundTracks{
					IsSnapshot: true,
					Tracks: []*piccolopb.InboundTrack{{
						ReceiverId: 1, ParticipantId: 2, TrackId: 7, Ssrc: 0x1111,
					}},
				},
			},
		})
	}()
	require.NoError(t, cli.Join(ctx))

	// Trigger handover to sfu-b where bob is rebound to SSRC 0x2222 and participant_id 9.
	go func() {
		att := readAttach(t, srvB)
		require.Equal(t, uint32(2), att.Generation)
		writeEvent(t, srvB.fc, FrameAttached, &piccolopb.Attached{
			SessionId:         "alice-s1",
			ResumeToken:       []byte("r2"),
			SelfParticipantId: 1,
			Epoch:             20,
			SessionUpdate: &piccolopb.SessionUpdate{
				InboundTracks: &piccolopb.InboundTracks{
					IsSnapshot: true,
					Tracks: []*piccolopb.InboundTrack{{
						ReceiverId: 1, ParticipantId: 9, TrackId: 7, Ssrc: 0x2222,
					}},
				},
			},
		})
	}()
	writeEvent(t, srvA.fc, FrameMigrate, &piccolopb.Migrate{
		Url:        "wss://sfu-b.example/signal/v2",
		DeadlineMs: 2000,
	})
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		nAtt := len(lis.attached)
		lis.mu.Unlock()
		return nAtt == 2 && cli.Generation() == 2 && cli.State() == StateAttached
	}, 2*time.Second, 5*time.Millisecond)

	// Uplink bicast: first 8 RTP packets (~160ms @ 20ms) hit BOTH sfu-a and sfu-b; 9..10 hit only sfu-b.
	for seq := uint16(1); seq <= 10; seq++ {
		require.True(t, cli.SendRTP(makeTestRTP(seq, uint32(seq)*960, 0xAAAA)))
	}
	require.Eventually(t, func() bool {
		srvA.mu.Lock()
		nA := len(srvA.rtps)
		srvA.mu.Unlock()
		srvB.mu.Lock()
		nB := len(srvB.rtps)
		srvB.mu.Unlock()
		return nA == 8 && nB == 10
	}, 2*time.Second, 5*time.Millisecond)

	// Downlink overlap: old SSRC 0x1111 on sfu-a MUST still deliver and resolve via drainingRoutes!
	require.True(t, srvA.mc.SendRTP(makeTestRTP(10, 9600, 0x1111)))
	require.True(t, srvB.mc.SendRTP(makeTestRTP(11, 10560, 0x2222)))
	require.Eventually(t, func() bool {
		rxMu.Lock()
		defer rxMu.Unlock()
		return len(rx) == 2
	}, 2*time.Second, 5*time.Millisecond)

	rxMu.Lock()
	for _, g := range rx {
		require.True(t, g.routed, "ssrc 0x%x must resolve during overlap", g.ssrc)
		require.Equal(t, uint32(7), g.route.TrackID)
	}
	rxMu.Unlock()

	// Wait past minHandoverOverlapGrace (40ms) and send 2 more packets on sfu-b -> early retire of sfu-a!
	time.Sleep(55 * time.Millisecond)
	require.True(t, srvB.mc.SendRTP(makeTestRTP(12, 11520, 0x2222)))
	require.True(t, srvB.mc.SendRTP(makeTestRTP(13, 12480, 0x2222)))

	// sfu-a receives Close(REPLACED) cleanly.
	oldClose := readClose(t, srvA)
	require.Equal(t, piccolopb.CloseCode_CLOSE_CODE_REPLACED, oldClose.GetCode())

	require.NoError(t, cli.Leave(ctx, nil))
}

func TestHitlessHandoverLeaveMidOverlapClosesBothLinks(t *testing.T) {
	cliA, cliAMC, srvA := newTunnelMediaPair(t)
	cliB, cliBMC, srvB := newTunnelMediaPair(t)

	conns := map[string]struct {
		fc ReliableConn
		mc *quicmedia.Conn
	}{
		"wss://sfu-a.example/signal/v2": {cliA, cliAMC},
		"wss://sfu-b.example/signal/v2": {cliB, cliBMC},
	}

	lis := &recListener{}
	cli := NewClient(ClientConfig{
		URL:             "wss://sfu-a.example/signal/v2",
		CallCID:         "default:hitless-leave",
		Tokens:          staticToken("tok"),
		Listener:        lis,
		HandoverOverlap: 400 * time.Millisecond,
		Connector: connFunc(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			c := conns[target]
			return c.fc, c.mc, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		_ = readAttach(t, srvA)
		writeEvent(t, srvA.fc, FrameAttached, &piccolopb.Attached{
			SessionId: "s1", ResumeToken: []byte("r1"), SelfParticipantId: 1, Epoch: 1,
		})
	}()
	require.NoError(t, cli.Join(ctx))

	go func() {
		_ = readAttach(t, srvB)
		writeEvent(t, srvB.fc, FrameAttached, &piccolopb.Attached{
			SessionId: "s1", ResumeToken: []byte("r2"), SelfParticipantId: 1, Epoch: 1,
		})
	}()
	writeEvent(t, srvA.fc, FrameMigrate, &piccolopb.Migrate{
		Url: "wss://sfu-b.example/signal/v2", DeadlineMs: 2000,
	})
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		nAtt := len(lis.attached)
		lis.mu.Unlock()
		return nAtt == 2 && cli.Generation() == 2 && cli.State() == StateAttached
	}, 2*time.Second, 5*time.Millisecond)

	// Leave immediately while draining overlap timer is still armed.
	require.NoError(t, cli.Leave(ctx, nil))
	require.Equal(t, StateClosed, cli.State())
	require.False(t, cli.drainingActive.Load())
	_, ok := cli.ResolveSSRC(0x1111)
	require.False(t, ok)
	// Confirm srvB got Leave.
	clB := readClose(t, srvB)
	require.Equal(t, piccolopb.CloseCode_CLOSE_CODE_LEAVE, clB.GetCode())
}

func TestHitlessHandoverNonOverlapSecondAttachRetiresPriorDrainingAndCapsBicast(t *testing.T) {
	cliA, cliAMC, srvA := newTunnelMediaPair(t)
	cliB, cliBMC, srvB := newTunnelMediaPair(t)
	cliC, cliCMC, srvC := newTunnelMediaPair(t)

	conns := map[string]struct {
		fc ReliableConn
		mc *quicmedia.Conn
	}{
		"wss://sfu-a.example/signal/v2": {cliA, cliAMC},
		"wss://sfu-b.example/signal/v2": {cliB, cliBMC},
		"wss://sfu-c.example/signal/v2": {cliC, cliCMC},
	}

	lis := &recListener{}
	cli := NewClient(ClientConfig{
		URL:             "wss://sfu-a.example/signal/v2",
		CallCID:         "default:hitless-nonoverlap",
		Tokens:          staticToken("tok"),
		Listener:        lis,
		HandoverOverlap: 400 * time.Millisecond,
		Connector: connFunc(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			c := conns[target]
			return c.fc, c.mc, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		_ = readAttach(t, srvA)
		writeEvent(t, srvA.fc, FrameAttached, &piccolopb.Attached{
			SessionId: "s1", ResumeToken: []byte("r1"), SelfParticipantId: 1, Epoch: 1,
		})
	}()
	require.NoError(t, cli.Join(ctx))

	// First handover: same session -> enters overlap, draining srvA.
	go func() {
		_ = readAttach(t, srvB)
		writeEvent(t, srvB.fc, FrameAttached, &piccolopb.Attached{
			SessionId: "s1", ResumeToken: []byte("r2"), SelfParticipantId: 1, Epoch: 1,
		})
	}()
	writeEvent(t, srvA.fc, FrameMigrate, &piccolopb.Migrate{
		Url: "wss://sfu-b.example/signal/v2", DeadlineMs: 2000,
	})
	require.Eventually(t, func() bool {
		return cli.Generation() == 2 && cli.drainingActive.Load()
	}, 2*time.Second, 5*time.Millisecond)

	// Send 20 RTP packets during overlap -> srvA must get AT MOST 8 bicast packets.
	for seq := uint16(1); seq <= 20; seq++ {
		require.True(t, cli.SendRTP(makeTestRTP(seq, uint32(seq)*960, 0xAAAA)))
	}
	require.Eventually(t, func() bool {
		srvA.mu.Lock()
		nA := len(srvA.rtps)
		srvA.mu.Unlock()
		srvB.mu.Lock()
		nB := len(srvB.rtps)
		srvB.mu.Unlock()
		return nA == 8 && nB == 20
	}, 2*time.Second, 5*time.Millisecond)
	srvA.mu.Lock()
	nA := len(srvA.rtps)
	srvA.mu.Unlock()
	require.Equal(t, 8, nA, "bicast must be capped at 8 packets")

	// Second handover: DIFFERENT session_id -> non-overlap, must IMMEDIATELY retire srvA!
	go func() {
		_ = readAttach(t, srvC)
		writeEvent(t, srvC.fc, FrameAttached, &piccolopb.Attached{
			SessionId: "s2", ResumeToken: []byte("r3"), SelfParticipantId: 1, Epoch: 2,
		})
	}()
	writeEvent(t, srvB.fc, FrameMigrate, &piccolopb.Migrate{
		Url: "wss://sfu-c.example/signal/v2", DeadlineMs: 2000,
	})
	require.Eventually(t, func() bool {
		return cli.Generation() == 3 && !cli.drainingActive.Load()
	}, 2*time.Second, 5*time.Millisecond)

	oldClose := readClose(t, srvA)
	require.Equal(t, piccolopb.CloseCode_CLOSE_CODE_REPLACED, oldClose.GetCode())
	require.NoError(t, cli.Leave(ctx, nil))
}

type connFunc func(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error)

func (f connFunc) Connect(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
	return f(ctx, target)
}

func readAttach(t *testing.T, srv *tunnelMediaEndpoint) *piccolopb.Attach {
	t.Helper()
	select {
	case b, ok := <-srv.frames:
		require.True(t, ok)
		require.Equal(t, FrameAttach, b[0])
		att := &piccolopb.Attach{}
		require.NoError(t, att.UnmarshalVT(b[1:]))
		return att
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Attach frame")
		return nil
	}
}

func readClose(t *testing.T, srv *tunnelMediaEndpoint) *piccolopb.Close {
	t.Helper()
	select {
	case b, ok := <-srv.frames:
		require.True(t, ok)
		require.Equal(t, FrameClientClose, b[0])
		cl := &piccolopb.Close{}
		require.NoError(t, cl.UnmarshalVT(b[1:]))
		return cl
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Close frame")
		return nil
	}
}

func writeEvent(t *testing.T, fc ReliableConn, frame byte, msg interface {
	SizeVT() int
	MarshalToSizedBufferVT([]byte) (int, error)
},
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	raw, err := MarshalTypedFrameInto(nil, frame, msg)
	require.NoError(t, err)
	require.NoError(t, fc.WriteFrame(ctx, raw))
}

func TestGobwasWSClientServerRoundTripAndClose(t *testing.T) {
	cRaw, sRaw := net.Pipe()
	t.Cleanup(func() {
		_ = cRaw.Close()
		_ = sRaw.Close()
	})
	cli := NewGobwasWSConn(cRaw, nil)
	srv := NewGobwasWSServerConn(sRaw, nil)
	require.Equal(t, "ws", cli.(interface{ Transport() string }).Transport())
	require.Equal(t, "wss", srv.(interface{ Transport() string }).Transport())

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Binary round-trip client -> server -> client.
	srvErr := make(chan error, 1)
	go func() {
		got, err := srv.ReadFrame(ctx, nil)
		if err != nil {
			srvErr <- err
			return
		}
		if err := srv.WriteFrame(ctx, append([]byte("echo:"), got...)); err != nil {
			srvErr <- err
			return
		}
		// Wait for Close frame and verify clean io.EOF.
		_, err = srv.ReadFrame(ctx, nil)
		srvErr <- err
	}()
	require.NoError(t, cli.WriteFrame(ctx, []byte("hello")))
	reply, err := cli.ReadFrame(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, []byte("echo:hello"), reply)

	// Send Close from client and drain the server's echoed Close frame so the
	// unbuffered net.Pipe does not block the server's RFC 6455 close reply.
	clientCloseErr := make(chan error, 1)
	go func() {
		if err := wsutil.WriteClientMessage(cRaw, ws.OpClose, ws.NewCloseFrameBody(ws.StatusNormalClosure, "bye")); err != nil {
			clientCloseErr <- err
			return
		}
		msgs, err := wsutil.ReadServerMessage(cRaw, nil)
		if err != nil {
			clientCloseErr <- err
			return
		}
		if len(msgs) != 1 || msgs[0].OpCode != ws.OpClose {
			clientCloseErr <- fmt.Errorf("expected single close reply, got %d messages", len(msgs))
			return
		}
		clientCloseErr <- nil
	}()
	require.ErrorIs(t, <-srvErr, io.EOF)
	require.NoError(t, <-clientCloseErr)
}

func TestStaticTokenCloneAndTransportModeValidation(t *testing.T) {
	orig := []byte("secret-jwt")
	tp := StaticToken(orig)
	got, err := tp.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, orig, got)
	got[0] = 'X'
	got2, err := tp.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, orig, got2, "StaticToken must return a defensive copy")

	var nilFn TokenFunc
	_, err = nilFn.Token(context.Background())
	require.ErrorIs(t, err, ErrInvalid)

	dyn := TokenFunc(func(context.Context) ([]byte, error) {
		return []byte("refreshed-jwt"), nil
	})
	gotDyn, err := dyn.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, []byte("refreshed-jwt"), gotDyn)

	jt, err := JSONToken(map[string]any{"user_id": "go-user", "roles": []string{"speaker"}})
	require.NoError(t, err)
	gotJT, err := jt.Token(context.Background())
	require.NoError(t, err)
	require.JSONEq(t, `{"user_id":"go-user","roles":["speaker"]}`, string(gotJT))

	_, err = JSONToken(make(chan int))
	require.ErrorIs(t, err, ErrInvalid)

	// TransportQUIC/TCP/WSS fail fast against a closed local port without cascading to other transports.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	_ = ln.Close()

	for _, mode := range []TransportMode{TransportQUIC, TransportTCP, TransportWSS} {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		fc, mc, cErr := (DefaultConnector{Transport: mode, WSPath: "/signal/v2"}).Connect(ctx, addr)
		cancel()
		require.Nil(t, fc)
		require.Nil(t, mc)
		require.Error(t, cErr, "mode %d should fail on closed port", mode)
	}
}
