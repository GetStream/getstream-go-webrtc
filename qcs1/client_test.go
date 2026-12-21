package qcs1

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	qcs1pb "github.com/GetStream/protocol/protobuf/video/sfu/qcs1"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type staticToken string

func (t staticToken) Token(context.Context) ([]byte, error) { return []byte(t), nil }

type recListener struct {
	NopListener
	mu         sync.Mutex
	attached   []AttachedInfo
	states     []CallSnapshot
	directives []*qcs1pb.Directives
	activities []*qcs1pb.Activity
	closedCode qcs1pb.CloseCode
	closed     bool
}

func (l *recListener) OnAttached(info AttachedInfo) {
	l.mu.Lock()
	l.attached = append(l.attached, info)
	l.mu.Unlock()
}

func (l *recListener) OnStateChanged(s CallSnapshot) {
	l.mu.Lock()
	l.states = append(l.states, s)
	l.mu.Unlock()
}

func (l *recListener) OnDirectives(d *qcs1pb.Directives) {
	l.mu.Lock()
	l.directives = append(l.directives, d)
	l.mu.Unlock()
}

func (l *recListener) OnActivity(a *qcs1pb.Activity) {
	l.mu.Lock()
	l.activities = append(l.activities, a)
	l.mu.Unlock()
}

func (l *recListener) OnClosed(c qcs1pb.CloseCode) {
	l.mu.Lock()
	l.closed = true
	l.closedCode = c
	l.mu.Unlock()
}

type pipeFrameConn struct {
	in   chan []byte
	out  chan []byte
	off  chan struct{}
	once sync.Once
}

func newPipePair() (*pipeFrameConn, *pipeFrameConn) {
	a2b := make(chan []byte, 32)
	b2a := make(chan []byte, 32)
	return &pipeFrameConn{in: b2a, out: a2b, off: make(chan struct{})},
		&pipeFrameConn{in: a2b, out: b2a, off: make(chan struct{})}
}

func (p *pipeFrameConn) ReadFrame(ctx context.Context) ([]byte, error) {
	select {
	case b := <-p.in:
		return b, nil
	case <-p.off:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *pipeFrameConn) WriteFrame(ctx context.Context, frame []byte) error {
	cp := append([]byte(nil), frame...)
	select {
	case p.out <- cp:
		return nil
	case <-p.off:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *pipeFrameConn) Close() error {
	p.once.Do(func() { close(p.off) })
	return nil
}

type funcConnector func(ctx context.Context, target string) (FrameConn, *quicmedia.Conn, error)

func (f funcConnector) Connect(ctx context.Context, target string) (FrameConn, *quicmedia.Conn, error) {
	return f(ctx, target)
}

func sendEv(t *testing.T, fc FrameConn, ev *qcs1pb.SfuEvent) {
	t.Helper()
	b, err := MarshalFrame(ev)
	require.NoError(t, err)
	require.NoError(t, fc.WriteFrame(context.Background(), b))
}

func readReq(t *testing.T, fc FrameConn) *qcs1pb.SfuRequest {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	b, err := fc.ReadFrame(ctx)
	require.NoError(t, err)
	req, err := UnmarshalRequest(b)
	require.NoError(t, err)
	return req
}

func TestClientStateMachineMigrateAndReconnect(t *testing.T) {
	lis := &recListener{}
	var mu sync.Mutex
	srvConns := make(map[string]*pipeFrameConn)
	failTarget := true

	cli := NewClient(ClientConfig{
		URL:              "sfu-a",
		CallCID:          "default:c1",
		Tokens:           staticToken("jwt-1"),
		Listener:         lis,
		ReconnectBackoff: 10 * time.Millisecond,
		MaxBackoff:       50 * time.Millisecond,
		Connector: funcConnector(func(_ context.Context, target string) (FrameConn, *quicmedia.Conn, error) {
			if target == "sfu-bad" && failTarget {
				return nil, nil, ErrUnavailable
			}
			c, s := newPipePair()
			mu.Lock()
			srvConns[target] = s
			mu.Unlock()
			return c, nil, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Start Join in background and answer from sfu-a.
	joinDone := make(chan error, 1)
	go func() { joinDone <- cli.Join(ctx) }()

	var srvA *pipeFrameConn
	require.Eventually(t, func() bool {
		mu.Lock()
		srvA = srvConns["sfu-a"]
		mu.Unlock()
		return srvA != nil
	}, 2*time.Second, 5*time.Millisecond)

	req := readReq(t, srvA)
	require.Equal(t, []byte("jwt-1"), req.GetAttach().GetJoin().GetToken())
	sendEv(t, srvA, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_Attached{Attached: &qcs1pb.Attached{
		SessionId:         "sess-1",
		Resume:            []byte("res-1"),
		SelfParticipantId: 1,
		StateEpoch:        10,
		StateVer:          1,
	}}})
	require.NoError(t, <-joinDone)
	require.Equal(t, StateAttached, cli.State())

	// Chunked CallState snapshot commits atomically.
	sendEv(t, srvA, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_CallState{CallState: &qcs1pb.CallState{
		StateEpoch: 10, StateVer: 1, IsSnapshot: true, ChunkIndex: 0, MoreChunks: true,
		ParticipantCount: &qcs1pb.ParticipantCount{Total: 2},
		Participants:     []*qcs1pb.Participant{{ParticipantId: 1, UserId: "alice", SessionId: "sess-1"}},
	}}})
	require.Equal(t, uint32(0), cli.Snapshot().Ver)
	sendEv(t, srvA, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_CallState{CallState: &qcs1pb.CallState{
		StateEpoch: 10, StateVer: 1, IsSnapshot: true, ChunkIndex: 1, MoreChunks: false,
		Participants: []*qcs1pb.Participant{{ParticipantId: 2, UserId: "bob", SessionId: "sess-2"}},
	}}})
	require.Eventually(t, func() bool { return len(cli.Snapshot().Participants) == 2 }, 2*time.Second, 5*time.Millisecond)

	// Migrate to failing target rolls back to StateAttached on sfu-a.
	sendEv(t, srvA, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_Migrate{Migrate: &qcs1pb.Migrate{
		Url: "sfu-bad", Resume: []byte("res-mig"), DeadlineMs: 1000,
	}}})
	// Activity still arrives on sfu-a after rollback, proving old link stayed alive!
	sendEv(t, srvA, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_Activity{Activity: &qcs1pb.Activity{
		Seq: 1, DominantParticipantId: 2,
	}}})
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.activities) == 1 && cli.State() == StateAttached
	}, 2*time.Second, 5*time.Millisecond)

	// Migrate to healthy target completes make-before-break handover and closes old link.
	failTarget = false
	sendEv(t, srvA, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_Migrate{Migrate: &qcs1pb.Migrate{
		Url: "sfu-bad", Resume: []byte("res-mig2"), DeadlineMs: 2000,
	}}})
	var srvB *pipeFrameConn
	require.Eventually(t, func() bool {
		mu.Lock()
		srvB = srvConns["sfu-bad"]
		mu.Unlock()
		return srvB != nil
	}, 2*time.Second, 5*time.Millisecond)
	migReq := readReq(t, srvB)
	require.Equal(t, []byte("res-mig2"), migReq.GetAttach().GetResume().GetToken())
	require.Greater(t, migReq.GetAttach().GetGen(), uint32(1))
	sendEv(t, srvB, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_Attached{Attached: &qcs1pb.Attached{
		SessionId: "sess-1", Resume: []byte("res-2"), SelfParticipantId: 1, StateEpoch: 20, StateVer: 1,
	}}})
	oldClose := readReq(t, srvA)
	require.Equal(t, qcs1pb.CloseCode_CLOSE_CODE_LEAVE, oldClose.GetClose().GetCode())

	// RESUME_EXPIRED triggers TokenProvider refresh + cold Join.
	sendEv(t, srvB, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_Close{Close: &qcs1pb.Close{
		Code: qcs1pb.CloseCode_CLOSE_CODE_RESUME_EXPIRED,
	}}})
	var srvA2 *pipeFrameConn
	require.Eventually(t, func() bool {
		mu.Lock()
		s := srvConns["sfu-a"]
		mu.Unlock()
		if s != srvA {
			srvA2 = s
			return true
		}
		return false
	}, 2*time.Second, 5*time.Millisecond)
	refreshReq := readReq(t, srvA2)
	require.NotNil(t, refreshReq.GetAttach().GetJoin())
	sendEv(t, srvA2, &qcs1pb.SfuEvent{Payload: &qcs1pb.SfuEvent_Attached{Attached: &qcs1pb.Attached{
		SessionId: "sess-1", Resume: []byte("res-3"), SelfParticipantId: 1, StateEpoch: 30, StateVer: 1,
	}}})
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.attached) == 3
	}, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, cli.Leave(ctx, nil))
	require.Equal(t, StateClosed, cli.State())
	lis.mu.Lock()
	require.True(t, lis.closed)
	lis.mu.Unlock()
}

func TestGobwasWSAndQUICAndTCPDialers(t *testing.T) {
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
	srvTLS := &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}, MinVersion: tls.VersionTLS13}
	cliTLS := &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13}

	// WS echo test via gobwas/ws.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		conn, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer conn.Close()
		_, _ = ws.Upgrade(conn)
		_ = wsutil.WriteServerMessage(conn, ws.OpPing, []byte("p"))
		msg, _, rErr := wsutil.ReadClientData(conn)
		if rErr == nil {
			_ = wsutil.WriteServerBinary(conn, msg)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cc, err := DialWS(ctx, "ws://"+ln.Addr().String(), nil)
	require.NoError(t, err)
	defer cc.Close()
	require.NoError(t, cc.SendRequest(ctx, &qcs1pb.SfuRequest{Payload: &qcs1pb.SfuRequest_Close{Close: &qcs1pb.Close{Code: qcs1pb.CloseCode_CLOSE_CODE_LEAVE}}}))
	raw, err := cc.FrameConn().ReadFrame(ctx)
	require.NoError(t, err)
	got, err := UnmarshalRequest(raw)
	require.NoError(t, err)
	require.Equal(t, qcs1pb.CloseCode_CLOSE_CODE_LEAVE, got.GetClose().GetCode())

	// TCP ALPN "qcs1" dial.
	tln, err := tls.Listen("tcp", "127.0.0.1:0", CloneTLS(srvTLS, ALPN))
	require.NoError(t, err)
	defer tln.Close()
	go func() {
		conn, aErr := tln.Accept()
		if aErr != nil {
			return
		}
		defer conn.Close()
		tc := conn.(*tls.Conn)
		_ = tc.Handshake()
		<-ctx.Done()
	}()
	tcc, err := DialTCP(ctx, tln.Addr().String(), cliTLS)
	require.NoError(t, err)
	_ = tcc.Close()

	// QUIC ALPN "qcs1" dial.
	qln, err := quic.ListenAddr("127.0.0.1:0", CloneTLS(srvTLS, ALPN), &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer qln.Close()
	go func() {
		c, aErr := qln.Accept(ctx)
		if aErr == nil {
			_, _ = c.AcceptStream(ctx)
		}
	}()
	qcc, _, err := DialQUIC(ctx, qln.Addr().String(), cliTLS)
	require.NoError(t, err)
	_ = qcc.Close()
}
