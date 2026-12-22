package signalv2

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type staticToken string

func (t staticToken) Token(context.Context) ([]byte, error) { return []byte(t), nil }

type recListener struct {
	NopListener
	mu             sync.Mutex
	attached       []AttachedInfo
	states         []CallSnapshot
	sessionUpdates []*signalv2pb.SessionUpdate
	activities     []*signalv2pb.LiveState
	closedCode     signalv2pb.CloseCode
	closed         bool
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

func (l *recListener) OnSessionUpdate(u *signalv2pb.SessionUpdate) {
	l.mu.Lock()
	l.sessionUpdates = append(l.sessionUpdates, u)
	l.mu.Unlock()
}

func (l *recListener) OnLiveState(a *signalv2pb.LiveState) {
	l.mu.Lock()
	l.activities = append(l.activities, a)
	l.mu.Unlock()
}

func (l *recListener) OnClosed(c signalv2pb.CloseCode) {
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

func (p *pipeFrameConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	select {
	case b := <-p.in:
		out := reuseOrGrow(dst, len(b))
		copy(out, b)
		return out, nil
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

type funcConnector func(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error)

func (f funcConnector) Connect(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
	return f(ctx, target)
}

func sendEv(t *testing.T, fc ReliableConn, ev *signalv2pb.SfuEvent) {
	t.Helper()
	b, err := MarshalFrame(ev)
	require.NoError(t, err)
	require.NoError(t, fc.WriteFrame(context.Background(), b))
}

func readReq(t *testing.T, fc ReliableConn) *signalv2pb.SfuRequest {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	b, err := fc.ReadFrame(ctx, nil)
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
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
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
	sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
		SessionId:         "sess-1",
		ResumeToken:       []byte("res-1"),
		SelfParticipantId: 1,
		Epoch:             10,
		StateVersion:      1,
	}}})
	require.NoError(t, <-joinDone)
	require.Equal(t, StateAttached, cli.State())

	// Chunked CallState snapshot commits atomically.
	sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{CallState: &signalv2pb.CallState{
		Epoch: 10, Version: 1, IsSnapshot: true, ChunkIndex: 0, MoreChunks: true,
		ParticipantCount: &signalv2pb.ParticipantCount{Total: 2},
		Participants:     []*signalv2pb.Participant{{ParticipantId: 1, UserId: "alice", SessionId: "sess-1"}},
	}}})
	require.Equal(t, uint32(0), cli.Snapshot().Version)
	sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{CallState: &signalv2pb.CallState{
		Epoch: 10, Version: 1, IsSnapshot: true, ChunkIndex: 1, MoreChunks: false,
		Participants: []*signalv2pb.Participant{{ParticipantId: 2, UserId: "bob", SessionId: "sess-2"}},
	}}})
	require.Eventually(t, func() bool { return len(cli.Snapshot().Participants) == 2 }, 2*time.Second, 5*time.Millisecond)

	// Migrate to failing target rolls back to StateAttached on sfu-a.
	sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{Migrate: &signalv2pb.Migrate{
		Url: "sfu-bad", ResumeToken: []byte("res-mig"), DeadlineMs: 1000,
	}}})
	// LiveState still arrives on sfu-a after rollback, proving old link stayed alive!
	sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{LiveState: &signalv2pb.LiveState{
		Seq: 1, DominantSpeakerId: 2,
	}}})
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.activities) == 1 && cli.State() == StateAttached
	}, 2*time.Second, 5*time.Millisecond)

	// Migrate to healthy target completes make-before-break handover and closes old link.
	failTarget = false
	sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{Migrate: &signalv2pb.Migrate{
		Url: "sfu-bad", ResumeToken: []byte("res-mig2"), DeadlineMs: 2000,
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
	require.Greater(t, migReq.GetAttach().GetGeneration(), uint32(1))
	sendEv(t, srvB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
		SessionId: "sess-1", ResumeToken: []byte("res-2"), SelfParticipantId: 1, Epoch: 20, StateVersion: 1,
	}}})
	oldClose := readReq(t, srvA)
	require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_REPLACED, oldClose.GetClose().GetCode())

	// RESUME_EXPIRED triggers TokenProvider refresh + cold Join on the active
	// post-migration target ("sfu-bad"), not the retired source ("sfu-a").
	sendEv(t, srvB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{Close: &signalv2pb.Close{
		Code: signalv2pb.CloseCode_CLOSE_CODE_RESUME_EXPIRED,
	}}})
	var srvB2 *pipeFrameConn
	require.Eventually(t, func() bool {
		mu.Lock()
		s := srvConns["sfu-bad"]
		mu.Unlock()
		if s != srvB {
			srvB2 = s
			return true
		}
		return false
	}, 2*time.Second, 5*time.Millisecond)
	refreshReq := readReq(t, srvB2)
	require.NotNil(t, refreshReq.GetAttach().GetJoin())
	sendEv(t, srvB2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
		SessionId: "sess-1", ResumeToken: []byte("res-3"), SelfParticipantId: 1, Epoch: 30, StateVersion: 1,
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
	require.NoError(t, cc.SendRequest(ctx, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Close{Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_LEAVE}}}))
	raw, err := cc.ReliableConn().ReadFrame(ctx, nil)
	require.NoError(t, err)
	got, err := UnmarshalRequest(raw)
	require.NoError(t, err)
	require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_LEAVE, got.GetClose().GetCode())

	// TCP ALPN "stream-sfu-v2" dial.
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

	// QUIC ALPN "stream-sfu-v2" dial.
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

func TestCallStateStoreCapsAndMutationIsolation(t *testing.T) {
	s := NewCallStateStore()

	// Exceeding maxPendingChunks discards the pending buffer cleanly.
	for i := uint32(0); i < maxPendingChunks; i++ {
		committed, _ := s.Apply(&signalv2pb.CallState{
			Epoch: 1, Version: 1, IsSnapshot: true,
			ChunkIndex: i, MoreChunks: true,
		})
		require.False(t, committed)
	}
	committed, _ := s.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		ChunkIndex: maxPendingChunks, MoreChunks: false,
	})
	require.False(t, committed)
	require.Equal(t, uint32(0), s.Version())

	// Next chunk-0 snapshot commits normally after discard.
	inMeta := &signalv2pb.ParticipantMetadata{Name: "alice", Roles: []string{"user"}}
	inTrack := &signalv2pb.Track{TrackId: 1, Muted: false}
	committed, _ = s.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 2, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{
			ParticipantId: 1,
			UserId:        "u1",
			SessionId:     "s1",
			Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{inTrack}},
			Metadata:      inMeta,
		}},
	})
	require.True(t, committed)

	// Mutating input protobufs after Apply does not affect stored state.
	inMeta.Name = "mutated-input"
	inTrack.Muted = true
	p, ok := s.Participant(1)
	require.True(t, ok)
	require.Equal(t, "alice", p.Metadata.Name)
	require.False(t, p.Tracks[0].Muted)

	// Mutating views returned by Participant, ParticipantBySession, and Snapshot does not affect stored state.
	p.Metadata.Name = "mutated-read"
	p.Tracks[0].Muted = true
	p2, ok := s.ParticipantBySession("s1")
	require.True(t, ok)
	require.Equal(t, "alice", p2.Metadata.Name)
	require.False(t, p2.Tracks[0].Muted)
	p2.Metadata.Name = "mutated-session"
	snap := s.Snapshot()
	require.Len(t, snap.Participants, 1)
	require.Equal(t, "alice", snap.Participants[0].Metadata.Name)

	// Nil metadata leaves existing metadata unchanged; empty ParticipantMetadata clears it.
	committed, _ = s.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 3,
		Participants: []*signalv2pb.Participant{{ParticipantId: 1}},
	})
	require.True(t, committed)
	p, ok = s.Participant(1)
	require.True(t, ok)
	require.NotNil(t, p.Metadata)
	require.Equal(t, "alice", p.Metadata.Name)

	committed, _ = s.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 4,
		Participants: []*signalv2pb.Participant{{
			ParticipantId: 1,
			Tracks:        &signalv2pb.TrackList{},
			Metadata:      &signalv2pb.ParticipantMetadata{},
		}},
	})
	require.True(t, committed)
	p, ok = s.Participant(1)
	require.True(t, ok)
	require.Nil(t, p.Metadata)
	require.Nil(t, p.Tracks)

	// Exceeding maxTrackedParticipants marks truncated and stops adding new entries,
	// while still updating existing participants.
	const batch = 250
	for base := uint32(1); base <= maxTrackedParticipants+10; base += batch {
		var ps []*signalv2pb.Participant
		for i := range uint32(batch) {
			id := base + i
			if id > maxTrackedParticipants+10 {
				break
			}
			ps = append(ps, &signalv2pb.Participant{ParticipantId: id, UserId: "u"})
		}
		committed, _ = s.Apply(&signalv2pb.CallState{
			Epoch: 1, Version: 10 + base,
			Participants: ps,
		})
		require.True(t, committed)
	}
	snap = s.Snapshot()
	require.True(t, snap.Truncated)
	require.Len(t, snap.Participants, maxTrackedParticipants)
	_, exists := s.Participant(maxTrackedParticipants + 1)
	require.False(t, exists)
	committed, _ = s.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: maxTrackedParticipants + 100,
		Participants: []*signalv2pb.Participant{{ParticipantId: 1, Backstage: true}},
	})
	require.True(t, committed)
	updated, ok := s.Participant(1)
	require.True(t, ok)
	require.True(t, updated.Backstage)
}

func TestDefaultConnectorTargetValidation(t *testing.T) {
	invalid := []string{
		"",
		"http://example.com:8080/signalv2",
		"https://example.com/signalv2",
		"file:///etc/passwd",
		"ftp://example.com:21",
		"javascript://alert(1)",
		"wss:///nohost",
		"ws://:8080/signalv2",
		"example.com",
		":443",
		"::1:443",
		"example.com:443/path",
		"example.com:443?q=1",
		"example.com:443 bad",
	}
	for _, tc := range invalid {
		_, _, _, _, err := parseConnectorTarget(tc, "/signal/v2")
		require.Error(t, err, "expected error for %q", tc)
	}

	hp, host, wsURL, wsOnly, err := parseConnectorTarget("[::1]:8443", "custom")
	require.NoError(t, err)
	require.Equal(t, "[::1]:8443", hp)
	require.Equal(t, "::1", host)
	require.Equal(t, "wss://[::1]:8443/custom", wsURL)
	require.False(t, wsOnly)

	hp, host, wsURL, wsOnly, err = parseConnectorTarget("wss://[::1]:8443/signalv2", "/ignored")
	require.NoError(t, err)
	require.Equal(t, "[::1]:8443", hp)
	require.Equal(t, "::1", host)
	require.Equal(t, "wss://[::1]:8443/signalv2", wsURL)
	require.False(t, wsOnly)

	hp, host, wsURL, wsOnly, err = parseConnectorTarget("wss://sfu.example.com/signalv2", "/signal/v2")
	require.NoError(t, err)
	require.Equal(t, "sfu.example.com:443", hp)
	require.Equal(t, "sfu.example.com", host)
	require.Equal(t, "wss://sfu.example.com/signalv2", wsURL)
	require.False(t, wsOnly)

	hp, host, wsURL, wsOnly, err = parseConnectorTarget("ws://[::1]/signalv2", "/signal/v2")
	require.NoError(t, err)
	require.Equal(t, "[::1]:80", hp)
	require.Equal(t, "::1", host)
	require.Equal(t, "ws://[::1]/signalv2", wsURL)
	require.True(t, wsOnly)

	// Migrate URL validation prevents non-ws/wss schemes and TLS downgrade.
	require.True(t, isValidMigrateURL("wss://a:443", ""))
	require.True(t, isValidMigrateURL("wss://a:443", "sfu-b"))
	require.True(t, isValidMigrateURL("wss://a:443", "wss://[::1]:443/signalv2"))
	require.True(t, isValidMigrateURL("ws://a:8080/signalv2", "ws://b:8080/signalv2"))
	require.False(t, isValidMigrateURL("wss://a:443", "ws://b:8080/signalv2"))
	require.False(t, isValidMigrateURL("a:443", "ws://b:8080/signalv2"))
	require.False(t, isValidMigrateURL("wss://a:443", "http://b:8080/signalv2"))
	require.False(t, isValidMigrateURL("wss://a:443", "file:///etc/passwd"))
}

func TestLeaveRacesWithJoinMigrateAndReconnect(t *testing.T) {
	// 1. Leave mid-Join cancels the dial context and never fires OnAttached.
	t.Run("LeaveMidJoin", func(t *testing.T) {
		lis := &recListener{}
		dialStarted := make(chan struct{})
		cli := NewClient(ClientConfig{
			URL:      "sfu-a",
			Tokens:   staticToken("jwt"),
			Listener: lis,
			Connector: funcConnector(func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
				close(dialStarted)
				<-ctx.Done()
				return nil, nil, ctx.Err()
			}),
		})
		joinErr := make(chan error, 1)
		go func() { joinErr <- cli.Join(context.Background()) }()
		<-dialStarted
		require.NoError(t, cli.Leave(context.Background(), nil))
		require.ErrorIs(t, <-joinErr, ErrClosed)
		lis.mu.Lock()
		require.Empty(t, lis.attached)
		require.True(t, lis.closed)
		require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_LEAVE, lis.closedCode)
		lis.mu.Unlock()
	})

	// 2. Leave mid-Migrate cancels handover, closes late link, never fires OnAttached after OnClosed.
	t.Run("LeaveMidMigrate", func(t *testing.T) {
		lis := &recListener{}
		srvACh := make(chan *pipeFrameConn, 1)
		migStarted := make(chan struct{})
		releaseMig := make(chan struct{})
		var lateCli *pipeFrameConn

		cli := NewClient(ClientConfig{
			URL:      "sfu-a",
			Tokens:   staticToken("jwt"),
			Listener: lis,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				c, s := newPipePair()
				if target == "sfu-a" {
					srvACh <- s
					return c, nil, nil
				}
				lateCli = c
				close(migStarted)
				<-releaseMig
				if b, err := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
					SessionId: "sess-late", SelfParticipantId: 1, Epoch: 2, StateVersion: 1,
				}}}); err == nil {
					_ = s.WriteFrame(context.Background(), b)
				}
				return c, nil, nil
			}),
		})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		joinErr := make(chan error, 1)
		go func() { joinErr <- cli.Join(ctx) }()
		srvA := <-srvACh
		_ = readReq(t, srvA)
		sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
			SessionId: "sess-1", ResumeToken: []byte("r1"), SelfParticipantId: 1, Epoch: 1, StateVersion: 1,
		}}})
		require.NoError(t, <-joinErr)

		sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{Migrate: &signalv2pb.Migrate{
			Url: "sfu-b", ResumeToken: []byte("r2"), DeadlineMs: 2000,
		}}})
		<-migStarted

		leaveDone := make(chan error, 1)
		go func() { leaveDone <- cli.Leave(ctx, nil) }()
		require.Eventually(t, func() bool { return cli.State() == StateClosed }, time.Second, 5*time.Millisecond)
		close(releaseMig)
		require.NoError(t, <-leaveDone)
		require.NotNil(t, lateCli)
		select {
		case <-lateCli.off:
		default:
			t.Fatal("late migrate link was not closed")
		}
		lis.mu.Lock()
		require.Len(t, lis.attached, 1)
		lis.mu.Unlock()
	})

	// 3. Leave mid-Reconnect closes late link and never fires OnAttached after OnClosed.
	t.Run("LeaveMidReconnect", func(t *testing.T) {
		lis := &recListener{}
		srvACh := make(chan *pipeFrameConn, 1)
		var mu sync.Mutex
		attempt := 0
		recStarted := make(chan struct{})
		releaseRec := make(chan struct{})
		var lateCli *pipeFrameConn

		cli := NewClient(ClientConfig{
			URL:              "sfu-a",
			Tokens:           staticToken("jwt"),
			Listener:         lis,
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       10 * time.Millisecond,
			Connector: funcConnector(func(_ context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
				mu.Lock()
				attempt++
				cur := attempt
				mu.Unlock()
				c, s := newPipePair()
				if cur == 1 {
					srvACh <- s
					return c, nil, nil
				}
				lateCli = c
				close(recStarted)
				<-releaseRec
				if b, err := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
					SessionId: "sess-late-rec", SelfParticipantId: 1, Epoch: 2, StateVersion: 1,
				}}}); err == nil {
					_ = s.WriteFrame(context.Background(), b)
				}
				return c, nil, nil
			}),
		})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		joinErr := make(chan error, 1)
		go func() { joinErr <- cli.Join(ctx) }()
		srvA := <-srvACh
		_ = readReq(t, srvA)
		sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
			SessionId: "sess-1", ResumeToken: []byte("r1"), SelfParticipantId: 1, Epoch: 1, StateVersion: 1,
		}}})
		require.NoError(t, <-joinErr)

		// Trigger reconnect via DRAIN close code.
		sendEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{Close: &signalv2pb.Close{
			Code: signalv2pb.CloseCode_CLOSE_CODE_DRAIN,
		}}})
		<-recStarted

		leaveDone := make(chan error, 1)
		go func() { leaveDone <- cli.Leave(ctx, nil) }()
		require.Eventually(t, func() bool { return cli.State() == StateClosed }, time.Second, 5*time.Millisecond)
		close(releaseRec)
		require.NoError(t, <-leaveDone)
		require.NotNil(t, lateCli)
		select {
		case <-lateCli.off:
		default:
			t.Fatal("late reconnect link was not closed")
		}
		lis.mu.Lock()
		require.Len(t, lis.attached, 1)
		lis.mu.Unlock()
	})
}

func TestGobwasWSControlFrameCapAndReadDeadlineReset(t *testing.T) {
	// Consecutive ping flood hits maxConsecutiveControlFrames.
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
		go func() { _, _ = io.Copy(io.Discard, conn) }()
		for range maxConsecutiveControlFrames + 2 {
			if wErr := wsutil.WriteServerMessage(conn, ws.OpPing, []byte("p")); wErr != nil {
				return
			}
		}
		<-time.After(time.Second)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cc, err := DialWS(ctx, "ws://"+ln.Addr().String(), nil)
	require.NoError(t, err)
	defer cc.Close()
	_, err = cc.ReliableConn().ReadFrame(ctx, nil)
	require.ErrorContains(t, err, "control frames")

	// WithReadDeadline clears poisoned deadline after timeout so a subsequent read succeeds.
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	tCtx, tCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer tCancel()
	_, err = WithReadDeadline(tCtx, c1.SetReadDeadline, func() { _ = c1.SetReadDeadline(time.Time{}) }, func() ([]byte, error) {
		buf := make([]byte, 4)
		_, rErr := c1.Read(buf)
		return buf, rErr
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	go func() { _, _ = c2.Write([]byte("ping")) }()
	got, err := WithReadDeadline(context.Background(), c1.SetReadDeadline, func() { _ = c1.SetReadDeadline(time.Time{}) }, func() ([]byte, error) {
		buf := make([]byte, 4)
		_, rErr := c1.Read(buf)
		return buf, rErr
	})
	require.NoError(t, err)
	require.Equal(t, []byte("ping"), got)
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func BenchmarkWriteVarintFrame(b *testing.B) {
	payload := make([]byte, 200)
	b.ReportAllocs()
	for b.Loop() {
		if err := WriteVarintFrame(discardWriter{}, payload); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadVarintFrame(b *testing.B) {
	var wire bytes.Buffer
	if err := WriteVarintFrame(&wire, make([]byte, 200)); err != nil {
		b.Fatal(err)
	}
	raw := wire.Bytes()
	sr := bytes.NewReader(raw)
	br := bufio.NewReaderSize(sr, 4096)
	dst := make([]byte, 0, 512)
	b.ReportAllocs()
	for b.Loop() {
		sr.Reset(raw)
		br.Reset(sr)
		if _, err := ReadVarintFrame(br, dst[:0]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMarshalFrameInto(b *testing.B) {
	req := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Close{
		Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_LEAVE},
	}}
	var dst [256]byte
	b.ReportAllocs()
	for b.Loop() {
		if _, err := MarshalFrameInto(dst[:0], req); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCallStateStoreResolveSSRC(t *testing.T) {
	s := NewCallStateStore()
	if _, ok := s.ResolveSSRC(0); ok {
		t.Fatal("expected ssrc 0 to miss")
	}
	if _, ok := s.ResolveSSRC(1001); ok {
		t.Fatal("expected empty store to miss")
	}

	snap := &signalv2pb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*signalv2pb.Participant{
			{
				ParticipantId: 1,
				UserId:        "u1",
				SessionId:     "s1",
				Tracks: &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{
					{
						TrackId:   10,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_AUDIO,
						Layers:    []*signalv2pb.Layer{{Ssrc: 1001, RtxSsrc: 2001}},
					},
					{
						TrackId:   20,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO,
						Layers: []*signalv2pb.Layer{
							{Ssrc: 3001, RtxSsrc: 4001},
							{Ssrc: 3002},
						},
					},
				}},
			},
		},
	}
	if committed, _ := s.Apply(snap); !committed {
		t.Fatal("snapshot did not commit")
	}
	if _, ok := s.ResolveSSRC(0); ok {
		t.Fatal("expected ssrc 0 to miss after snapshot")
	}
	if r, ok := s.ResolveSSRC(1001); !ok || r != (TrackRoute{ParticipantID: 1, TrackID: 10, LayerIndex: 0, IsRTX: false}) {
		t.Fatalf("unexpected route for 1001: %+v ok=%v", r, ok)
	}
	if r, ok := s.ResolveSSRC(2001); !ok || r != (TrackRoute{ParticipantID: 1, TrackID: 10, LayerIndex: 0, IsRTX: true}) {
		t.Fatalf("unexpected route for 2001: %+v ok=%v", r, ok)
	}
	if r, ok := s.ResolveSSRC(3002); !ok || r != (TrackRoute{ParticipantID: 1, TrackID: 20, LayerIndex: 1, IsRTX: false}) {
		t.Fatalf("unexpected route for 3002: %+v ok=%v", r, ok)
	}
	if r, ok := s.ResolveSSRC(4001); !ok || !r.IsRTX {
		t.Fatalf("unexpected route for 4001: %+v ok=%v", r, ok)
	}

	// Metadata-only delta preserves SSRC routes.
	if committed, _ := s.Apply(&signalv2pb.CallState{
		Epoch:   1,
		Version: 2,
		Participants: []*signalv2pb.Participant{
			{ParticipantId: 1, Backstage: true},
		},
	}); !committed {
		t.Fatal("metadata delta did not commit")
	}
	if _, ok := s.ResolveSSRC(1001); !ok {
		t.Fatal("metadata delta dropped route")
	}

	// Empty TrackList clears routes.
	if committed, _ := s.Apply(&signalv2pb.CallState{
		Epoch:   1,
		Version: 3,
		Participants: []*signalv2pb.Participant{
			{ParticipantId: 1, Tracks: &signalv2pb.TrackList{}},
		},
	}); !committed {
		t.Fatal("clear tracks delta did not commit")
	}
	if _, ok := s.ResolveSSRC(1001); ok {
		t.Fatal("expected route cleared on empty TrackList")
	}
	if _, ok := s.ResolveSSRC(3002); ok {
		t.Fatal("expected video route cleared on empty TrackList")
	}

	// New-epoch snapshot repopulates, then removal clears.
	if committed, epochChanged := s.Apply(&signalv2pb.CallState{
		Epoch:      2,
		Version:    1,
		IsSnapshot: true,
		Participants: []*signalv2pb.Participant{
			{
				ParticipantId: 2,
				UserId:        "u2",
				Tracks: &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{
					{
						TrackId:   5,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_AUDIO,
						Layers:    []*signalv2pb.Layer{{Ssrc: 5005}},
					},
				}},
			},
		},
	}); !committed || !epochChanged {
		t.Fatalf("expected committed epoch change: committed=%v epochChanged=%v", committed, epochChanged)
	}
	if r, ok := s.ResolveSSRC(5005); !ok || r.ParticipantID != 2 {
		t.Fatalf("unexpected route for 5005: %+v ok=%v", r, ok)
	}
	if committed, _ := s.Apply(&signalv2pb.CallState{
		Epoch:                 2,
		Version:               2,
		RemovedParticipantIds: []uint32{2},
	}); !committed {
		t.Fatal("remove delta did not commit")
	}
	if _, ok := s.ResolveSSRC(5005); ok {
		t.Fatal("expected removed participant route cleared")
	}
}

func BenchmarkResolveSSRC(b *testing.B) {
	s := NewCallStateStore()
	s.Apply(&signalv2pb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*signalv2pb.Participant{
			{
				ParticipantId: 1,
				UserId:        "u1",
				Tracks: &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{
					{
						TrackId:   10,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_AUDIO,
						Layers:    []*signalv2pb.Layer{{Ssrc: 1001, RtxSsrc: 2001}},
					},
				}},
			},
		},
	})
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := s.ResolveSSRC(1001); !ok {
			b.Fatal("missing route")
		}
	}
}

func TestCallStateStoreInboundTracksRemapping(t *testing.T) {
	s := NewCallStateStore()
	// Seed CallState publisher SSRC 1001 -> participant 1, track 10.
	s.Apply(&signalv2pb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{
			ParticipantId: 1,
			UserId:        "alice",
			Tracks: &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{
				TrackId: 10,
				Layers:  []*signalv2pb.Layer{{Ssrc: 1001, RtxSsrc: 2001}},
			}}},
		}},
	})

	// Initial snapshot overrides SSRC 1001 with receiver slot 1.
	if !s.ApplyInboundTracks(1, &signalv2pb.InboundTracks{
		IsSnapshot: true,
		Tracks: []*signalv2pb.InboundTrack{
			{ReceiverId: 1, ParticipantId: 1, TrackId: 10, Ssrc: 1001, RtxSsrc: 2001},
			{ReceiverId: 2, ParticipantId: 3, TrackId: 30, Ssrc: 3001},
		},
	}) {
		t.Fatal("expected ApplyInboundTracks to report change")
	}
	if r, ok := s.ResolveSSRC(1001); !ok || r != (TrackRoute{ParticipantID: 1, TrackID: 10, ReceiverID: 1}) {
		t.Fatalf("unexpected route for 1001: %+v ok=%v", r, ok)
	}
	if r, ok := s.ResolveSSRC(2001); !ok || r != (TrackRoute{ParticipantID: 1, TrackID: 10, ReceiverID: 1, IsRTX: true}) {
		t.Fatalf("unexpected rtx route for 2001: %+v ok=%v", r, ok)
	}

	// Incremental remap: receiver 1 switches from Alice (1/10) to Bob (2/20) on same SSRC 1001.
	s.ApplyInboundTracks(0, &signalv2pb.InboundTracks{
		Tracks: []*signalv2pb.InboundTrack{
			{ReceiverId: 1, ParticipantId: 2, TrackId: 20, Paused: true, Ssrc: 1001, RtxSsrc: 2001},
		},
	})
	if r, ok := s.ResolveSSRC(1001); !ok || r != (TrackRoute{ParticipantID: 2, TrackID: 20, ReceiverID: 1}) {
		t.Fatalf("expected remapped route to Bob, got %+v ok=%v", r, ok)
	}
	if tr, ok := s.InboundTrack(1); !ok || !tr.Paused || tr.ParticipantID != 2 || tr.TrackID != 20 {
		t.Fatalf("unexpected inbound track 1: %+v ok=%v", tr, ok)
	}

	// Changing SSRC on receiver 1 evicts old SSRC override (falling back to CallState for 1001).
	s.ApplyInboundTracks(0, &signalv2pb.InboundTracks{
		Tracks: []*signalv2pb.InboundTrack{
			{ReceiverId: 1, ParticipantId: 2, TrackId: 20, Ssrc: 4001},
		},
	})
	if r, ok := s.ResolveSSRC(4001); !ok || r != (TrackRoute{ParticipantID: 2, TrackID: 20, ReceiverID: 1}) {
		t.Fatalf("expected new SSRC 4001 bound to Bob, got %+v ok=%v", r, ok)
	}
	if r, ok := s.ResolveSSRC(1001); !ok || r.ReceiverID != 0 || r.ParticipantID != 1 {
		t.Fatalf("expected 1001 to fall back to CallState, got %+v ok=%v", r, ok)
	}

	// Remove receiver 2 via removed_receiver_ids; list stays sorted.
	s.ApplyInboundTracks(0, &signalv2pb.InboundTracks{RemovedReceiverIds: []uint32{2}})
	if _, ok := s.ResolveSSRC(3001); ok {
		t.Fatal("expected removed receiver 2 SSRC evicted")
	}
	if got := s.InboundTracks(); len(got) != 1 || got[0].ReceiverID != 1 {
		t.Fatalf("unexpected inbound tracks: %+v", got)
	}

	// Unbind via zero participant_id/track_id deletes the slot.
	s.ApplyInboundTracks(0, &signalv2pb.InboundTracks{
		Tracks: []*signalv2pb.InboundTrack{{ReceiverId: 1}},
	})
	if len(s.InboundTracks()) != 0 {
		t.Fatalf("expected empty inbound tracks after unbind, got %+v", s.InboundTracks())
	}

	// Attached(epoch: 2, session_update) followed by CallState(epoch: 2) preserves bindings.
	s.ApplyInboundTracks(2, &signalv2pb.InboundTracks{
		IsSnapshot: true,
		Tracks:     []*signalv2pb.InboundTrack{{ReceiverId: 5, ParticipantId: 9, TrackId: 1, Ssrc: 9001}},
	})
	s.Apply(&signalv2pb.CallState{Epoch: 2, Version: 1, IsSnapshot: true})
	if r, ok := s.ResolveSSRC(9001); !ok || r.ReceiverID != 5 {
		t.Fatalf("expected same-epoch CallState to preserve inbound binding, got %+v ok=%v", r, ok)
	}

	// Epoch jump in CallState clears inbound bindings from old epoch.
	s.Apply(&signalv2pb.CallState{Epoch: 3, Version: 1, IsSnapshot: true})
	if len(s.InboundTracks()) != 0 {
		t.Fatalf("expected epoch jump to clear inbound bindings, got %+v", s.InboundTracks())
	}
	if _, ok := s.ResolveSSRC(9001); ok {
		t.Fatal("expected 9001 cleared on epoch jump")
	}

	// Empty snapshot clears all.
	s.ApplyInboundTracks(3, &signalv2pb.InboundTracks{
		IsSnapshot: true,
		Tracks:     []*signalv2pb.InboundTrack{{ReceiverId: 1, ParticipantId: 2, TrackId: 3, Ssrc: 5555}},
	})
	s.ApplyInboundTracks(3, &signalv2pb.InboundTracks{IsSnapshot: true})
	if len(s.InboundTracks()) != 0 {
		t.Fatalf("expected empty snapshot to clear all bindings, got %+v", s.InboundTracks())
	}
}

func sendMockEv(t *testing.T, p *pipeFrameConn, ev *signalv2pb.SfuEvent) {
	t.Helper()
	b, err := MarshalFrameInto(nil, ev)
	require.NoError(t, err)
	require.NoError(t, p.WriteFrame(context.Background(), b))
}

func readMockReq(t *testing.T, p *pipeFrameConn) *signalv2pb.SfuRequest {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	b, err := p.ReadFrame(ctx, nil)
	require.NoError(t, err)
	req, err := UnmarshalRequest(b)
	require.NoError(t, err)
	return req
}

type orderedLeaveOnAttachedListener struct {
	NopListener
	client *Client
	done   chan struct{}
	mu     sync.Mutex
	events []string
}

func (l *orderedLeaveOnAttachedListener) OnAttached(AttachedInfo) {
	l.mu.Lock()
	l.events = append(l.events, "attached")
	l.mu.Unlock()
	_ = l.client.Leave(context.Background(), nil)
	close(l.done)
}

func (l *orderedLeaveOnAttachedListener) OnSessionUpdate(*signalv2pb.SessionUpdate) {
	l.mu.Lock()
	l.events = append(l.events, "session_update")
	l.mu.Unlock()
}

func (l *orderedLeaveOnAttachedListener) OnStateChanged(CallSnapshot) {
	l.mu.Lock()
	l.events = append(l.events, "state")
	l.mu.Unlock()
}

func (l *orderedLeaveOnAttachedListener) OnClosed(signalv2pb.CloseCode) {
	l.mu.Lock()
	l.events = append(l.events, "closed")
	l.mu.Unlock()
}

func TestLeaveFromOnAttachedAndPreAttachedIsolation(t *testing.T) {
	// Leave from OnAttached must not deadlock and must abort OnSessionUpdate and staged snapshots.
	conn, srv := newPipePair()
	lis := &orderedLeaveOnAttachedListener{done: make(chan struct{})}
	cli := NewClient(ClientConfig{
		URL:     "sfu-a:443",
		CallCID: "call-1",
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return conn, nil, nil
		}),
		Tokens:   staticToken("jwt"),
		Listener: lis,
	})
	lis.client = cli
	mockErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := srv.ReadFrame(ctx, nil); err != nil {
			mockErr <- fmt.Errorf("read attach: %w", err)
			return
		}
		for _, ev := range []*signalv2pb.SfuEvent{
			{Payload: &signalv2pb.SfuEvent_CallState{CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{{ParticipantId: 1, UserId: "u1"}},
			}}},
			{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
				SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1,
				SessionUpdate: &signalv2pb.SessionUpdate{},
			}}},
		} {
			b, err := MarshalFrameInto(nil, ev)
			if err != nil {
				mockErr <- err
				return
			}
			if err := srv.WriteFrame(ctx, b); err != nil {
				mockErr <- err
				return
			}
		}
		mockErr <- nil
	}()
	joinDone := make(chan error, 1)
	go func() { joinDone <- cli.Join(context.Background()) }()
	select {
	case err := <-joinDone:
		if err != nil && !errors.Is(err, ErrClosed) {
			t.Fatalf("unexpected join err: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Leave from OnAttached deadlocked")
	}
	require.NoError(t, <-mockErr)
	select {
	case <-lis.done:
	case <-time.After(2 * time.Second):
		t.Fatal("OnAttached callback did not finish")
	}
	lis.mu.Lock()
	require.Equal(t, []string{"attached", "closed"}, lis.events)
	lis.mu.Unlock()
	require.Empty(t, cli.Snapshot().Participants)
}

func TestStateStoreZeroSSRCInheritZeroVerAndPauseOnly(t *testing.T) {
	s := NewCallStateStore()
	s.Apply(&signalv2pb.CallState{
		Epoch:      1,
		Version:    5,
		IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{
			ParticipantId: 10,
			UserId:        "alice",
			Tracks: &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{
				TrackId: 2,
				Layers:  []*signalv2pb.Layer{{Ssrc: 7001, RtxSsrc: 7002}},
			}}},
		}},
	})
	// Zero-version delta must not roll back version 5.
	if ok, _ := s.Apply(&signalv2pb.CallState{Epoch: 1, Version: 0}); ok || s.Version() != 5 {
		t.Fatalf("expected version 0 delta rejected, got ok=%v ver=%d", ok, s.Version())
	}
	// InboundTrack with ssrc=0 inherits publisher layer SSRCs and attaches ReceiverID.
	if !s.ApplyInboundTracks(1, &signalv2pb.InboundTracks{
		IsSnapshot: true,
		Tracks:     []*signalv2pb.InboundTrack{{ReceiverId: 7, ParticipantId: 10, TrackId: 2}},
	}) {
		t.Fatal("expected inbound change to mark routes dirty")
	}
	if r, ok := s.ResolveSSRC(7001); !ok || r != (TrackRoute{ParticipantID: 10, TrackID: 2, ReceiverID: 7}) {
		t.Fatalf("expected inherited route 7001 -> receiver 7, got %+v ok=%v", r, ok)
	}
	if r, ok := s.ResolveSSRC(7002); !ok || r != (TrackRoute{ParticipantID: 10, TrackID: 2, ReceiverID: 7, IsRTX: true}) {
		t.Fatalf("expected inherited rtx route 7002 -> receiver 7, got %+v ok=%v", r, ok)
	}
	// Pause-only update must NOT trigger route rebuild (returns false).
	if s.ApplyInboundTracks(0, &signalv2pb.InboundTracks{
		Tracks: []*signalv2pb.InboundTrack{{ReceiverId: 7, ParticipantId: 10, TrackId: 2, Paused: true}},
	}) {
		t.Fatal("expected pause-only update to skip route rebuild")
	}
	if tr, ok := s.InboundTrack(7); !ok || !tr.Paused {
		t.Fatalf("expected paused=true stored, got %+v ok=%v", tr, ok)
	}
	// ApplyAttached with new epoch wipes stale participants and routes atomically.
	s.ApplyAttached(2, nil)
	if _, ok := s.ResolveSSRC(7001); ok || s.Epoch() != 2 || len(s.Snapshot().Participants) != 0 {
		t.Fatalf("expected epoch jump in ApplyAttached to wipe state, epoch=%d", s.Epoch())
	}
}

func TestSubscribeBeforeJoinEmptyReplayAndFailedMigrateIsolation(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	conns := []*pipeFrameConn{c1, c2}
	idx := 0
	var mu sync.Mutex
	lis := &recListener{}
	cli := NewClient(ClientConfig{
		URL:     "sfu-a:443",
		CallCID: "call-1",
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			mu.Lock()
			defer mu.Unlock()
			if idx >= len(conns) {
				return nil, nil, ErrUnavailable
			}
			c := conns[idx]
			idx++
			return c, nil, nil
		}),
		Tokens:   staticToken("jwt"),
		Listener: lis,
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Caller-owned subscription mutated after Subscribe must not affect wire/replay.
	sub := &signalv2pb.TrackSubscription{ParticipantId: 7, TrackId: 1, Width: 640}
	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{sub}))
	sub.Width = 1920

	s1Err := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := s1.ReadFrame(ctx, nil); err != nil {
			s1Err <- err
			return
		}
		for _, ev := range []*signalv2pb.SfuEvent{
			{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
				SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1,
			}}},
			{Payload: &signalv2pb.SfuEvent_CallState{CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{{ParticipantId: 7, UserId: "p7", SessionId: "sess-p7"}},
			}}},
		} {
			b, err := MarshalFrameInto(nil, ev)
			if err != nil {
				s1Err <- err
				return
			}
			if err := s1.WriteFrame(ctx, b); err != nil {
				s1Err <- err
				return
			}
		}
		s1Err <- nil
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.NoError(t, <-s1Err)
	// Subscribe sent before Join MUST arrive on first attachment with isolated Width=640.
	subReq := readMockReq(t, s1)
	got := subReq.GetSubscribe().GetSubscriptions()
	require.Len(t, got, 1)
	require.Equal(t, uint32(640), got[0].Width)

	// Failed migration sending pre-Attached CallState(epoch:99) must NOT corrupt epoch 1 state.
	resumeSeen := make(chan struct{})
	s2Err := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := s2.ReadFrame(ctx, nil); err != nil {
			s2Err <- err
			return
		}
		close(resumeSeen)
		for _, ev := range []*signalv2pb.SfuEvent{
			{Payload: &signalv2pb.SfuEvent_CallState{CallState: &signalv2pb.CallState{
				Epoch: 99, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{{ParticipantId: 99, UserId: "ghost"}},
			}}},
			{Payload: &signalv2pb.SfuEvent_Close{Close: &signalv2pb.Close{
				Code: signalv2pb.CloseCode_CLOSE_CODE_UNAVAILABLE,
			}}},
		} {
			b, err := MarshalFrameInto(nil, ev)
			if err != nil {
				s2Err <- err
				return
			}
			if err := s2.WriteFrame(ctx, b); err != nil {
				s2Err <- err
				return
			}
		}
		s2Err <- nil
	}()
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{Migrate: &signalv2pb.Migrate{
		Url: "sfu-b:443", DeadlineMs: 1000,
	}}})
	select {
	case <-resumeSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("candidate did not receive Resume")
	}
	require.NoError(t, <-s2Err)
	select {
	case <-c2.off:
	case <-time.After(2 * time.Second):
		t.Fatal("failed candidate link was not closed")
	}
	require.Eventually(t, func() bool {
		return cli.State() == StateAttached
	}, 2*time.Second, 10*time.Millisecond)
	// Confirm the source link remains active after rollback.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{LiveState: &signalv2pb.LiveState{
		Seq: 1, DominantSpeakerId: 7,
	}}})
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.activities) == 1
	}, 2*time.Second, 10*time.Millisecond)
	snap := cli.Snapshot()
	require.Equal(t, uint32(1), snap.Epoch)
	require.Len(t, snap.Participants, 1)
	require.Equal(t, "p7", snap.Participants[0].UserID)
}

func testQUICCert(t *testing.T) (*tls.Config, *tls.Config) {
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
	srv := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		NextProtos:   []string{ALPN},
		MinVersion:   tls.VersionTLS13,
	}
	cli := &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{ALPN},
		MinVersion:         tls.VersionTLS13,
	}
	return srv, cli
}

type leaveOnStatsSink struct {
	cli  *Client
	done chan error
	once sync.Once
}

func (s *leaveOnStatsSink) OnRTP([]byte)         {}
func (s *leaveOnStatsSink) OnRTCP([]rtcp.Packet) {}
func (s *leaveOnStatsSink) OnStats(quicmedia.StatsSnapshot) {
	s.once.Do(func() {
		s.done <- s.cli.Leave(context.Background(), &quicmedia.StatsReport{Seq: 9})
	})
}

func TestLeaveInsideMediaCallbackAndFinalStatsDelivery(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)
	qln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer qln.Close()

	srvFinalCh := make(chan quicmedia.StatsReport, 1)
	testFinalCh := make(chan quicmedia.StatsReport, 1)
	triggerStats := make(chan struct{}, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		qc, aErr := qln.Accept(ctx)
		if aErr != nil {
			return
		}
		defer qc.CloseWithError(0, "done")
		st, sErr := qc.AcceptStream(ctx)
		if sErr != nil {
			return
		}
		mc := quicmedia.NewConn(qc)
		defer mc.Close()
		ss := &recStatsSink{finalCh: srvFinalCh}
		mc.SetSink(ss, 1)

		br := bufio.NewReaderSize(st, 4096)
		if _, rErr := ReadVarintFrame(br, nil); rErr != nil {
			return
		}
		attRaw, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		if wErr := WriteVarintFrame(st, attRaw); wErr != nil {
			return
		}
		// Wait until client Join has installed the media sink, then send a stats frame
		// so Leave runs directly on quicmedia.readLoop inside OnStats.
		select {
		case <-triggerStats:
		case <-ctx.Done():
			return
		}
		_ = mc.SendStats(quicmedia.StatsReport{Seq: 1})
		_, _ = ReadVarintFrame(br, nil) // Close(LEAVE)
		// Wait briefly for the unordered QST1 FINAL datagram before closing qc.
		select {
		case rep := <-srvFinalCh:
			testFinalCh <- rep
		case <-time.After(time.Second):
		}
	}()

	cli := NewClient(ClientConfig{
		URL:      qln.Addr().String(),
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: DefaultConnector{
			TLS: cliTLS,
		},
	})
	cbSink := &leaveOnStatsSink{cli: cli, done: make(chan error, 1)}
	cli.SetMediaSink(cbSink)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, cli.Join(ctx))
	triggerStats <- struct{}{}

	select {
	case leaveErr := <-cbSink.done:
		require.NoError(t, leaveErr)
	case <-time.After(2 * time.Second):
		t.Fatal("Leave inside media callback deadlocked")
	}
	select {
	case finalRep := <-testFinalCh:
		require.True(t, finalRep.Final)
		require.Equal(t, uint64(9), finalRep.Seq)
	case <-time.After(2 * time.Second):
		t.Fatal("FINAL QST1 report was not delivered")
	}
}

type recStatsSink struct {
	finalCh chan quicmedia.StatsReport
	once    sync.Once
}

func (s *recStatsSink) OnRTP([]byte)         {}
func (s *recStatsSink) OnRTCP([]rtcp.Packet) {}
func (s *recStatsSink) OnStats(snap quicmedia.StatsSnapshot) {
	if snap.Report.Final {
		s.once.Do(func() { s.finalCh <- snap.Report })
	}
}

func TestConcurrentClientConnSendRequest(t *testing.T) {
	c, s := newPipePair()
	defer c.Close()
	defer s.Close()
	const total = 10 * 10
	readErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		for range total {
			b, err := s.ReadFrame(ctx, nil)
			if err != nil {
				readErr <- err
				return
			}
			if _, err := UnmarshalRequest(b); err != nil {
				readErr <- err
				return
			}
		}
		readErr <- nil
	}()
	cc := NewClientConn(c)
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 10 {
				req := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
					Publish: &signalv2pb.Publish{Tracks: []*signalv2pb.Track{{TrackId: uint32(id*100 + j + 1)}}},
				}}
				_ = cc.SendRequest(context.Background(), req)
			}
		}(i)
	}
	wg.Wait()
	require.NoError(t, <-readErr)
}

func TestWSStalledPingDoesNotBlockLeave(t *testing.T) {
	cliNet, srvNet := net.Pipe()
	defer srvNet.Close()

	fc := NewGobwasWSConn(cliNet, nil)
	readDone := make(chan error, 1)
	go func() {
		_, err := fc.ReadFrame(context.Background(), nil)
		readDone <- err
	}()

	// Send a Ping header claiming 4 bytes of payload, then stall without sending the payload.
	_, err := srvNet.Write([]byte{0x89, 0x04})
	require.NoError(t, err)
	// Give ReadFrame a moment to block inside the control frame payload read.
	time.Sleep(20 * time.Millisecond)

	// WriteFrame (e.g. Leave sending Close) must NOT block on the stalled Ping read.
	srvRead := make(chan []byte, 1)
	go func() {
		msg, _, rErr := wsutil.ReadClientData(srvNet)
		if rErr == nil {
			srvRead <- msg
		}
	}()
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- fc.WriteFrame(context.Background(), []byte{0x01, 0x02})
	}()
	select {
	case err := <-writeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("WriteFrame blocked on stalled WS Ping payload")
	}
	select {
	case <-srvRead:
	case <-time.After(time.Second):
		t.Fatal("server did not receive frame written during stalled Ping")
	}
	_ = fc.Close()
	<-readDone
}

func TestPublicJoinRejectedDuringReconnect(t *testing.T) {
	var mu sync.Mutex
	attempt := 0
	recStarted := make(chan struct{})
	releaseRec := make(chan struct{})
	srvACh := make(chan *pipeFrameConn, 1)
	cli := NewClient(ClientConfig{
		URL:              "sfu-a",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		Connector: funcConnector(func(_ context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			mu.Lock()
			attempt++
			cur := attempt
			mu.Unlock()
			c, s := newPipePair()
			if cur == 1 {
				srvACh <- s
				return c, nil, nil
			}
			close(recStarted)
			<-releaseRec
			return c, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	joinDone := make(chan error, 1)
	go func() { joinDone <- cli.Join(context.Background()) }()
	srvA := <-srvACh
	_ = readMockReq(t, srvA)
	sendMockEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
	}})
	require.NoError(t, <-joinDone)

	sendMockEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
		Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_DRAIN},
	}})
	<-recStarted
	// Public Join must fail while client is reconnecting.
	require.ErrorIs(t, cli.Join(context.Background()), ErrInvalid)
	close(releaseRec)
}

func TestStateStoreEpochDeltaRollbackColdRejoinAndPendingIsolation(t *testing.T) {
	s := NewCallStateStore()

	// Delta without initial snapshot must be rejected and request resync.
	res, _ := s.ApplyWithResult(&signalv2pb.CallState{Epoch: 1, Version: 1})
	require.Equal(t, ApplyResyncNeeded, res)
	require.Equal(t, uint32(0), s.Version())

	// Commit epoch 1 v8 snapshot.
	res, _ = s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 8, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{ParticipantId: 1, UserId: "alice", SessionId: "sa"}},
	})
	require.Equal(t, ApplyCommitted, res)

	// Same-epoch lower-version snapshot (v4 < v8) must be rejected.
	res, _ = s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 4, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{ParticipantId: 2, UserId: "bob", SessionId: "sb"}},
	})
	require.Equal(t, ApplyRejected, res)
	require.Equal(t, uint32(8), s.Version())
	_, ok := s.Participant(1)
	require.True(t, ok)

	// Same-epoch equal-version snapshot (v8 == v8) is accepted for view changes.
	res, _ = s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 8, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{ParticipantId: 1, UserId: "alice", SessionId: "sa", Backstage: true}},
	})
	require.Equal(t, ApplyCommitted, res)
	p, ok := s.Participant(1)
	require.True(t, ok)
	require.True(t, p.Backstage)

	// Pending chunk mutation isolation: mutating chunk 0 after Apply does not corrupt committed state.
	ch0 := &signalv2pb.CallState{
		Epoch: 1, Version: 9, IsSnapshot: true, ChunkIndex: 0, MoreChunks: true,
		Participants: []*signalv2pb.Participant{{ParticipantId: 1, UserId: "original", SessionId: "sa"}},
	}
	res, _ = s.ApplyWithResult(ch0)
	require.Equal(t, ApplyIncomplete, res)
	ch0.Participants[0].UserId = "mutated"
	res, _ = s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 9, IsSnapshot: true, ChunkIndex: 1, MoreChunks: false,
	})
	require.Equal(t, ApplyCommitted, res)
	p, ok = s.Participant(1)
	require.True(t, ok)
	require.Equal(t, "original", p.UserID)

	// Same-epoch ApplyAttached clears pending chunks so chunk 1 alone cannot commit.
	res, _ = s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 10, IsSnapshot: true, ChunkIndex: 0, MoreChunks: true,
	})
	require.Equal(t, ApplyIncomplete, res)
	s.ApplyAttachedSession(1, "sess-1", &signalv2pb.InboundTracks{
		IsSnapshot: true,
		Tracks:     []*signalv2pb.InboundTrack{{ReceiverId: 3, ParticipantId: 1, TrackId: 7, Ssrc: 4242}},
	})
	res, _ = s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 10, IsSnapshot: true, ChunkIndex: 1, MoreChunks: false,
	})
	require.Equal(t, ApplyResyncNeeded, res)
	require.Equal(t, uint32(9), s.Version())

	// Cold rejoin (same epoch 1, new sessionID "sess-2") wipes inbound receiver bindings.
	require.Len(t, s.InboundTracks(), 1)
	s.ApplyAttachedSession(1, "sess-2", nil)
	require.Empty(t, s.InboundTracks())

	// Epoch change via ApplyAttached resets hasSnapshot so deltas are rejected until snapshot.
	s.ApplyAttachedSession(2, "sess-2", nil)
	res, _ = s.ApplyWithResult(&signalv2pb.CallState{Epoch: 2, Version: 1})
	require.Equal(t, ApplyResyncNeeded, res)
	require.Equal(t, uint32(0), s.Version())
}

func TestCrossEpochSubscriptionRemapAndValidation(t *testing.T) {
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:      "sfu-a:443",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Oversized Subscribe must be rejected BEFORE mutating desired state.
	bigSubs := make([]*signalv2pb.TrackSubscription, 0, 10000)
	for i := uint32(1); i <= 10000; i++ {
		bigSubs = append(bigSubs, &signalv2pb.TrackSubscription{ParticipantId: i, TrackId: 1, Width: 640})
	}
	require.ErrorIs(t, cli.Subscribe(context.Background(), bigSubs), ErrInvalid)

	// Oversized Publish (fits standalone Publish, exceeds Attach envelope budget) must be rejected BEFORE mutating desired state.
	var layers []*signalv2pb.Layer
	for i := uint32(1); i <= 7000; i++ {
		layers = append(layers, &signalv2pb.Layer{Ssrc: i, RtxSsrc: i + 10000})
		if (&signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
			Publish: &signalv2pb.Publish{Tracks: []*signalv2pb.Track{{TrackId: 1, Layers: layers}}},
		}}).SizeVT() >= MaxMessageBytes-1024 {
			break
		}
	}
	bigTracks := []*signalv2pb.Track{{TrackId: 1, Layers: layers}}
	require.LessOrEqual(t, (&signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
		Publish: &signalv2pb.Publish{Tracks: bigTracks},
	}}).SizeVT(), MaxMessageBytes)
	require.ErrorIs(t, cli.Publish(context.Background(), bigTracks), ErrInvalid)

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = s1.ReadFrame(ctx, nil)
		for _, ev := range []*signalv2pb.SfuEvent{
			{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
				SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1,
			}}},
			{Payload: &signalv2pb.SfuEvent_CallState{CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{
					{ParticipantId: 7, UserId: "bob", SessionId: "sess-bob"},
					{ParticipantId: 8, UserId: "carol", SessionId: "sess-carol"},
				},
			}}},
		} {
			b, _ := MarshalFrameInto(nil, ev)
			_ = s1.WriteFrame(ctx, b)
		}
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

	// Subscribe to Bob (7) and Carol (8) in epoch 1.
	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{ParticipantId: 7, TrackId: 1, Width: 640},
		{ParticipantId: 8, TrackId: 2, Width: 320},
	}))
	req1 := readMockReq(t, s1)
	require.Len(t, req1.GetSubscribe().GetSubscriptions(), 2)

	// Epoch 2 snapshot moves Bob to ParticipantId 42 and removes Carol.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{
				{ParticipantId: 42, UserId: "bob", SessionId: "sess-bob"},
			},
		},
	}})
	req2 := readMockReq(t, s1)
	gotSubs := req2.GetSubscribe().GetSubscriptions()
	require.Len(t, gotSubs, 1)
	require.Equal(t, uint32(42), gotSubs[0].ParticipantId)
	require.Equal(t, uint32(1), gotSubs[0].TrackId)
	require.Equal(t, uint32(640), gotSubs[0].Width)
}

func TestLiveStateZeroRejectedAndWraparoundOrdering(t *testing.T) {
	lis := &recListener{}
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:      "sfu-a:443",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))

	// Seq 0 is rejected; 0xffffffff -> 1 wraps cleanly forward.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{LiveState: &signalv2pb.LiveState{Seq: 0, DominantSpeakerId: 9}}})
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{LiveState: &signalv2pb.LiveState{Seq: ^uint32(0), DominantSpeakerId: 1}}})
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{LiveState: &signalv2pb.LiveState{Seq: ^uint32(0) - 1, DominantSpeakerId: 2}}})
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{LiveState: &signalv2pb.LiveState{Seq: 1, DominantSpeakerId: 3}}})
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.activities) == 2
	}, 2*time.Second, 5*time.Millisecond)
	lis.mu.Lock()
	require.Equal(t, uint32(1), lis.activities[0].DominantSpeakerId)
	require.Equal(t, uint32(3), lis.activities[1].DominantSpeakerId)
	lis.mu.Unlock()
}

func TestDialQUICRejectsPeerWithoutDatagrams(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)
	qln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: false})
	require.NoError(t, err)
	defer qln.Close()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = qln.Accept(ctx)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err = DialQUIC(ctx, qln.Addr().String(), cliTLS)
	require.ErrorIs(t, err, ErrUnavailable)
}
