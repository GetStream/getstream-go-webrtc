package signalv2

import (
	"bufio"
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type stressListener struct {
	NopListener
	leaveAt    int // 0=none, 1=OnAttached, 2=OnSessionUpdate, 3=OnStateChanged, 4=OnLiveState
	cli        atomic.Pointer[Client]
	leaveOnce  sync.Once
	mu         sync.Mutex
	closed     bool
	closedCnt  int
	afterClose bool
	lastLive   uint32
	hasLive    bool
	liveBad    bool
}

func (l *stressListener) maybeLeave(point int) {
	if l.leaveAt != point {
		return
	}
	l.leaveOnce.Do(func() {
		if c := l.cli.Load(); c != nil {
			_ = c.Leave(context.Background(), nil)
		}
	})
}

func (l *stressListener) noteReliable(isClose bool) {
	l.mu.Lock()
	if isClose {
		l.closed = true
		l.closedCnt++
	} else if l.closed {
		l.afterClose = true
	}
	l.mu.Unlock()
}

func (l *stressListener) OnAttached(AttachedInfo) {
	l.noteReliable(false)
	l.maybeLeave(1)
}

func (l *stressListener) OnSessionUpdate(*signalv2pb.SessionUpdate) {
	l.noteReliable(false)
	l.maybeLeave(2)
}

func (l *stressListener) OnStateChanged(CallSnapshot) {
	l.noteReliable(false)
	l.maybeLeave(3)
}

func (l *stressListener) OnLiveState(ls *signalv2pb.LiveState) {
	l.mu.Lock()
	if ls.Seq == 0 || (l.hasLive && int32(ls.Seq-l.lastLive) <= 0) {
		l.liveBad = true
	}
	l.hasLive = true
	l.lastLive = ls.Seq
	l.mu.Unlock()
	l.maybeLeave(4)
}

func (l *stressListener) OnClosed(signalv2pb.CloseCode) {
	l.noteReliable(true)
}

type stressMediaSink struct {
	leaveOnRTP bool
	cli        atomic.Pointer[Client]
	once       sync.Once
}

func (s *stressMediaSink) OnRTP([]byte) {
	if s.leaveOnRTP {
		s.once.Do(func() {
			if c := s.cli.Load(); c != nil {
				_ = c.Leave(context.Background(), &quicmedia.StatsReport{Seq: 1})
			}
		})
	}
}
func (s *stressMediaSink) OnRTCP([]rtcp.Packet)            {}
func (s *stressMediaSink) OnStats(quicmedia.StatsSnapshot) {}

// TestStressLifecycleAndReentrancyStorm runs 40 iterations of concurrent Join,
// Publish, Subscribe, SendRTP/SendStats, and re-entrant Leave from every
// callback point, asserting zero deadlocks, zero callbacks after OnClosed,
// exactly-once OnClosed, and bounded goroutine growth.
func TestStressLifecycleAndReentrancyStorm(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	const iterations = 40
	var anyRTPSent, anyStatsOK, anyRTPFired atomic.Bool

	for i := range iterations {
		leaveAt := i % 5
		lis := &stressListener{leaveAt: leaveAt}
		ms := &stressMediaSink{leaveOnRTP: leaveAt == 0}

		c1, s1 := newPipePair()
		var srvQC, cliQC *quic.Conn
		var cliMC, srvMC *quicmedia.Conn
		var cleanupQUIC func()
		if leaveAt == 0 {
			srvTLS, cliTLS := testQUICCert(t)
			qln, qErr := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
			require.NoError(t, qErr)
			srvQCCh := make(chan *quic.Conn, 1)
			go func() {
				c, aErr := qln.Accept(context.Background())
				if aErr == nil {
					srvQCCh <- c
				}
			}()
			qCtx, qCancel := context.WithTimeout(context.Background(), 3*time.Second)
			cliQC, qErr = quic.DialAddr(qCtx, qln.Addr().String(), cliTLS, &quic.Config{EnableDatagrams: true})
			qCancel()
			require.NoError(t, qErr)
			srvQC = <-srvQCCh
			cliMC = quicmedia.NewConn(cliQC)
			srvMC = quicmedia.NewConn(srvQC)
			cleanupQUIC = func() {
				srvMC.Stop()
				cliMC.Stop()
				_ = cliQC.CloseWithError(0, "done")
				_ = srvQC.CloseWithError(0, "done")
				_ = qln.Close()
				srvMC.Wait()
				cliMC.Wait()
			}
		}
		var rtpSent, statsOK atomic.Bool
		var rtpFired atomic.Bool
		if leaveAt == 0 {
			ms.cli.Store(nil)
		}
		cli := NewClient(ClientConfig{
			URL:              "sfu-storm",
			Tokens:           staticToken("jwt"),
			Listener:         lis,
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       10 * time.Millisecond,
			MaxRetries:       1,
			Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
				return c1, cliMC, nil
			}),
		})
		lis.cli.Store(cli)
		ms.cli.Store(cli)
		cli.SetMediaSink(ms)

		srvDone := make(chan struct{})
		go func() {
			defer close(srvDone)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := s1.ReadFrame(ctx, nil)
			if err != nil {
				return
			}
			for _, ev := range []*signalv2pb.SfuEvent{
				{Payload: &signalv2pb.SfuEvent_CallState{CallState: &signalv2pb.CallState{
					Epoch: 1, Version: 1, IsSnapshot: true,
					Participants: []*signalv2pb.Participant{{ParticipantId: 1, UserId: "u1", SessionId: "s1"}},
				}}},
				{Payload: &signalv2pb.SfuEvent_Attached{Attached: &signalv2pb.Attached{
					SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1,
					SessionUpdate: &signalv2pb.SessionUpdate{},
				}}},
			} {
				raw, mErr := MarshalFrame(ev)
				if mErr == nil {
					_ = s1.WriteFrame(ctx, raw)
				}
			}
			for seq := uint32(1); seq <= 3; seq++ {
				raw, mErr := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{
					LiveState: &signalv2pb.LiveState{Seq: seq, DominantSpeakerId: 1},
				}})
				if mErr == nil {
					_ = s1.WriteFrame(ctx, raw)
				}
			}
			// Drain client writes until closed or timeout.
			for {
				if _, err := s1.ReadFrame(ctx, nil); err != nil {
					return
				}
			}
		}()

		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			_ = cli.Join(context.Background())
		}()
		go func() {
			defer wg.Done()
			_ = cli.Publish(context.Background(), []*signalv2pb.Track{{TrackId: 1}})
		}()
		go func() {
			defer wg.Done()
			_ = cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{{ParticipantId: 1, TrackId: 1}})
		}()
		go func() {
			defer wg.Done()
			pkt := make([]byte, 20)
			pkt[0] = 0x80
			pkt[1] = quicmedia.DefaultPayloadType
			if cli.SendRTP(pkt) {
				rtpSent.Store(true)
			}
			if cli.SendStats(quicmedia.StatsReport{Seq: 1}) == nil {
				statsOK.Store(true)
			}
			if srvQC != nil {
				if err := srvQC.SendDatagram(quicmedia.AppendFlowDatagram(nil, quicmedia.FlowRTP, pkt)); err == nil {
					rtpFired.Store(true)
				}
			}
			if i%3 == 0 {
				_ = cli.Leave(context.Background(), nil)
			}
		}()

		done := make(chan struct{})
		go func() {
			wg.Wait()
			_ = cli.Leave(context.Background(), nil)
			_ = s1.Close()
			<-srvDone
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("iteration %d (leaveAt=%d) deadlocked", i, leaveAt)
		}
		if rtpSent.Load() {
			anyRTPSent.Store(true)
		}
		if statsOK.Load() {
			anyStatsOK.Store(true)
		}
		if rtpFired.Load() {
			anyRTPFired.Store(true)
		}

		if cleanupQUIC != nil {
			cleanupQUIC()
		}
		lis.mu.Lock()
		require.False(t, lis.afterClose, "iter %d: callback fired after OnClosed", i)
		require.Equal(t, 1, lis.closedCnt, "iter %d: expected OnClosed once", i)
		require.False(t, lis.liveBad, "iter %d: invalid or out-of-order LiveState", i)
		lis.mu.Unlock()
	}

	require.True(t, anyRTPSent.Load() || anyStatsOK.Load() || anyRTPFired.Load(), "expected working media path to be exercised")
	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseGoroutines+12
	}, 2*time.Second, 25*time.Millisecond, "goroutine count grew excessively: base=%d now=%d", baseGoroutines, runtime.NumGoroutine())
}

// TestStressMigrateAndReconnectChaos exercises rollback, background terminal
// KICKED during handover, valid handover, RESUME_EXPIRED cold Join, and
// cross-epoch subscription remapping.
func TestStressMigrateAndReconnectChaos(t *testing.T) {
	t.Run("TerminalKickedDuringStalledMigrate", func(t *testing.T) {
		lis := &stressListener{}
		cSrc, sSrc := newPipePair()
		candDialing := make(chan struct{})
		candCanceled := make(chan struct{})
		cli := NewClient(ClientConfig{
			URL:      "wss://sfu-a.example/signal/v2",
			Tokens:   staticToken("jwt"),
			Listener: lis,
			Connector: funcConnector(func(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				if target == "wss://sfu-a.example/signal/v2" {
					return cSrc, nil, nil
				}
				close(candDialing)
				<-ctx.Done()
				close(candCanceled)
				return nil, nil, ctx.Err()
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, sSrc)
			sendMockEv(t, sSrc, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		// Start a migration with an absurdly huge deadline (must be clamped, and canceled by KICKED on source).
		sendMockEv(t, sSrc, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", DeadlineMs: 1 << 30},
		}})
		select {
		case <-candDialing:
		case <-time.After(2 * time.Second):
			t.Fatal("candidate dial did not start")
		}
		// ws:// downgrade after wss:// must be ignored and never kill source.
		sendMockEv(t, sSrc, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "ws://downgrade.example/signal/v2", DeadlineMs: 1000},
		}})
		// Source KICKED must still be processed immediately while candidate dial is stalled.
		sendMockEv(t, sSrc, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_KICKED},
		}})
		select {
		case <-candCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("stalled migration candidate was not canceled by source KICKED")
		}
		require.Eventually(t, func() bool {
			lis.mu.Lock()
			defer lis.mu.Unlock()
			return cli.State() == StateClosed && lis.closedCnt == 1
		}, 2*time.Second, 5*time.Millisecond)
		lis.mu.Lock()
		require.False(t, lis.afterClose)
		require.Equal(t, 1, lis.closedCnt)
		lis.mu.Unlock()
	})

	t.Run("RapidRollbackHandoverResumeExpiredAndRemap", func(t *testing.T) {
		var mu sync.Mutex
		srvs := make(map[string]*pipeFrameConn)
		var failB atomic.Bool
		failB.Store(true)
		bFailedDial := make(chan struct{}, 1)
		var tokCalls atomic.Int32
		lis := &stressListener{}
		cli := NewClient(ClientConfig{
			URL: "wss://sfu-a.example/signal/v2",
			Tokens: funcToken(func(context.Context) ([]byte, error) {
				n := tokCalls.Add(1)
				return []byte(fmt.Sprintf("jwt-%d", n)), nil
			}),
			AllowMigrate: func(target string) bool {
				return target != "wss://blocked.example/signal/v2"
			},
			Listener:         lis,
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       20 * time.Millisecond,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				if target == "wss://sfu-b.example/signal/v2" && failB.Load() {
					select {
					case bFailedDial <- struct{}{}:
					default:
					}
					return nil, nil, ErrUnavailable
				}
				c, s := newPipePair()
				mu.Lock()
				srvs[target] = s
				mu.Unlock()
				return c, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		joinDone := make(chan error, 1)
		go func() { joinDone <- cli.Join(context.Background()) }()
		var srvA *pipeFrameConn
		require.Eventually(t, func() bool {
			mu.Lock()
			srvA = srvs["wss://sfu-a.example/signal/v2"]
			mu.Unlock()
			return srvA != nil
		}, 2*time.Second, 5*time.Millisecond)
		_ = readMockReq(t, srvA)
		sendMockEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		require.NoError(t, <-joinDone)

		sendMockEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
			CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{{ParticipantId: 5, UserId: "bob", SessionId: "sess-bob"}},
			},
		}})
		require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)
		require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
			{ParticipantId: 5, TrackId: 1, Width: 640},
		}))
		_ = readMockReq(t, srvA)

		// Blocked target via AllowMigrate and failing target both leave sfu-a intact.
		sendMockEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://blocked.example/signal/v2", DeadlineMs: 500},
		}})
		sendMockEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", DeadlineMs: 500},
		}})
		select {
		case <-bFailedDial:
		case <-time.After(2 * time.Second):
			t.Fatal("expected failing sfu-b dial before rollback")
		}
		require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)

		// Now allow sfu-b and migrate cleanly into epoch 2 with Bob remapped to ParticipantId 99.
		failB.Store(false)
		sendMockEv(t, srvA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 2000},
		}})
		var srvB *pipeFrameConn
		require.Eventually(t, func() bool {
			mu.Lock()
			srvB = srvs["wss://sfu-b.example/signal/v2"]
			mu.Unlock()
			return srvB != nil
		}, 2*time.Second, 5*time.Millisecond)
		_ = readMockReq(t, srvB)
		sendMockEv(t, srvB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 2, StateVersion: 1},
		}})
		sendMockEv(t, srvB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
			CallState: &signalv2pb.CallState{
				Epoch: 2, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{{ParticipantId: 99, UserId: "bob", SessionId: "sess-bob"}},
			},
		}})
		remapReq := readMockReq(t, srvB)
		require.Len(t, remapReq.GetSubscribe().GetSubscriptions(), 1)
		require.Equal(t, uint32(99), remapReq.GetSubscribe().GetSubscriptions()[0].ParticipantId)

		// RESUME_EXPIRED triggers cold Join with fresh JWT.
		sendMockEv(t, srvB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_RESUME_EXPIRED},
		}})
		var srvB2 *pipeFrameConn
		require.Eventually(t, func() bool {
			mu.Lock()
			s := srvs["wss://sfu-b.example/signal/v2"]
			mu.Unlock()
			if s != srvB {
				srvB2 = s
				return true
			}
			return false
		}, 2*time.Second, 5*time.Millisecond)
		coldReq := readMockReq(t, srvB2)
		require.Equal(t, []byte("jwt-2"), coldReq.GetAttach().GetJoin().GetToken())
		sendMockEv(t, srvB2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self2", ResumeToken: []byte("r3"), Epoch: 2, StateVersion: 1},
		}})
		require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
		lis.mu.Lock()
		require.False(t, lis.afterClose)
		lis.mu.Unlock()
	})
}

type funcToken func(context.Context) ([]byte, error)

func (f funcToken) Token(ctx context.Context) ([]byte, error) { return f(ctx) }

type slowLiveCountingListener struct {
	NopListener
	mu      sync.Mutex
	count   int
	lastSeq uint32
	hasSeq  bool
	bad     bool
}

func (l *slowLiveCountingListener) OnLiveState(ls *signalv2pb.LiveState) {
	time.Sleep(5 * time.Millisecond)
	l.mu.Lock()
	if ls.Seq == 0 || (l.hasSeq && int32(ls.Seq-l.lastSeq) <= 0) {
		l.bad = true
	}
	l.hasSeq = true
	l.lastSeq = ls.Seq
	l.count++
	l.mu.Unlock()
}

type countingRTPSink struct {
	rtps atomic.Int64
}

func (s *countingRTPSink) OnRTP([]byte)                    { s.rtps.Add(1) }
func (s *countingRTPSink) OnRTCP([]rtcp.Packet)            {}
func (s *countingRTPSink) OnStats(quicmedia.StatsSnapshot) {}

// TestStressMediaVsSlowEphemeralBackpressure floods 2,000+ RTP and 2,000+ Flow 3
// LiveState datagrams while OnLiveState sleeps 5ms per call, verifying RTP keeps
// flowing promptly and LiveState coalesces monotonically with zero seq == 0.
func TestStressMediaVsSlowEphemeralBackpressure(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)
	qln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer qln.Close()

	srvReady := make(chan struct{})
	srvStop := make(chan struct{})
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
		br := bufio.NewReaderSize(st, 4096)
		_, _ = ReadVarintFrame(br, nil)
		attRaw, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		_ = WriteVarintFrame(st, attRaw)
		<-srvReady

		rtp := []byte{0x80, quicmedia.DefaultPayloadType, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
		var dgram [256]byte
		// Interleave 2,000 RTP packets with 2,000 Flow 3 LiveState frames (including invalid seq=0).
		for i := range 2000 {
			seq := uint32(i + 1)
			if i%100 == 0 {
				seq = 0
			}
			raw, _ := MarshalFrameInto(dgram[:0], &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_LiveState{
				LiveState: &signalv2pb.LiveState{Seq: seq, DominantSpeakerId: uint32(i)},
			}})
			_ = qc.SendDatagram(quicmedia.AppendFlowDatagram(nil, quicmedia.FlowEphemeral, raw))
			_ = qc.SendDatagram(quicmedia.AppendFlowDatagram(nil, quicmedia.FlowRTP, rtp))
		}
		select {
		case <-srvStop:
		case <-ctx.Done():
		}
	}()

	lis := &slowLiveCountingListener{}
	ms := &countingRTPSink{}
	cli := NewClient(ClientConfig{
		URL:       qln.Addr().String(),
		Tokens:    staticToken("jwt"),
		Listener:  lis,
		Connector: DefaultConnector{TLS: cliTLS},
	})
	cli.SetMediaSink(ms)
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, cli.Join(ctx))
	close(srvReady)

	start := time.Now()
	require.Eventually(t, func() bool {
		return ms.rtps.Load() >= 200
	}, 2*time.Second, 5*time.Millisecond)
	elapsed := time.Since(start)
	require.Less(t, elapsed, time.Second, "RTP stalled behind slow OnLiveState: %v", elapsed)

	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return lis.count >= 1
	}, 2*time.Second, 5*time.Millisecond, "expected at least one LiveState delivery")
	lis.mu.Lock()
	require.False(t, lis.bad, "received seq==0 or out-of-order LiveState")
	// 2,000 frames sent in milliseconds while handler sleeps 5ms each: must have coalesced heavily.
	require.GreaterOrEqual(t, lis.count, 1)
	require.Less(t, lis.count, 400, "expected drop-oldest coalescing, got %d callbacks", lis.count)
	lis.mu.Unlock()
	_ = cli.Leave(context.Background(), nil)
	close(srvStop)
	<-srvDone
}

// TestStressAdversarialChunksAndMemoryCaps verifies >256-chunk overflow,
// aggregate pending-byte budget, mutated caller protobufs, and nested caps.
func TestStressAdversarialChunksAndMemoryCaps(t *testing.T) {
	s := NewCallStateStore()

	// Seed baseline snapshot.
	res, _ := s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{ParticipantId: 1, UserId: "u1", SessionId: "s1"}},
	})
	require.Equal(t, ApplyCommitted, res)

	// >256-chunk overflow forces resync and blocks subsequent deltas until fresh snapshot.
	for i := uint32(0); i < maxPendingChunks; i++ {
		r, _ := s.ApplyWithResult(&signalv2pb.CallState{
			Epoch: 1, Version: 2, IsSnapshot: true, ChunkIndex: i, MoreChunks: true,
		})
		require.Equal(t, ApplyIncomplete, r)
	}
	r, _ := s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 2, IsSnapshot: true, ChunkIndex: maxPendingChunks, MoreChunks: false,
	})
	require.Equal(t, ApplyResyncNeeded, r)
	r, _ = s.ApplyWithResult(&signalv2pb.CallState{Epoch: 1, Version: 3})
	require.Equal(t, ApplyResyncNeeded, r)

	// Pending byte budget (2 MiB) overflow forces resync cleanly.
	bigChunk := &signalv2pb.CallState{
		Epoch: 1, Version: 4, IsSnapshot: true, ChunkIndex: 0, MoreChunks: true,
		Participants: []*signalv2pb.Participant{{
			ParticipantId: 1,
			UserId:        "u1",
			Metadata:      &signalv2pb.ParticipantMetadata{Custom: make([]byte, maxPendingBytes+1)},
		}},
	}
	r, _ = s.ApplyWithResult(bigChunk)
	require.Equal(t, ApplyResyncNeeded, r)

	// Fresh snapshot recovers and enforces nested collection caps.
	manyTracks := make([]*signalv2pb.Track, maxParticipantTracks+10)
	for i := range manyTracks {
		layers := make([]*signalv2pb.Layer, maxTrackLayers+4)
		for j := range layers {
			layers[j] = &signalv2pb.Layer{Ssrc: uint32(i*100 + j + 1)}
		}
		manyTracks[i] = &signalv2pb.Track{TrackId: uint32(i + 1), Layers: layers}
	}
	manyPins := make([]uint32, maxPins+50)
	for i := range manyPins {
		manyPins[i] = uint32(i + 1)
	}
	meta := &signalv2pb.ParticipantMetadata{
		Name:   "bob",
		Roles:  make([]string, maxMetadataRoles+20),
		Custom: make([]byte, maxMetadataCustomBytes+1),
	}
	r, _ = s.ApplyWithResult(&signalv2pb.CallState{
		Epoch: 1, Version: 5, IsSnapshot: true,
		Pins: &signalv2pb.PinList{ParticipantIds: manyPins},
		Participants: []*signalv2pb.Participant{{
			ParticipantId: 1,
			UserId:        "bob",
			SessionId:     "sb",
			Tracks:        &signalv2pb.TrackList{Tracks: manyTracks},
			Metadata:      meta,
		}},
	})
	require.Equal(t, ApplyCommitted, r)
	meta.Name = "mutated"
	snap := s.Snapshot()
	require.True(t, snap.Truncated)
	require.Len(t, snap.Pins, maxPins)
	require.Len(t, snap.Participants, 1)
	require.Equal(t, "bob", snap.Participants[0].Metadata.Name)
	require.Len(t, snap.Participants[0].Metadata.Roles, maxMetadataRoles)
	require.Nil(t, snap.Participants[0].Metadata.Custom)
	require.Len(t, snap.Participants[0].Tracks, maxParticipantTracks)
	require.Len(t, snap.Participants[0].Tracks[0].Layers, maxTrackLayers)
}

func BenchmarkSnapshot10k(b *testing.B) {
	s := NewCallStateStore()
	parts := make([]*signalv2pb.Participant, 10000)
	for i := range parts {
		id := uint32(i + 1)
		parts[i] = &signalv2pb.Participant{
			ParticipantId: id,
			UserId:        fmt.Sprintf("u%d", id),
			SessionId:     fmt.Sprintf("s%d", id),
			Metadata:      &signalv2pb.ParticipantMetadata{Name: fmt.Sprintf("user-%d", id)},
		}
	}
	s.Apply(&signalv2pb.CallState{
		Epoch:        1,
		Version:      1,
		IsSnapshot:   true,
		Participants: parts,
	})
	// Prime snapshot cache.
	_ = s.Snapshot()

	b.Run("SteadyRead", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			snap := s.Snapshot()
			if len(snap.Participants) != 10000 {
				b.Fatalf("unexpected count: %d", len(snap.Participants))
			}
		}
	})

	b.Run("AfterDelta", func(b *testing.B) {
		ver := uint32(2)
		b.ReportAllocs()
		for b.Loop() {
			s.Apply(&signalv2pb.CallState{
				Epoch:   1,
				Version: ver,
				Participants: []*signalv2pb.Participant{{
					ParticipantId: 1,
					Backstage:     ver&1 == 0,
				}},
			})
			ver++
			snap := s.Snapshot()
			if len(snap.Participants) != 10000 {
				b.Fatalf("unexpected count: %d", len(snap.Participants))
			}
		}
	})
}

func TestMigrationResilienceUpgrades(t *testing.T) {
	t.Run("SourceDropMidHandoverCompletesTarget", func(t *testing.T) {
		cA, sA := newPipePair()
		cB, sB := newPipePair()
		bDialing := make(chan struct{})
		releaseB := make(chan struct{})
		cli := NewClient(ClientConfig{
			URL:      "wss://entry.example/signal/v2",
			Tokens:   staticToken("jwt"),
			Listener: NopListener{},
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				switch target {
				case "wss://entry.example/signal/v2":
					return cA, nil, nil
				case "wss://sfu-b.example/signal/v2":
					close(bDialing)
					<-releaseB
					return cB, nil, nil
				default:
					return nil, nil, ErrUnavailable
				}
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()
		go func() {
			_ = readMockReq(t, sA)
			sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 3000},
		}})
		<-bDialing
		// Source sends DRAIN / drops while SFU-B dial is still in flight; handover MUST continue.
		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_DRAIN},
		}})
		_ = sA.Close()
		require.Eventually(t, func() bool {
			cli.mu.Lock()
			defer cli.mu.Unlock()
			return cli.sourceDead && cli.state == StateHandover
		}, 2*time.Second, 5*time.Millisecond)

		close(releaseB)
		reqB := readMockReq(t, sB)
		require.Equal(t, []byte("rb"), reqB.GetAttach().GetResume().GetToken())
		sendMockEv(t, sB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 2, StateVersion: 1},
		}})
		require.Eventually(t, func() bool {
			return cli.State() == StateAttached && cli.store.Epoch() == 2
		}, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("SourceDropThenTargetFailReconnectsTargetThenEntry", func(t *testing.T) {
		var mu sync.Mutex
		var dials []string
		cA, sA := newPipePair()
		cEntry, sEntry := newPipePair()
		entryUsed := false
		cli := NewClient(ClientConfig{
			URL:              "wss://entry.example/signal/v2",
			Tokens:           staticToken("jwt"),
			Listener:         NopListener{},
			ReconnectBackoff: 10 * time.Millisecond,
			MaxBackoff:       20 * time.Millisecond,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				mu.Lock()
				dials = append(dials, target)
				mu.Unlock()
				if target == "wss://entry.example/signal/v2" {
					if !entryUsed {
						entryUsed = true
						return cA, nil, nil
					}
					return cEntry, nil, nil
				}
				return nil, nil, ErrUnavailable
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()
		go func() {
			_ = readMockReq(t, sA)
			sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://dead-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 120},
		}})
		// Drop source while handover to dead-b is retrying.
		require.Eventually(t, func() bool { return cli.State() == StateHandover }, time.Second, 5*time.Millisecond)
		_ = cA.Close()
		_ = sA.Close()

		// After dead-b handover expires, reconnect tries dead-b (twice) then falls back to entry.example.
		reqEntry := readMockReq(t, sEntry)
		require.NotNil(t, reqEntry.GetAttach())
		sendMockEv(t, sEntry, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1, StateVersion: 1},
		}})
		require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
		mu.Lock()
		// Must have retried dead-b before falling back to entry.example.
		deadCount := 0
		for _, d := range dials {
			if d == "wss://dead-b.example/signal/v2" {
				deadCount++
			}
		}
		mu.Unlock()
		require.GreaterOrEqual(t, deadCount, 3)
	})

	t.Run("TransientMigrateFailureRetriesWithinDeadline", func(t *testing.T) {
		cA, sA := newPipePair()
		cB, sB := newPipePair()
		var bAttempts atomic.Int32
		cli := NewClient(ClientConfig{
			URL:      "wss://sfu-a.example/signal/v2",
			Tokens:   staticToken("jwt"),
			Listener: NopListener{},
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				if target == "wss://sfu-a.example/signal/v2" {
					return cA, nil, nil
				}
				if bAttempts.Add(1) == 1 {
					return nil, nil, ErrUnavailable
				}
				return cB, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()
		go func() {
			_ = readMockReq(t, sA)
			sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 2000},
		}})
		reqB := readMockReq(t, sB)
		require.Equal(t, []byte("rb"), reqB.GetAttach().GetResume().GetToken())
		sendMockEv(t, sB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1, StateVersion: 1},
		}})
		oldClose := readMockReq(t, sA)
		require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_REPLACED, oldClose.GetClose().GetCode())
		require.Equal(t, int32(2), bAttempts.Load())
	})

	t.Run("SecondMigrateSupersedesStalledHandover", func(t *testing.T) {
		cA, sA := newPipePair()
		cC, sC := newPipePair()
		bStarted := make(chan struct{})
		bCanceled := make(chan struct{})
		cli := NewClient(ClientConfig{
			URL:      "wss://sfu-a.example/signal/v2",
			Tokens:   staticToken("jwt"),
			Listener: NopListener{},
			Connector: funcConnector(func(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				switch target {
				case "wss://sfu-a.example/signal/v2":
					return cA, nil, nil
				case "wss://sfu-b.example/signal/v2":
					close(bStarted)
					<-ctx.Done()
					close(bCanceled)
					return nil, nil, ctx.Err()
				case "wss://sfu-c.example/signal/v2":
					return cC, nil, nil
				default:
					return nil, nil, ErrUnavailable
				}
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()
		go func() {
			_ = readMockReq(t, sA)
			sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 10000},
		}})
		<-bStarted
		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-c.example/signal/v2", ResumeToken: []byte("rc"), DeadlineMs: 5000},
		}})
		select {
		case <-bCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("stalled sfu-b handover was not canceled by superseding sfu-c Migrate")
		}
		reqC := readMockReq(t, sC)
		require.Equal(t, []byte("rc"), reqC.GetAttach().GetResume().GetToken())
		sendMockEv(t, sC, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r3"), Epoch: 1, StateVersion: 1},
		}})
		oldClose := readMockReq(t, sA)
		require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_REPLACED, oldClose.GetClose().GetCode())
		require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("CrossSFUResumeExpiredColdJoinAndCloseLeave", func(t *testing.T) {
		cA, sA := newPipePair()
		cB1, sB1 := newPipePair()
		cB2, sB2 := newPipePair()
		var bIdx atomic.Int32
		var tokCalls atomic.Int32
		// Explicitly AllowMigrate == nil: RESUME_EXPIRED must still cold-Join on SFU-B!
		cli := NewClient(ClientConfig{
			URL: "wss://sfu-a.example/signal/v2",
			Tokens: funcToken(func(context.Context) ([]byte, error) {
				return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
			}),
			Listener: NopListener{},
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				if target == "wss://sfu-a.example/signal/v2" {
					return cA, nil, nil
				}
				if bIdx.Add(1) == 1 {
					return cB1, nil, nil
				}
				return cB2, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()
		go func() {
			_ = readMockReq(t, sA)
			sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "sess-old", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("rb-expired"), DeadlineMs: 3000},
		}})
		reqB1 := readMockReq(t, sB1)
		require.Equal(t, []byte("rb-expired"), reqB1.GetAttach().GetResume().GetToken())
		sendMockEv(t, sB1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_RESUME_EXPIRED},
		}})
		reqB2 := readMockReq(t, sB2)
		require.Equal(t, []byte("jwt-2"), reqB2.GetAttach().GetJoin().GetToken())
		// Different session ID ("sess-new" != "sess-old") must retire old link with Close(LEAVE).
		sendMockEv(t, sB2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "sess-new", ResumeToken: []byte("r2"), Epoch: 2, StateVersion: 1},
		}})
		oldClose := readMockReq(t, sA)
		require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_LEAVE, oldClose.GetClose().GetCode())
	})

	t.Run("HardDeadActiveURLFallsBackToEntryURL", func(t *testing.T) {
		var mu sync.Mutex
		var dials []string
		cEntry1, sEntry1 := newPipePair()
		cB, sB := newPipePair()
		cEntry2, sEntry2 := newPipePair()
		var entryIdx atomic.Int32
		var bIdx atomic.Int32
		cli := NewClient(ClientConfig{
			URL:              "wss://entry.example/signal/v2",
			Tokens:           staticToken("jwt"),
			Listener:         NopListener{},
			ReconnectBackoff: 10 * time.Millisecond,
			MaxBackoff:       20 * time.Millisecond,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				mu.Lock()
				dials = append(dials, target)
				mu.Unlock()
				if target == "wss://entry.example/signal/v2" {
					if entryIdx.Add(1) == 1 {
						return cEntry1, nil, nil
					}
					return cEntry2, nil, nil
				}
				if bIdx.Add(1) == 1 {
					return cB, nil, nil
				}
				return nil, nil, ErrUnavailable
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()
		go func() {
			_ = readMockReq(t, sEntry1)
			sendMockEv(t, sEntry1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		// Migrate to SFU-B first so activeURL becomes sfu-b.
		sendMockEv(t, sEntry1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 2000},
		}})
		_ = readMockReq(t, sB)
		sendMockEv(t, sB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1, StateVersion: 1},
		}})
		_ = readMockReq(t, sEntry1)

		// Now SFU-B hard-crashes; reconnect tries sfu-b twice, then alternates to entry.example and recovers!
		_ = cB.Close()
		_ = sB.Close()
		reqRec := readMockReq(t, sEntry2)
		require.NotNil(t, reqRec.GetAttach().GetResume())
		sendMockEv(t, sEntry2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r3"), Epoch: 1, StateVersion: 1},
		}})
		require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		// Expected order: entry (join), sfu-b (mig), sfu-b (rec1), sfu-b (rec2), entry (fallback).
		require.Equal(t, []string{
			"wss://entry.example/signal/v2",
			"wss://sfu-b.example/signal/v2",
			"wss://sfu-b.example/signal/v2",
			"wss://sfu-b.example/signal/v2",
			"wss://entry.example/signal/v2",
		}, dials)
	})
}

type deltaAndConnListener struct {
	NopListener
	mu          sync.Mutex
	deltas      []CallStateDelta
	fullSnaps   int
	transitions []stateTransition
	closed      bool
	afterClose  bool
	events      []string
}

func (l *deltaAndConnListener) OnStateChanged(CallSnapshot) {
	l.mu.Lock()
	l.fullSnaps++
	l.mu.Unlock()
}

func (l *deltaAndConnListener) OnStateDelta(d CallStateDelta) {
	l.mu.Lock()
	if l.closed {
		l.afterClose = true
	}
	l.deltas = append(l.deltas, d)
	l.events = append(l.events, "delta")
	l.mu.Unlock()
}

func (l *deltaAndConnListener) OnConnectionStateChanged(from, to ClientState) {
	l.mu.Lock()
	if l.closed {
		l.afterClose = true
	}
	l.transitions = append(l.transitions, stateTransition{from: from, to: to})
	l.events = append(l.events, fmt.Sprintf("%s->%s", from, to))
	l.mu.Unlock()
}

func (l *deltaAndConnListener) OnClosed(signalv2pb.CloseCode) {
	l.mu.Lock()
	l.closed = true
	l.events = append(l.events, "closed")
	l.mu.Unlock()
}

func TestDeltaListenerAndForEachParticipant(t *testing.T) {
	lis := &deltaAndConnListener{}
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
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

	// 1. Initial snapshot.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 1, IsSnapshot: true,
			ParticipantCount: &signalv2pb.ParticipantCount{Total: 2},
			Participants: []*signalv2pb.Participant{
				{ParticipantId: 1, UserId: "alice", SessionId: "sa"},
				{ParticipantId: 2, UserId: "bob", SessionId: "sb"},
			},
		},
	}})
	// 2. 1-peer upsert + pins change (must deliver O(Δ) with only participant 2).
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 2,
			Pins:         &signalv2pb.PinList{ParticipantIds: []uint32{2}},
			Participants: []*signalv2pb.Participant{{ParticipantId: 2, Backstage: true}},
		},
	}})
	// 3. Removal of participant 1.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch:                 1,
			Version:               3,
			ParticipantCount:      &signalv2pb.ParticipantCount{Total: 1},
			RemovedParticipantIds: []uint32{1, 999}, // 999 does not exist, ignored
		},
	}})
	// 4. Epoch reset snapshot.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{{ParticipantId: 10, UserId: "carol", SessionId: "sc"}},
		},
	}})

	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.deltas) == 4
	}, 2*time.Second, 5*time.Millisecond)

	lis.mu.Lock()
	require.Equal(t, 0, lis.fullSnaps, "DeltaListener must skip full OnStateChanged snapshots")
	require.True(t, lis.deltas[0].IsSnapshot)
	require.Len(t, lis.deltas[0].Participants, 2)
	require.False(t, lis.deltas[1].IsSnapshot)
	require.Len(t, lis.deltas[1].Participants, 1)
	require.Equal(t, uint32(2), lis.deltas[1].Participants[0].ParticipantID)
	require.True(t, lis.deltas[1].Participants[0].Backstage)
	require.True(t, lis.deltas[1].PinsChanged)
	require.Equal(t, []uint32{2}, lis.deltas[1].Pins)
	require.Equal(t, []uint32{1}, lis.deltas[2].RemovedIDs)
	require.Empty(t, lis.deltas[2].Participants)
	require.Equal(t, uint32(2), lis.deltas[3].Epoch)
	require.True(t, lis.deltas[3].IsSnapshot)
	require.Len(t, lis.deltas[3].Participants, 1)
	lis.mu.Unlock()

	// ForEachParticipant early stop check.
	seen := 0
	cli.store.ForEachParticipant(func(p ParticipantView) bool {
		seen++
		require.Equal(t, uint32(10), p.ParticipantID)
		return false
	})
	require.Equal(t, 1, seen)
}

func TestConnectionStateListenerAndNetworkChanged(t *testing.T) {
	lis := &deltaAndConnListener{}
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	bStarted := make(chan struct{})
	releaseB := make(chan struct{})
	cli := NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			close(bStarted)
			<-releaseB
			return c2, nil, nil
		}),
	})

	// No-op in StateIdle.
	require.NoError(t, cli.NetworkChanged(context.Background()))
	require.Equal(t, StateIdle, cli.State())

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))

	// NetworkChanged triggers live make-before-break handover on activeURL.
	require.NoError(t, cli.NetworkChanged(context.Background()))
	<-bStarted
	// Second NetworkChanged while already in StateHandover is a clean no-op.
	require.NoError(t, cli.NetworkChanged(context.Background()))
	require.Equal(t, int32(2), dials.Load())
	close(releaseB)

	req2 := readMockReq(t, s2)
	require.Equal(t, []byte("r1"), req2.GetAttach().GetResume().GetToken())
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1, StateVersion: 1},
	}})
	oldClose := readMockReq(t, s1)
	require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_REPLACED, oldClose.GetClose().GetCode())
	require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, cli.Leave(context.Background(), nil))
	require.ErrorIs(t, cli.NetworkChanged(context.Background()), ErrClosed)

	lis.mu.Lock()
	defer lis.mu.Unlock()
	require.False(t, lis.afterClose, "callback fired after OnClosed: %v", lis.events)
	require.Equal(t, []stateTransition{
		{StateIdle, StateConnecting},
		{StateConnecting, StateAttached},
		{StateAttached, StateHandover},
		{StateHandover, StateAttached},
		{StateAttached, StateClosed},
	}, lis.transitions)
	require.Equal(t, "closed", lis.events[len(lis.events)-1])
}

func seedStore10k() *CallStateStore {
	s := NewCallStateStore()
	parts := make([]*signalv2pb.Participant, 10000)
	for i := range parts {
		id := uint32(i + 1)
		parts[i] = &signalv2pb.Participant{
			ParticipantId: id,
			UserId:        fmt.Sprintf("u%d", id),
			SessionId:     fmt.Sprintf("s%d", id),
			Metadata:      &signalv2pb.ParticipantMetadata{Name: fmt.Sprintf("user-%d", id)},
		}
	}
	s.Apply(&signalv2pb.CallState{
		Epoch:        1,
		Version:      1,
		IsSnapshot:   true,
		Participants: parts,
	})
	_ = s.Snapshot()
	return s
}

func BenchmarkForEachParticipant(b *testing.B) {
	s := seedStore10k()
	b.ReportAllocs()
	for b.Loop() {
		n := 0
		s.ForEachParticipant(func(ParticipantView) bool {
			n++
			return true
		})
		if n != 10000 {
			b.Fatalf("unexpected count: %d", n)
		}
	}
}

func BenchmarkOnStateDelta10k(b *testing.B) {
	s := seedStore10k()
	ver := uint32(2)
	b.ReportAllocs()
	for b.Loop() {
		res, _, delta := s.ApplyWithDelta(&signalv2pb.CallState{
			Epoch:   1,
			Version: ver,
			Participants: []*signalv2pb.Participant{{
				ParticipantId: 1,
				Backstage:     ver&1 == 0,
			}},
		})
		ver++
		if res != ApplyCommitted || len(delta.Participants) != 1 {
			b.Fatalf("unexpected delta: res=%v len=%d", res, len(delta.Participants))
		}
	}
}
