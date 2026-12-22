package signalv2

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

func TestRound4CrossHostJWTProtectedAfterMigrationAndEmptyMigrate(t *testing.T) {
	t.Run("reconnect_after_migration_keeps_cross_host_guard", func(t *testing.T) {
		cA, sA := newPipePair()
		cB, sB := newPipePair()
		cEntry, sEntry := newPipePair()
		var entryDials atomic.Int32
		var bDials atomic.Int32
		var tokCalls atomic.Int32

		cli := NewClient(ClientConfig{
			URL: "wss://entry.example/signal/v2",
			Tokens: funcToken(func(context.Context) ([]byte, error) {
				return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
			}),
			Listener:         NopListener{},
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       10 * time.Millisecond,
			MaxRetries:       2,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				switch target {
				case "wss://entry.example/signal/v2":
					if entryDials.Add(1) == 1 {
						return cA, nil, nil
					}
					return cEntry, nil, nil
				case "wss://evil-b.example/signal/v2":
					if bDials.Add(1) == 1 {
						return cB, nil, nil
					}
					t.Errorf("must not redial evil-b after UNAUTHORIZED")
					return nil, nil, ErrUnauthorized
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
			Migrate: &signalv2pb.Migrate{Url: "wss://evil-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 1000},
		}})
		reqB := readMockReq(t, sB)
		require.NotNil(t, reqB.GetAttach().GetResume())
		sendMockEv(t, sB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("rb2"), Epoch: 1, StateVersion: 1},
		}})
		require.Eventually(t, func() bool {
			cli.mu.Lock()
			defer cli.mu.Unlock()
			return cli.activeURL == "wss://evil-b.example/signal/v2" && cli.state == StateAttached
		}, 2*time.Second, 5*time.Millisecond)

		// Now evil-b sends UNAUTHORIZED; client must NOT send a fresh JWT to evil-b,
		// and must fall back directly to entry.example.
		sendMockEv(t, sB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_UNAUTHORIZED},
		}})
		reqEntry := readMockReq(t, sEntry)
		require.Equal(t, []byte("jwt-2"), reqEntry.GetAttach().GetJoin().GetToken())
		sendMockEv(t, sEntry, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s2", ResumeToken: []byte("re"), Epoch: 1, StateVersion: 1},
		}})
		require.Eventually(t, func() bool {
			cli.mu.Lock()
			defer cli.mu.Unlock()
			return cli.activeURL == "wss://entry.example/signal/v2" && cli.state == StateAttached
		}, 2*time.Second, 5*time.Millisecond)
		require.Equal(t, int32(1), bDials.Load())
		require.Equal(t, int32(2), tokCalls.Load())
	})

	t.Run("empty_migrate_and_resume_tokens_block_fresh_jwt", func(t *testing.T) {
		cA, sA := newPipePair()
		var bDials atomic.Int32
		var tokCalls atomic.Int32

		cli := NewClient(ClientConfig{
			URL: "wss://entry.example/signal/v2",
			Tokens: funcToken(func(context.Context) ([]byte, error) {
				return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
			}),
			Listener:         NopListener{},
			ReconnectBackoff: 5 * time.Millisecond,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				if target == "wss://evil-b.example/signal/v2" {
					bDials.Add(1)
					return nil, nil, ErrUnavailable
				}
				return cA, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, sA)
			// Attach with EMPTY resume token.
			sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
				Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: nil, Epoch: 1, StateVersion: 1},
			}})
		}()
		require.NoError(t, cli.Join(context.Background()))

		// Migrate with EMPTY resume token to an unapproved cross-host target.
		sendMockEv(t, sA, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
			Migrate: &signalv2pb.Migrate{Url: "wss://evil-b.example/signal/v2", DeadlineMs: 500},
		}})
		require.Eventually(t, func() bool { return cli.State() == StateHandover || cli.State() == StateAttached }, time.Second, 5*time.Millisecond)
		// Wait briefly for runMigrate goroutine to finish and roll back to StateAttached.
		require.Eventually(t, func() bool {
			cli.mu.Lock()
			defer cli.mu.Unlock()
			return cli.state == StateAttached && cli.migCancel == nil
		}, 2*time.Second, 5*time.Millisecond)
		require.Equal(t, int32(0), bDials.Load(), "unapproved target must not be dialed with empty tokens")
		require.Equal(t, int32(1), tokCalls.Load(), "unapproved target must not trigger fresh JWT fetch")
	})
}

func TestRound4LeaveInsideStateConnectingPreventsAttach(t *testing.T) {
	cA, sA := newPipePair()
	var dials atomic.Int32
	lis := &allowMigrateLeaveListener{leaveOnConn: true}
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			return cA, nil, nil
		}),
	})
	lis.leaveClient = cli

	err := cli.Join(context.Background())
	require.ErrorIs(t, err, ErrClosed)
	require.Equal(t, int32(0), dials.Load(), "must not dial or send Attach after Leave inside StateConnecting")
	_ = sA.Close()
	lis.mu.Lock()
	require.Equal(t, []string{"idle->connecting", "connecting->closed", "closed"}, lis.events)
	lis.mu.Unlock()
}

func TestRound4Epoch2DisconnectBeforeSnapshotRemapsStagedSnapshot(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	c3, s3 := newPipePair()
	var dials atomic.Int32

	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			switch dials.Add(1) {
			case 1:
				return c1, nil, nil
			case 2:
				return c2, nil, nil
			default:
				return c3, nil, nil
			}
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Attach #1: epoch 1 with Bob = ID 7.
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
			CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{
					{ParticipantId: 7, UserId: "bob", SessionId: "sess-bob"},
				},
			},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{ParticipantId: 7, TrackId: 1, Width: 640},
	}))
	req := readMockReq(t, s1)
	require.Equal(t, uint32(7), req.GetSubscribe().GetSubscriptions()[0].ParticipantId)

	// Attach #2: epoch 2 attaches, then disconnects BEFORE any snapshot arrives.
	_ = c1.Close()
	_ = s1.Close()
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 2, StateVersion: 0},
	}})
	require.Eventually(t, func() bool { return cli.store.Epoch() == 2 && dials.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	curEpoch, curVer := cli.store.Cursor()
	require.Equal(t, uint32(0), curEpoch, "Cursor must be unset before first snapshot")
	require.Equal(t, uint32(0), curVer, "Cursor must be unset before first snapshot")

	_ = c2.Close()
	_ = s2.Close()

	// Attach #3: epoch 2 stages snapshot with Bob = ID 42 before Attached.
	att3 := readMockReq(t, s3)
	require.Equal(t, uint32(0), att3.GetAttach().GetResume().GetEpoch(), "Resume must advertise unset cursor before first snapshot")
	sendMockEv(t, s3, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{
				{ParticipantId: 42, UserId: "bob", SessionId: "sess-bob"},
			},
		},
	}})
	sendMockEv(t, s3, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r3"), Epoch: 2, StateVersion: 1},
	}})

	subReq := readMockReq(t, s3)
	subs := subReq.GetSubscribe().GetSubscriptions()
	require.Len(t, subs, 1)
	require.Equal(t, uint32(42), subs[0].ParticipantId, "staged epoch-2 snapshot must remap ID 7 -> 42")
}

type blockingSnapshotListener struct {
	NopListener
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (l *blockingSnapshotListener) OnStateChanged(snap CallSnapshot) {
	if snap.Epoch == 1 && snap.Version == 2 {
		l.once.Do(func() { close(l.entered) })
		<-l.release
	}
}

func TestRound4RetiringSourceSnapshotDoesNotClearCandidateRemap(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	lis := &blockingSnapshotListener{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}

	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         lis,
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			return c2, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
			CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{{ParticipantId: 7, SessionId: "sess-bob"}},
			},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{ParticipantId: 7, TrackId: 1},
	}))
	_ = readMockReq(t, s1)

	// Source sends a snapshot that blocks inside OnStateChanged.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 2, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{{ParticipantId: 7, SessionId: "sess-bob"}},
		},
	}})
	<-lis.entered

	// Ensure blocked callback is always released on test exit so Leave never waits.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(lis.release) }) }
	defer release()

	// While source's callback is blocked, trigger migration to candidate with epoch 2 (no snapshot yet).
	cli.mu.Lock()
	srcLnk := cli.lnk
	cli.mu.Unlock()
	cli.handleMigrate(srcLnk, &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 2000})
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 2, StateVersion: 0},
	}})

	// Wait until installLink finishes installing c2 and waits in beginDispatch(c2) for c1's callback.
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.state == StateAttached && cli.subsNeedRemap && cli.activeURL == "wss://sfu-b.example/signal/v2"
	}, 2*time.Second, 5*time.Millisecond)

	// Release source callback; it must NOT clear c2's subsNeedRemap!
	release()
	time.Sleep(30 * time.Millisecond)

	cli.mu.Lock()
	stillNeedsRemap := cli.subsNeedRemap
	cli.mu.Unlock()
	require.True(t, stillNeedsRemap, "retiring source snapshot callback must not clear candidate subsNeedRemap")

	// When c2 delivers epoch-2 snapshot, Bob is remapped to ID 42.
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{{ParticipantId: 42, SessionId: "sess-bob"}},
		},
	}})
	subReq := readMockReq(t, s2)
	subs := subReq.GetSubscribe().GetSubscriptions()
	require.Len(t, subs, 1)
	require.Equal(t, uint32(42), subs[0].ParticipantId)
}

func TestRound4StoreCursorUnsetWhenMissingSnapshotOrResync(t *testing.T) {
	store := NewCallStateStore()
	e, v := store.Cursor()
	require.Equal(t, uint32(0), e)
	require.Equal(t, uint32(0), v)

	store.ApplyAttachedSession(5, "s1", nil)
	e, v = store.Cursor()
	require.Equal(t, uint32(0), e)
	require.Equal(t, uint32(0), v)

	committed, _ := store.Apply(&signalv2pb.CallState{Epoch: 5, Version: 3, IsSnapshot: true})
	require.True(t, committed)
	e, v = store.Cursor()
	require.Equal(t, uint32(5), e)
	require.Equal(t, uint32(3), v)

	store.MarkResyncNeeded()
	e, v = store.Cursor()
	require.Equal(t, uint32(0), e)
	require.Equal(t, uint32(0), v)
}

func TestRound4LeaveFinalStatsDeepCopiesTracks(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)
	qln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer qln.Close()

	srvAccepted := make(chan *quic.Conn, 1)
	go func() {
		qc, acceptErr := qln.Accept(context.Background())
		if acceptErr == nil {
			srvAccepted <- qc
		}
	}()

	cliQC, err := quic.DialAddr(context.Background(), qln.Addr().String(), cliTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer cliQC.CloseWithError(0, "done")
	srvQC := <-srvAccepted
	defer srvQC.CloseWithError(0, "done")

	mc := quicmedia.NewConn(cliQC)
	defer mc.Close()

	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, mc, nil
		}),
	})
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))

	tracks := []quicmedia.TrackRxStats{{TrackID: 1, PlayedMs: 100}}
	stats := &quicmedia.StatsReport{Seq: 1, Tracks: tracks}
	// Trigger a pre-canceled Leave so Leave returns while the SendStats goroutine may still run.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = cli.Leave(cancelCtx, stats)
	for i := range 200 {
		tracks[0].PlayedMs = uint32(i)
		tracks[0].TrackID = uint32(i + 1)
	}
}

func TestRound4LeaveFinalStatsTooManyTracks(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)
	qln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer qln.Close()

	srvAccepted := make(chan *quic.Conn, 1)
	go func() {
		qc, acceptErr := qln.Accept(context.Background())
		if acceptErr == nil {
			srvAccepted <- qc
		}
	}()

	cliQC, err := quic.DialAddr(context.Background(), qln.Addr().String(), cliTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer cliQC.CloseWithError(0, "done")
	srvQC := <-srvAccepted
	defer srvQC.CloseWithError(0, "done")

	mc := quicmedia.NewConn(cliQC)
	defer mc.Close()
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, mc, nil
		}),
	})
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))

	err = cli.Leave(context.Background(), &quicmedia.StatsReport{
		Seq:    1,
		Tracks: make([]quicmedia.TrackRxStats, quicmedia.MaxStatsTracks+1),
	})
	require.ErrorIs(t, err, quicmedia.ErrInvalidStats)
}

type failOnceConn struct {
	net.Conn
	mu     sync.Mutex
	writes int
	err    error
}

func (f *failOnceConn) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	if f.writes == 1 {
		return len(p) / 2, f.err
	}
	return len(p), nil
}

func TestRound4PartialWritePoisonsWSTransport(t *testing.T) {
	cNet, sNet := net.Pipe()
	defer sNet.Close()
	boom := errors.New("partial payload timeout")
	fc := &failOnceConn{Conn: cNet, err: boom}
	wsConn := NewGobwasWSConn(fc, bufio.NewReader(fc))
	defer wsConn.Close()

	err := wsConn.WriteFrame(context.Background(), []byte("hello-world-frame"))
	require.ErrorIs(t, err, boom)

	// Subsequent WriteFrame MUST return the latched writeErr without writing to fc again.
	err2 := wsConn.WriteFrame(context.Background(), []byte("second-frame"))
	require.ErrorIs(t, err2, boom)
	fc.mu.Lock()
	require.Equal(t, 1, fc.writes)
	fc.mu.Unlock()
}

func TestRound4WSControlFrameWindowRateLimit(t *testing.T) {
	cNet, sNet := net.Pipe()
	defer sNet.Close()
	wsConn := NewGobwasWSConn(cNet, bufio.NewReader(cNet))
	defer wsConn.Close()

	// Drain client Pong frames.
	go func() {
		_, _ = io.Copy(io.Discard, sNet)
	}()

	// Interleave Ping + binary frames so consecutive control count stays 1,
	// while total control frames in 1s exceed maxControlFramesPerWindow (64).
	done := make(chan error, 1)
	go func() {
		var buf []byte
		for {
			b, err := wsConn.ReadFrame(context.Background(), buf[:0])
			if err != nil {
				done <- err
				return
			}
			buf = b
		}
	}()

	go func() {
		_ = sNet.SetWriteDeadline(time.Now().Add(2 * time.Second))
		for i := range maxControlFramesPerWindow + 2 {
			if err := ws.WriteHeader(sNet, ws.Header{Fin: true, OpCode: ws.OpPing, Length: 0}); err != nil {
				return
			}
			if i < maxControlFramesPerWindow {
				if err := wsutil.WriteServerBinary(sNet, []byte{0x01}); err != nil {
					return
				}
			}
		}
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "control frame rate exceeded")
	case <-time.After(2 * time.Second):
		t.Fatal("expected WS control frame rate limit error")
	}
}

func TestRound4DeniedRefreshRoutesToEntryWithoutWastingRetry(t *testing.T) {
	cA, sA := newPipePair()
	cB, sB := newPipePair()
	cEntry, sEntry := newPipePair()
	var entryDials atomic.Int32
	var tokCalls atomic.Int32

	cli := NewClient(ClientConfig{
		URL: "wss://entry.example/signal/v2",
		Tokens: funcToken(func(context.Context) ([]byte, error) {
			return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
		}),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		MaxRetries:       1,
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			switch target {
			case "wss://entry.example/signal/v2":
				if entryDials.Add(1) == 1 {
					return cA, nil, nil
				}
				return cEntry, nil, nil
			case "wss://evil-b.example/signal/v2":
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
		Migrate: &signalv2pb.Migrate{Url: "wss://evil-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 1000},
	}})
	_ = readMockReq(t, sB)
	_ = cA.Close()
	_ = sA.Close()
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.sourceDead
	}, time.Second, 5*time.Millisecond)

	// Deny evil-b with UNAUTHORIZED; even with MaxRetries: 1, client must route straight
	// to entry.example without consuming the retry on the skipped evil-b dial.
	sendMockEv(t, sB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
		Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_UNAUTHORIZED},
	}})
	reqEntry := readMockReq(t, sEntry)
	require.Equal(t, []byte("jwt-2"), reqEntry.GetAttach().GetJoin().GetToken())
	sendMockEv(t, sEntry, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s2", ResumeToken: []byte("re"), Epoch: 1, StateVersion: 1},
	}})
	require.Eventually(t, func() bool {
		return cli.State() == StateAttached && entryDials.Load() == 2
	}, 2*time.Second, 5*time.Millisecond)
}

func TestRound4ResumeExpiredAfterSourceLossStillColdJoins(t *testing.T) {
	cA, sA := newPipePair()
	cB1, sB1 := newPipePair()
	cB2, sB2 := newPipePair()
	var bDials atomic.Int32
	var tokCalls atomic.Int32

	cli := NewClient(ClientConfig{
		URL: "wss://entry.example/signal/v2",
		Tokens: funcToken(func(context.Context) ([]byte, error) {
			return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
		}),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		MaxRetries:       2,
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			switch target {
			case "wss://entry.example/signal/v2":
				return cA, nil, nil
			case "wss://sfu-b.example/signal/v2":
				switch bDials.Add(1) {
				case 1:
					return cB1, nil, nil
				case 2:
					return nil, nil, ErrUnavailable
				default:
					return cB2, nil, nil
				}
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
		Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 120},
	}})
	_ = readMockReq(t, sB1)
	_ = cA.Close()
	_ = sA.Close()
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.sourceDead
	}, time.Second, 5*time.Millisecond)

	// Return RESUME_EXPIRED from sfu-b AND immediately fail the first cold Join dial with
	// a transient error so runMigrate exits to attachWithRetry with refreshCode=RESUME_EXPIRED.
	sendMockEv(t, sB1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
		Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_RESUME_EXPIRED},
	}})
	reqB2 := readMockReq(t, sB2)
	require.NotEmpty(t, reqB2.GetAttach().GetJoin().GetToken(), "RESUME_EXPIRED must still cold-join even when AllowMigrate is nil")
	sendMockEv(t, sB2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s2", ResumeToken: []byte("rb2"), Epoch: 1, StateVersion: 1},
	}})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.state == StateAttached && cli.activeURL == "wss://sfu-b.example/signal/v2"
	}, 2*time.Second, 5*time.Millisecond)
}

func TestRound4AtomicReplacedClosesWhenNoActiveHandover(t *testing.T) {
	c1, s1 := newPipePair()
	lis := &recListener{}
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
		}),
	})
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))

	// Calling reconnect with CLOSE_CODE_REPLACED when no handover is active must close terminally.
	cli.reconnect(cli.lnk, signalv2pb.CloseCode_CLOSE_CODE_REPLACED)
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return lis.closed
	}, 2*time.Second, 5*time.Millisecond)
	lis.mu.Lock()
	require.Equal(t, signalv2pb.CloseCode_CLOSE_CODE_REPLACED, lis.closedCode)
	lis.mu.Unlock()
	require.Equal(t, StateClosed, cli.State())
}

type subOnAttachedListener struct {
	NopListener
	cli   *Client
	epoch atomic.Uint32
}

func (l *subOnAttachedListener) OnAttached(info AttachedInfo) {
	if info.Epoch == 2 && l.epoch.CompareAndSwap(0, 2) {
		_ = l.cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
			{ParticipantId: 42, TrackId: 1, Width: 640},
		})
	}
}

func TestRound4SubscribeInOnAttachedNotWipedByEpochSnapshot(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	lis := &subOnAttachedListener{}
	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         lis,
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			return c2, nil, nil
		}),
	})
	lis.cli = cli
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))

	_ = c1.Close()
	_ = s1.Close()
	_ = readMockReq(t, s2)
	// Epoch 2 attaches without snapshot; OnAttached calls Subscribe(42).
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 2, StateVersion: 0},
	}})
	subReq := readMockReq(t, s2)
	require.Len(t, subReq.GetSubscribe().GetSubscriptions(), 1)
	require.Equal(t, uint32(42), subReq.GetSubscribe().GetSubscriptions()[0].ParticipantId)

	// Snapshot arrives in epoch 2; Subscribe(42) must NOT be wiped.
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{{ParticipantId: 42, SessionId: "sess-bob"}},
		},
	}})
	time.Sleep(50 * time.Millisecond)
	cli.mu.Lock()
	require.Len(t, cli.subs, 1)
	require.Equal(t, uint32(42), cli.subs[0].sub.ParticipantId)
	cli.mu.Unlock()
}

func TestRound4OversizedRemappedSubscribeNotPersistedAndNoReconnect(t *testing.T) {
	c1, s1 := newPipePair()
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			return c1, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Build 5,600 participants with small IDs (1..5600) in epoch 1 whose Subscribe fits MaxMessageBytes.
	const n = 5600
	p1 := make([]*signalv2pb.Participant, n)
	p2 := make([]*signalv2pb.Participant, n)
	subs := make([]*signalv2pb.TrackSubscription, n)
	remappedSubs := make([]*signalv2pb.TrackSubscription, n)
	for i := range n {
		sess := fmt.Sprintf("s%d", i)
		p1[i] = &signalv2pb.Participant{ParticipantId: uint32(i + 1), SessionId: sess}
		// Large IDs force 4-byte varints pushing remapped Subscribe over 64 KiB.
		bigID := uint32(3000000 + i)
		p2[i] = &signalv2pb.Participant{ParticipantId: bigID, SessionId: sess}
		subs[i] = &signalv2pb.TrackSubscription{ParticipantId: uint32(i + 1), TrackId: 1, Width: 128}
		remappedSubs[i] = &signalv2pb.TrackSubscription{ParticipantId: bigID, TrackId: 1, Width: 128}
	}
	subReq := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
		Subscribe: &signalv2pb.Subscribe{Subscriptions: subs},
	}}
	require.LessOrEqual(t, subReq.SizeVT(), MaxMessageBytes)
	remappedReq := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
		Subscribe: &signalv2pb.Subscribe{Subscriptions: remappedSubs},
	}}
	require.Greater(t, remappedReq.SizeVT(), MaxMessageBytes)

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))

	// Populate epoch 1 directly in store (bypasses chunk cap for concise test) and seed
	// desired subs directly to exercise the remap MaxMessageBytes guard independently of
	// Subscribe()'s 256-entry API cap.
	committed, _ := cli.store.Apply(&signalv2pb.CallState{Epoch: 1, Version: 1, IsSnapshot: true, Participants: p1})
	require.True(t, committed)
	desired := make([]desiredSub, n)
	for i := range n {
		desired[i] = desiredSub{sessionID: fmt.Sprintf("s%d", i), sub: subs[i]}
	}
	cli.mu.Lock()
	cli.subs = desired
	cli.subsEpoch = 1
	cli.subsSet = true
	cli.subsRev = 1
	cli.mu.Unlock()

	// Move to epoch 2 where remapped IDs push Subscribe over MaxMessageBytes.
	committed, epochChanged := cli.store.Apply(&signalv2pb.CallState{Epoch: 2, Version: 1, IsSnapshot: true, Participants: p2})
	require.True(t, committed && epochChanged)
	cli.reconcileDesired(context.Background(), cli.lnk, ^uint64(0), true)

	// Must NOT persist oversized remapped subs and must NOT retire/reconnect the link.
	cli.mu.Lock()
	gotEpoch := cli.subsEpoch
	gotFirstID := cli.subs[0].sub.ParticipantId
	gotState := cli.state
	cli.mu.Unlock()
	require.Equal(t, uint32(1), gotEpoch, "oversized remapped subs must not be persisted")
	require.Equal(t, uint32(1), gotFirstID)
	require.Equal(t, StateAttached, gotState)
	require.Equal(t, int32(1), dials.Load())
}
