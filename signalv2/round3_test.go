package signalv2

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

func TestRound3CrossHostJWTBypassBlockedAfterSourceDrop(t *testing.T) {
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
				return nil, nil, closeErr{code: signalv2pb.CloseCode_CLOSE_CODE_UNAUTHORIZED}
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
	// Kill source A so runMigrate falls through to attachWithRetry on evil-b.
	_ = cA.Close()
	_ = sA.Close()
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.sourceDead
	}, time.Second, 5*time.Millisecond)
	sendMockEv(t, sB, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
		Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_UNAUTHORIZED},
	}})

	// evil-b MUST NOT receive a fresh JWT; client routes the denied refresh directly
	// to entry.example, where fallback Join obtains jwt-2 and reattaches.
	reqEntry := readMockReq(t, sEntry)
	require.Equal(t, []byte("jwt-2"), reqEntry.GetAttach().GetJoin().GetToken(), "fallback Join must go to entry.example")
	sendMockEv(t, sEntry, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s2", ResumeToken: []byte("re"), Epoch: 1, StateVersion: 1},
	}})
	require.Eventually(t, func() bool {
		return cli.State() == StateAttached
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), bDials.Load(), "cross-host evil-b must not be redialed after UNAUTHORIZED")
	require.Equal(t, int32(2), tokCalls.Load(), "only entry (initial + fallback) should obtain JWTs")
}

func TestRound3SameSessionSourceReplacedPreservesHandover(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	bStarted := make(chan struct{})
	releaseB := make(chan struct{})
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			close(bStarted)
			<-releaseB
			return c2, nil, nil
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
	require.NoError(t, cli.NetworkChanged(context.Background()))
	<-bStarted

	// SFU closes source with REPLACED while candidate attach is still in flight.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
		Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_REPLACED},
	}})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.sourceDead && cli.state == StateHandover
	}, time.Second, 5*time.Millisecond)

	close(releaseB)
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1, StateVersion: 1},
	}})
	require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
}

type allowMigrateLeaveListener struct {
	NopListener
	mu          sync.Mutex
	events      []string
	leaveClient *Client
	leaveOnConn bool
}

func (l *allowMigrateLeaveListener) OnConnectionStateChanged(from, to ClientState) {
	l.mu.Lock()
	l.events = append(l.events, fmt.Sprintf("%s->%s", from, to))
	cli := l.leaveClient
	doLeave := l.leaveOnConn && to == StateConnecting
	l.leaveOnConn = false
	l.mu.Unlock()
	if doLeave && cli != nil {
		_ = cli.Leave(context.Background(), nil)
	}
}

func (l *allowMigrateLeaveListener) OnClosed(signalv2pb.CloseCode) {
	l.mu.Lock()
	l.events = append(l.events, "closed")
	l.mu.Unlock()
}

func TestRound3AllowMigrateOutsideLockAndReentrantConnStateLeave(t *testing.T) {
	// 1. AllowMigrate calling cli.State() and cli.Leave() must not deadlock.
	var cli *Client
	c1, s1 := newPipePair()
	policyDone := make(chan struct{})
	cli = NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		AllowMigrate: func(string) bool {
			_ = cli.State()
			_ = cli.Leave(context.Background(), nil)
			close(policyDone)
			return true
		},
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
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
		Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", DeadlineMs: 1000},
	}})
	select {
	case <-policyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("AllowMigrate deadlocked calling Client.State/Leave")
	}

	// 2. Re-entrant Leave inside OnConnectionStateChanged emits [idle->connecting, connecting->closed, closed].
	lis := &allowMigrateLeaveListener{leaveOnConn: true}
	cli2 := NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			<-ctx.Done()
			return nil, nil, ctx.Err()
		}),
	})
	lis.mu.Lock()
	lis.leaveClient = cli2
	lis.mu.Unlock()
	require.ErrorIs(t, cli2.Join(context.Background()), ErrClosed)
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.events) == 3
	}, 2*time.Second, 5*time.Millisecond)
	lis.mu.Lock()
	require.Equal(t, []string{"idle->connecting", "connecting->closed", "closed"}, lis.events)
	lis.mu.Unlock()
}

func TestRound3StagedEpochSnapshotAndPersistRemapAndStateInvariants(t *testing.T) {
	// 1. Nested cap cloning must not retain oversized backing arrays.
	s := NewCallStateStore()
	bigLayers := make([]*signalv2pb.Layer, 1000)
	for i := range bigLayers {
		bigLayers[i] = &signalv2pb.Layer{Ssrc: uint32(i + 1)}
	}
	res, _, _ := s.ApplyWithDelta(&signalv2pb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{
			ParticipantId: 1,
			UserId:        "u1",
			Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{TrackId: 1, Layers: bigLayers}}},
			Metadata:      &signalv2pb.ParticipantMetadata{Name: "u1", Roles: make([]string, 500)},
		}},
	})
	require.Equal(t, ApplyCommitted, res)
	snap := s.Snapshot()
	require.LessOrEqual(t, cap(snap.Participants[0].Tracks[0].Layers), maxTrackLayers)
	require.LessOrEqual(t, cap(snap.Participants[0].Metadata.Roles), maxMetadataRoles)

	// 2. ForEachParticipant calling Snapshot() on dirty cache must not deadlock.
	s.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 2,
		Participants: []*signalv2pb.Participant{{ParticipantId: 1, Backstage: true}},
	})
	forDone := make(chan struct{})
	go func() {
		s.ForEachParticipant(func(ParticipantView) bool {
			_ = s.Snapshot()
			return true
		})
		close(forDone)
	}()
	select {
	case <-forDone:
	case <-time.After(time.Second):
		t.Fatal("ForEachParticipant deadlocked calling Snapshot")
	}

	// 3. Same-commit upsert + remove coalesces against final membership.
	res, _, delta := s.ApplyWithDelta(&signalv2pb.CallState{
		Epoch: 1, Version: 3,
		ChunkIndex:   0,
		MoreChunks:   true,
		Participants: []*signalv2pb.Participant{{ParticipantId: 2, UserId: "temp"}},
	})
	require.Equal(t, ApplyIncomplete, res)
	res, _, delta = s.ApplyWithDelta(&signalv2pb.CallState{
		Epoch: 1, Version: 3,
		ChunkIndex:            1,
		MoreChunks:            false,
		RemovedParticipantIds: []uint32{2},
	})
	require.Equal(t, ApplyCommitted, res)
	require.Empty(t, delta.Participants)

	// 4. Snapshot cache epoch initialized properly (0 -> 7) and PinsChanged set on empty snapshot.
	s2 := NewCallStateStore()
	require.Equal(t, uint32(0), s2.Snapshot().Epoch)
	s2.ApplyAttachedSession(7, "sess", nil)
	require.Equal(t, uint32(7), s2.Snapshot().Epoch)
	res, _, d := s2.ApplyWithDelta(&signalv2pb.CallState{
		Epoch: 7, Version: 1, IsSnapshot: true,
		Pins: &signalv2pb.PinList{ParticipantIds: []uint32{1}},
	})
	require.Equal(t, ApplyCommitted, res)
	require.True(t, d.PinsChanged)
	res, _, d = s2.ApplyWithDelta(&signalv2pb.CallState{
		Epoch: 7, Version: 2, IsSnapshot: true, // omits Pins -> clears pins
	})
	require.Equal(t, ApplyCommitted, res)
	require.True(t, d.PinsChanged)
	require.Empty(t, d.Pins)

	// 5. Participant IDs > 0xFFFFFF rejected in state store and PackParticipantState.
	require.Equal(t, uint32(0), PackParticipantState(maxParticipantID+1, 3, true, 31))
	res, _, _ = s2.ApplyWithDelta(&signalv2pb.CallState{
		Epoch: 7, Version: 3, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{ParticipantId: maxParticipantID + 1, UserId: "bad"}},
	})
	require.Equal(t, ApplyCommitted, res)
	require.Empty(t, s2.Snapshot().Participants)

	// 6. Staged new-epoch snapshot sends remapped Subscribe immediately AND persists remapped ID.
	c1, s1 := newPipePair()
	c2, s2p := newPipePair()
	var idx atomic.Int32
	cli := NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if idx.Add(1) == 1 {
				return c1, nil, nil
			}
			return c2, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
			CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{{ParticipantId: 7, UserId: "bob", SessionId: "sess-bob"}},
			},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)
	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{ParticipantId: 7, TrackId: 1, Width: 640},
	}))
	_ = readMockReq(t, s1)

	// Migrate to epoch 2 where Bob is now 42, with the epoch-2 snapshot STAGED before Attached!
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
		Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 2000},
	}})
	_ = readMockReq(t, s2p)
	sendMockEv(t, s2p, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{{ParticipantId: 42, UserId: "bob", SessionId: "sess-bob"}},
		},
	}})
	sendMockEv(t, s2p, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 2, StateVersion: 1},
	}})
	remapSub := readMockReq(t, s2p)
	require.Len(t, remapSub.GetSubscribe().GetSubscriptions(), 1)
	require.Equal(t, uint32(42), remapSub.GetSubscribe().GetSubscriptions()[0].ParticipantId)
	cli.mu.Lock()
	require.Len(t, cli.subs, 1)
	require.Equal(t, uint32(42), cli.subs[0].sub.ParticipantId)
	cli.mu.Unlock()
}

func TestRound3MaxRetriesErrClosedFinishesClose(t *testing.T) {
	cli := NewClient(ClientConfig{
		URL:        "wss://sfu-a.example/signal/v2",
		Tokens:     staticToken("jwt"),
		Listener:   NopListener{},
		MaxRetries: 1,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return nil, nil, ErrClosed
		}),
	})
	err := cli.Join(context.Background())
	require.Error(t, err)
	require.Equal(t, StateClosed, cli.State())
}
