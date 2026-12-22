package piccolo

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

func TestAttachSubscribeCrossSFU1RTTNoFollowUp(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			return c2, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Initial join with no subscriptions: Attach.subscribe must be absent (nil).
	go func() {
		req := readMockReq(t, s1)
		require.Nil(t, req.GetAttach().GetSubscribe(), "unset subs must omit Attach.subscribe")
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{{
					ParticipantId: 7,
					SessionId:     "sess-bob",
					Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
						TrackId:   10,
						TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO,
					}}},
				}},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

	// Publish Video OUT and Subscribe to Bob's Video IN.
	pubTrack := &piccolopb.Track{
		TrackId:   1,
		TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO,
		Layers:    []*piccolopb.Layer{{Ssrc: 111}},
	}
	require.NoError(t, cli.Publish(context.Background(), []*piccolopb.Track{pubTrack}))
	require.NotNil(t, readMockReq(t, s1).GetPublish())

	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 10, Width: 640, Height: 360, MaxFps: 30},
	}))
	sub1 := readMockReq(t, s1).GetSubscribe().GetSubscriptions()
	require.Len(t, sub1, 1)
	require.Equal(t, uint32(7), sub1[0].ParticipantId)
	require.Equal(t, uint32(10), sub1[0].TrackId)
	require.Empty(t, sub1[0].SessionId)

	// Cross-SFU migration to SFU-B (epoch 2, Bob moves from ID 7 -> 42).
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 1000},
	})

	att2 := readMockReq(t, s2).GetAttach()
	require.NotNil(t, att2)
	require.NotNil(t, att2.GetActiveTracks())
	require.Len(t, att2.GetActiveTracks().GetTracks(), 1)
	require.Equal(t, uint32(1), att2.GetActiveTracks().GetTracks()[0].TrackId)
	attSubs := att2.GetSubscribe().GetSubscriptions()
	require.Len(t, attSubs, 1)
	require.Equal(t, uint32(0), attSubs[0].ParticipantId, "never send old numeric participant_id with session_id on Attach")
	require.Equal(t, "sess-bob", attSubs[0].SessionId)
	require.Equal(t, uint32(10), attSubs[0].TrackId)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_VIDEO, attSubs[0].TrackType)
	require.Equal(t, uint32(640), attSubs[0].Width)

	// SFU-B binds Video OUT and Video IN in Flight 1 and stages epoch-2 snapshot.
	sendMockEv(t, s2, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 42,
				SessionId:     "sess-bob",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
					TrackId:   10,
					TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO,
				}}},
			}},
		},
	})
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{
			SessionId:   "self",
			ResumeToken: []byte("r2b"),
			Epoch:       2,
			SessionUpdate: &piccolopb.SessionUpdate{
				InboundTracks: &piccolopb.InboundTracks{
					IsSnapshot: true,
					Tracks: []*piccolopb.InboundTrack{{
						ReceiverId:    1,
						ParticipantId: 42,
						TrackId:       10,
						Ssrc:          555,
					}},
				},
			},
		},
	})

	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.activeURL == "wss://sfu-b.example/signal/v2" && cli.subsEpoch == 2 && cli.subs[0].sub.ParticipantId == 42
	}, 2*time.Second, 5*time.Millisecond)

	// Expect ZERO follow-up Subscribe or Publish requests on s2 (only Close on s1).
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	raw, err := s2.ReadFrame(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "expected 0 follow-up requests after 1-RTT Attach.subscribe, got %x", raw)
}

func TestAttachSubscribeOldSFUIgnoresAndClientReconciles(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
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
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{{
					ParticipantId: 7,
					SessionId:     "sess-bob",
					Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 10, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
				}},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 10, Width: 320},
	}))
	_ = readMockReq(t, s1)

	// Migrate to old SFU-B that ignores Attach.subscribe (returns no InboundTracks).
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 1000},
	})
	att2 := readMockReq(t, s2).GetAttach()
	require.Len(t, att2.GetSubscribe().GetSubscriptions(), 1)
	sendMockEv(t, s2, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 42,
				SessionId:     "sess-bob",
				Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 10, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r2b"), Epoch: 2},
	})

	// Because InboundTracks lacks (42, 10), client must fall back to a compact Subscribe request.
	subReq := readMockReq(t, s2).GetSubscribe()
	require.NotNil(t, subReq)
	require.Len(t, subReq.GetSubscriptions(), 1)
	got := subReq.GetSubscriptions()[0]
	require.Equal(t, uint32(42), got.ParticipantId)
	require.Equal(t, uint32(10), got.TrackId)
	require.Empty(t, got.SessionId)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED, got.TrackType)
}

func TestAttachSubscribeBridgedTrackIDChangeResolvesViaTrackType1RTT(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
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
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{{
					ParticipantId: 7,
					SessionId:     "sess-bridged",
					Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 10, TrackType: piccolopb.TrackType_TRACK_TYPE_SCREEN_SHARE}}},
				}},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 10, Width: 1280},
	}))
	_ = readMockReq(t, s1)

	// Migrate to SFU-B where bridged publisher changed participant_id (7->55) AND track_id (10->99).
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 1000},
	})
	attSub := readMockReq(t, s2).GetAttach().GetSubscribe().GetSubscriptions()[0]
	require.Equal(t, uint32(0), attSub.ParticipantId)
	require.Equal(t, "sess-bridged", attSub.SessionId)
	require.Equal(t, uint32(10), attSub.TrackId)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_SCREEN_SHARE, attSub.TrackType)

	sendMockEv(t, s2, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 55,
				SessionId:     "sess-bridged",
				Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 99, TrackType: piccolopb.TrackType_TRACK_TYPE_SCREEN_SHARE}}},
			}},
		},
	})
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{
			SessionId:   "self",
			ResumeToken: []byte("r2b"),
			Epoch:       2,
			SessionUpdate: &piccolopb.SessionUpdate{
				InboundTracks: &piccolopb.InboundTracks{
					IsSnapshot: true,
					Tracks: []*piccolopb.InboundTrack{{
						ReceiverId:    2,
						ParticipantId: 55,
						TrackId:       99,
						Ssrc:          777,
					}},
				},
			},
		},
	})

	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.subsEpoch == 2 && cli.subs[0].sub.ParticipantId == 55 && cli.subs[0].sub.TrackId == 99
	}, 2*time.Second, 5*time.Millisecond)

	// Resolved via track_type fallback and already bound in Flight 1 => 0 follow-up Subscribe.
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	raw, err := s2.ReadFrame(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "expected 0 follow-up Subscribe after track_type fallback, got %x", raw)
}

func TestAttachSubscribeConcurrentUpdateDuringAttachReconciles(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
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
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{
					{ParticipantId: 7, SessionId: "sess-bob", Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 10, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}}},
					{ParticipantId: 8, SessionId: "sess-carol", Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 20, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}}},
				},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 10, Width: 320},
	}))
	_ = readMockReq(t, s1)

	// Start migration to SFU-B; Attach carries only Bob.
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 1000},
	})
	att2 := readMockReq(t, s2).GetAttach()
	require.Len(t, att2.GetSubscribe().GetSubscriptions(), 1)
	require.Equal(t, "sess-bob", att2.GetSubscribe().GetSubscriptions()[0].SessionId)

	// While Attach to SFU-B is in flight, user replaces subscription with Carol!
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 8, TrackId: 20, Width: 640},
	}))
	_ = readMockReq(t, s1)

	// SFU-B replies with Bob bound (matching stale Attach) and epoch-2 snapshot.
	sendMockEv(t, s2, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{
				{ParticipantId: 42, SessionId: "sess-bob", Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 10, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}}},
				{ParticipantId: 43, SessionId: "sess-carol", Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 20, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}}},
			},
		},
	})
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{
			SessionId:   "self",
			ResumeToken: []byte("r2b"),
			Epoch:       2,
			SessionUpdate: &piccolopb.SessionUpdate{
				InboundTracks: &piccolopb.InboundTracks{
					IsSnapshot: true,
					Tracks: []*piccolopb.InboundTrack{{
						ReceiverId:    1,
						ParticipantId: 42,
						TrackId:       10,
						Ssrc:          555,
					}},
				},
			},
		},
	})

	// Because userSubsRev advanced while Attach was in flight, client MUST reconcile Carol (43, 20).
	subReq := readMockReq(t, s2).GetSubscribe()
	require.NotNil(t, subReq)
	require.Len(t, subReq.GetSubscriptions(), 1)
	require.Equal(t, uint32(43), subReq.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(20), subReq.GetSubscriptions()[0].TrackId)
	require.Empty(t, subReq.GetSubscriptions()[0].SessionId)
}

func TestSubscribeValidationRulesAndAttachSizeGuard(t *testing.T) {
	cli := NewClient(ClientConfig{URL: "wss://entry.example/signal/v2", Tokens: staticToken("jwt"), Listener: NopListener{}})

	require.ErrorIs(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{nil}), ErrInvalid)
	require.ErrorIs(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{{TrackId: 1}}), ErrInvalid)
	require.ErrorIs(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{{ParticipantId: 1}}), ErrInvalid)
	require.ErrorIs(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{{SessionId: strings.Repeat("a", 257), TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}), ErrInvalid)
	require.ErrorIs(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{{SessionId: "\xff", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}), ErrInvalid)
	require.ErrorIs(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{{ParticipantId: 1, TrackId: 1, Rid: strings.Repeat("r", 17)}}), ErrInvalid)
	require.ErrorIs(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{{ParticipantId: 1, TrackId: 1, Rid: "\xff"}}), ErrInvalid)

	tooMany := make([]*piccolopb.TrackSubscription, maxSubscriptions+1)
	for i := range tooMany {
		tooMany[i] = &piccolopb.TrackSubscription{ParticipantId: uint32(i + 1), TrackId: 1}
	}
	require.ErrorIs(t, cli.Subscribe(context.Background(), tooMany), ErrInvalid)

	// SessionId + TrackType without numeric IDs is valid.
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{SessionId: "sess-remote", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO, Width: 640},
	}))

	// Size guard: when ActiveTracks + Subscribe push Attach over MaxMessageBytes,
	// Attach.subscribe is omitted and attachSentSubs is false so reconcileDesired sends it.
	c1, s1 := newPipePair()
	var layers []*piccolopb.Layer
	for i := uint32(1); i <= 7000; i++ {
		layers = append(layers, &piccolopb.Layer{Ssrc: i, RtxSsrc: i + 10000})
		if TypedFrameSize(&piccolopb.Attach{
			Mode:         &piccolopb.Attach_Join{Join: &piccolopb.Join{Token: []byte("jwt")}},
			Generation:   1,
			ActiveTracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 1, Layers: layers}}},
		}) >= MaxMessageBytes-300 {
			break
		}
	}
	cli2 := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
		}),
	})
	defer func() { _ = cli2.Leave(context.Background(), nil) }()
	cli2.tracks = []*piccolopb.Track{{TrackId: 1, Layers: layers}}
	cli2.tracksSet = true
	bigSubs := make([]*piccolopb.TrackSubscription, 20)
	for i := range bigSubs {
		bigSubs[i] = &piccolopb.TrackSubscription{SessionId: strings.Repeat("s", 100), TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}
	}
	require.NoError(t, cli2.Subscribe(context.Background(), bigSubs))

	go func() {
		att := readMockReq(t, s1).GetAttach()
		require.Nil(t, att.GetSubscribe(), "oversized Attach must omit Attach.subscribe")
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli2.Join(context.Background()))
	// Because Attach.subscribe was omitted and bigSubs are session_id-only,
	// once the snapshot arrives the client resolves them and sends compact Subscribe.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 12,
				SessionId:     strings.Repeat("s", 100),
				Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 5, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	gotSub := readMockReq(t, s1).GetSubscribe()
	require.NotNil(t, gotSub)
	require.Len(t, gotSub.GetSubscriptions(), len(bigSubs))
	require.Equal(t, uint32(12), gotSub.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(5), gotSub.GetSubscriptions()[0].TrackId)
	require.Empty(t, gotSub.GetSubscriptions()[0].SessionId)
}

func TestResumeSendsEmptyTrackListAfterUnpublishWhileDisconnected(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	allowDial2 := make(chan struct{})
	dial2Started := make(chan struct{})
	dials := 0
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			dials++
			if dials == 1 {
				return c1, nil, nil
			}
			close(dial2Started)
			select {
			case <-allowDial2:
				return c2, nil, nil
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	go func() {
		att := readMockReq(t, s1).GetAttach()
		require.Nil(t, att.GetActiveTracks(), "initial Join before Publish leaves active_tracks unset")
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))

	require.NoError(t, cli.Publish(context.Background(), []*piccolopb.Track{{
		TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO, Layers: []*piccolopb.Layer{{Ssrc: 100}},
	}}))
	require.NotNil(t, readMockReq(t, s1).GetPublish())

	// Simulate disconnect, unpublish all tracks while disconnected, then verify Resume sends non-nil empty TrackList.
	_ = s1.Close()
	_ = c1.Close()
	select {
	case <-dial2Started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconnect dial")
	}
	require.NoError(t, cli.Publish(context.Background(), nil))
	close(allowDial2)

	att2 := readMockReq(t, s2).GetAttach()
	require.NotNil(t, att2)
	require.NotNil(t, att2.GetActiveTracks(), "Resume after unpublishing all tracks must send explicit empty TrackList")
	require.Empty(t, att2.GetActiveTracks().GetTracks())
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 1},
	})
}
