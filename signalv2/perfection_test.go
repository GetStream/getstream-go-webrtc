package signalv2

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type captureAttachedListener struct {
	NopListener
	ch chan AttachedInfo
}

func (l *captureAttachedListener) OnAttached(info AttachedInfo) {
	l.ch <- info
}

func TestPerfectionUnresolvedSessionIntentAndDeltaRebind(t *testing.T) {
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Pre-join session-only intent must defer wire send and populate Attach.subscribe.
	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{SessionId: "sess-bob", TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO, Rid: "h"},
	}))

	go func() {
		att := readMockReq(t, s1).GetAttach()
		require.NotNil(t, att)
		require.Len(t, att.GetSubscribe().GetSubscriptions(), 1)
		sub := att.GetSubscribe().GetSubscriptions()[0]
		require.Equal(t, uint32(0), sub.ParticipantId)
		require.Equal(t, "sess-bob", sub.SessionId)
		require.Equal(t, signalv2pb.TrackType_TRACK_TYPE_VIDEO, sub.TrackType)

		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		// Snapshot without Bob preserves intent and sends 0 empty Subscribe frames.
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
			CallState: &signalv2pb.CallState{Epoch: 1, Version: 1, IsSnapshot: true},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)

	noCtx, noCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer noCancel()
	raw, err := s1.ReadFrame(noCtx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "empty snapshot must not emit empty Subscribe, got %x", raw)

	// Delta introducing Bob resolves (10, 2) and transmits compact wire Subscribe.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 2,
			Participants: []*signalv2pb.Participant{{
				ParticipantId: 10,
				UserId:        "bob",
				SessionId:     "sess-bob",
				Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{TrackId: 2, TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	}})
	subReq := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq.GetSubscriptions(), 1)
	require.Equal(t, uint32(10), subReq.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(2), subReq.GetSubscriptions()[0].TrackId)
	require.Empty(t, subReq.GetSubscriptions()[0].SessionId)
	require.Equal(t, signalv2pb.TrackType_TRACK_TYPE_UNSPECIFIED, subReq.GetSubscriptions()[0].TrackType)

	// Metadata-only delta must NOT emit a duplicate Subscribe.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 3,
			Participants: []*signalv2pb.Participant{{
				ParticipantId: 10,
				Metadata:      &signalv2pb.ParticipantMetadata{Name: "Bob Updated"},
			}},
		},
	}})
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 3 }, time.Second, 5*time.Millisecond)
	dupCtx, dupCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer dupCancel()
	raw, err = s1.ReadFrame(dupCtx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "unchanged metadata delta must not resend Subscribe, got %x", raw)

	// Same-epoch track replacement (track 2 -> track 5) auto-rebinds and sends (10, 5).
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 4,
			Participants: []*signalv2pb.Participant{{
				ParticipantId: 10,
				Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{TrackId: 5, TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	}})
	subReq2 := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq2.GetSubscriptions(), 1)
	require.Equal(t, uint32(10), subReq2.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(5), subReq2.GetSubscriptions()[0].TrackId)

	// Bind (10, 5) in InboundTracks so clearing Bob's TrackList emits an empty Subscribe.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_SessionUpdate{
		SessionUpdate: &signalv2pb.SessionUpdate{
			InboundTracks: &signalv2pb.InboundTracks{
				IsSnapshot: true,
				Tracks: []*signalv2pb.InboundTrack{{
					ReceiverId:    1,
					ParticipantId: 10,
					TrackId:       5,
					Ssrc:          5001,
				}},
			},
		},
	}})
	require.Eventually(t, func() bool { return cli.store.HasInboundTrack(10, 5) }, time.Second, 5*time.Millisecond)

	// Explicit empty TrackList parks track_id=0 while preserving session_id intent.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 5,
			Participants: []*signalv2pb.Participant{{
				ParticipantId: 10,
				Tracks:        &signalv2pb.TrackList{},
			}},
		},
	}})
	subReqEmpty := readMockReq(t, s1).GetSubscribe()
	require.NotNil(t, subReqEmpty)
	require.Empty(t, subReqEmpty.GetSubscriptions())

	// Republishing track 8 rebinds and sends (10, 8).
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 1, Version: 6,
			Participants: []*signalv2pb.Participant{{
				ParticipantId: 10,
				Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{TrackId: 8, TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	}})
	subReq3 := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq3.GetSubscriptions(), 1)
	require.Equal(t, uint32(10), subReq3.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(8), subReq3.GetSubscriptions()[0].TrackId)
}

func TestPerfectionPIDTrackTypeImmediateAndNumericOriginEpoch(t *testing.T) {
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

	// Pre-join numeric-only intent must NOT emit Attach.subscribe on cold Join and must NOT resurrect.
	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{ParticipantId: 9, TrackId: 2},
	}))

	go func() {
		att := readMockReq(t, s1).GetAttach()
		require.Nil(t, att.GetSubscribe(), "pre-join numeric-only intent must omit Attach.subscribe on cold Join")
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1, StateVersion: 1},
		}})
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
			CallState: &signalv2pb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*signalv2pb.Participant{
					{
						ParticipantId: 7,
						UserId:        "no-sess",
						SessionId:     "",
						Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{TrackId: 14, TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO}}},
					},
					{ParticipantId: 9, UserId: "other", SessionId: "sess-other"},
				},
			},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))
	// Wait for epoch-1 snapshot and consume the replayed pre-join Subscribe(9, 2).
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)
	_ = readMockReq(t, s1)

	// (pid=7, track_id=0, track_type=VIDEO) resolves immediately to (7, 14).
	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{ParticipantId: 7, TrackId: 0, TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO},
	}))
	subReq := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq.GetSubscriptions(), 1)
	require.Equal(t, uint32(7), subReq.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(14), subReq.GetSubscriptions()[0].TrackId)
	require.Equal(t, signalv2pb.TrackType_TRACK_TYPE_UNSPECIFIED, subReq.GetSubscriptions()[0].TrackType)

	// Verify buildAttachSubscribeLocked omits numeric-only intent for cold (0) and mismatched epochs.
	cli.mu.Lock()
	attCold, _ := cli.buildAttachSubscribeLocked(0)
	attEp2, _ := cli.buildAttachSubscribeLocked(2)
	attEp1, _ := cli.buildAttachSubscribeLocked(1)
	cli.mu.Unlock()
	require.Nil(t, attCold, "numeric-only intent must not be sent on cold Attach")
	require.Nil(t, attEp2, "numeric-only intent must not be sent on mismatched epoch Attach")
	require.NotNil(t, attEp1, "numeric-only intent is valid on matching resume epoch")

	// Migrate to epoch 2: numeric-only intent from originEpoch=1 must NOT resurrect even if pid 7 exists.
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
		Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 1000},
	}})
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
		CallState: &signalv2pb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*signalv2pb.Participant{{
				ParticipantId: 7,
				UserId:        "stranger",
				SessionId:     "sess-stranger",
				Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{TrackId: 14, TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	}})
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r2b"), Epoch: 2, StateVersion: 1},
	}})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.activeURL == "wss://sfu-b.example/signal/v2" && cli.subsEpoch == 2 && len(cli.subs) == 0
	}, time.Second, 5*time.Millisecond)
}

func TestPerfectionDuplicateSubscribeSuppressed(t *testing.T) {
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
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
				Participants: []*signalv2pb.Participant{{
					ParticipantId: 10,
					SessionId:     "sess-bob",
					Tracks:        &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{{TrackId: 2, TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO}}},
				}},
			},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)

	require.NoError(t, cli.Subscribe(context.Background(), []*signalv2pb.TrackSubscription{
		{SessionId: "sess-bob", TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO},
	}))
	_ = readMockReq(t, s1)

	// Calling reconcileDesired with identical resolved subs must send nothing.
	cli.reconcileDesired(context.Background(), cli.lnk, ^uint64(0), true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	raw, err := s1.ReadFrame(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "duplicate Subscribe must be suppressed, got %x", raw)
}

func TestPerfectionAttachedInfoSessionUpdateResumeTokenAndGetters(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	c3, s3 := newPipePair()
	var dials atomic.Int32
	var sfuBDials atomic.Int32
	lis := &captureAttachedListener{ch: make(chan AttachedInfo, 4)}
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         lis,
		ReconnectBackoff: 5 * time.Second,
		MaxBackoff:       10 * time.Second,
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			if target == "wss://sfu-b.example/signal/v2" {
				if sfuBDials.Add(1) == 1 {
					return c2, nil, nil
				}
				return nil, nil, ErrUnavailable
			}
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			return c3, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	require.Equal(t, uint32(0), cli.Generation())
	require.False(t, cli.MediaCapable())
	require.Equal(t, 0, cli.MaxDatagramSize())

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
			Attached: &signalv2pb.Attached{
				SessionId:     "self",
				ResumeToken:   []byte("att-tok"),
				Epoch:         1,
				StateVersion:  1,
				SessionUpdate: &signalv2pb.SessionUpdate{ResumeToken: []byte("dir-tok")},
			},
		}})
	}()
	require.NoError(t, cli.Join(context.Background()))
	info := <-lis.ch
	require.Equal(t, "wss://sfu-a.example/signal/v2", info.URL)
	require.False(t, info.MediaCapable)
	require.Equal(t, uint32(1), info.Generation)
	require.Equal(t, uint32(1), cli.Generation())
	require.False(t, cli.MediaCapable())
	require.Equal(t, 0, cli.MaxDatagramSize())

	// Failed handover attempt must NOT bump committed Generation().
	sendMockEv(t, s1, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Migrate{
		Migrate: &signalv2pb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("m-tok"), DeadlineMs: 400},
	}})
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Close{
		Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_UNAVAILABLE},
	}})
	_ = s2.Close()
	require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, uint32(1), cli.Generation(), "failed handover must not bump committed Generation()")

	// Drop s1 so client enters Reconnecting with 5s backoff; NetworkChanged must wake it immediately
	// and send the rotated SessionUpdate.ResumeToken ("dir-tok").
	_ = s1.Close()
	_ = c1.Close()
	require.Eventually(t, func() bool { return cli.State() == StateReconnecting }, time.Second, 5*time.Millisecond)

	start := time.Now()
	require.NoError(t, cli.NetworkChanged(context.Background()))
	att3 := readMockReq(t, s3).GetAttach()
	require.Less(t, time.Since(start), time.Second, "NetworkChanged must wake reconnect backoff immediately")
	require.Equal(t, []byte("dir-tok"), att3.GetResume().GetToken(), "embedded SessionUpdate.ResumeToken must rotate resume token")
	sendMockEv(t, s3, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
		Attached: &signalv2pb.Attached{SessionId: "self", ResumeToken: []byte("r3"), Epoch: 1, StateVersion: 1},
	}})
	info3 := <-lis.ch
	require.Equal(t, info3.Generation, cli.Generation())
}

func TestPerfectionResolveSSRCMediaAndSessionIndex(t *testing.T) {
	store := NewCallStateStore()

	// Early 1-RTT InboundTracks before snapshot allows PT 96 and 111 as Opus/Unspecified.
	store.ApplyInboundTracks(1, &signalv2pb.InboundTracks{
		IsSnapshot: true,
		Tracks: []*signalv2pb.InboundTrack{{
			ReceiverId:    3,
			ParticipantId: 10,
			TrackId:       1,
			Ssrc:          9001,
		}},
	})
	early, ok := store.ResolveSSRCMedia(9001, 111)
	require.True(t, ok)
	require.Equal(t, signalv2pb.TrackType_TRACK_TYPE_UNSPECIFIED, early.TrackType)
	require.Equal(t, signalv2pb.CodecId_CODEC_ID_OPUS, early.Codec)
	_, ok = store.ResolveSSRCMedia(9001, 98)
	require.False(t, ok)

	committed, _ := store.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{
			{
				ParticipantId: 10,
				UserId:        "alice",
				SessionId:     "sess-alice-1",
				Tracks: &signalv2pb.TrackList{Tracks: []*signalv2pb.Track{
					{
						TrackId:   1,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_AUDIO,
						Encodings: []*signalv2pb.Encoding{{
							Codec:          signalv2pb.CodecId_CODEC_ID_PCMU,
							PayloadType:    0,
							RedPayloadType: 63,
						}},
						Layers: []*signalv2pb.Layer{{Ssrc: 4444}},
					},
					{
						TrackId:   2,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_AUDIO,
						Encodings: []*signalv2pb.Encoding{{
							Codec:       signalv2pb.CodecId_CODEC_ID_OPUS,
							PayloadType: 0, // non-PCMU PT 0 must be rejected
						}},
						Layers: []*signalv2pb.Layer{{Ssrc: 4445}},
					},
					{
						TrackId:   3,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_VIDEO,
						Encodings: []*signalv2pb.Encoding{{
							Codec:          signalv2pb.CodecId_CODEC_ID_VP8,
							PayloadType:    96,
							RtxPayloadType: 97,
						}},
						Layers: []*signalv2pb.Layer{{Ssrc: 5555, RtxSsrc: 5556}},
					},
					{
						TrackId:   4,
						TrackType: signalv2pb.TrackType_TRACK_TYPE_AUDIO,
						Layers:    []*signalv2pb.Layer{{Ssrc: 6666}},
					},
				}},
			},
		},
	})
	require.True(t, committed)

	// PCMU PT 0 accepted, RED PT 63 accepted, non-PCMU PT 0 rejected.
	r, ok := store.ResolveSSRCMedia(4444, 0)
	require.True(t, ok)
	require.Equal(t, signalv2pb.CodecId_CODEC_ID_PCMU, r.Codec)
	require.Equal(t, uint8(0), r.PayloadType)
	rRed, ok := store.ResolveSSRCMedia(4444, 63)
	require.True(t, ok)
	require.True(t, rRed.IsRED)
	_, ok = store.ResolveSSRCMedia(4445, 0)
	require.False(t, ok)

	// Video primary + RTX.
	rVid, ok := store.ResolveSSRCMedia(5555, 96)
	require.True(t, ok)
	require.False(t, rVid.IsRTX)
	rRTX, ok := store.ResolveSSRCMedia(5556, 97)
	require.True(t, ok)
	require.True(t, rRTX.IsRTX)

	// Audio without explicit encodings accepts 96/111, rejects others.
	_, ok = store.ResolveSSRCMedia(6666, 96)
	require.True(t, ok)
	_, ok = store.ResolveSSRCMedia(6666, 111)
	require.True(t, ok)
	_, ok = store.ResolveSSRCMedia(6666, 98)
	require.False(t, ok)

	// Zero heap allocations on ResolveSSRCMedia hot path.
	allocs := testing.AllocsPerRun(1000, func() {
		_, _ = store.ResolveSSRCMedia(4444, 0)
	})
	require.Zero(t, allocs)

	// O(1) session index tracks insert, rename, remove, and epoch change.
	pv, ok := store.ParticipantBySession("sess-alice-1")
	require.True(t, ok)
	require.Equal(t, uint32(10), pv.ParticipantID)

	committed, _ = store.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 2,
		Participants: []*signalv2pb.Participant{{ParticipantId: 10, UserId: "alice", SessionId: "sess-alice-2"}},
	})
	require.True(t, committed)
	_, ok = store.ParticipantBySession("sess-alice-1")
	require.False(t, ok)
	pv, ok = store.ParticipantBySession("sess-alice-2")
	require.True(t, ok)
	require.Equal(t, uint32(10), pv.ParticipantID)

	committed, _ = store.Apply(&signalv2pb.CallState{
		Epoch: 1, Version: 3,
		RemovedParticipantIds: []uint32{10},
	})
	require.True(t, committed)
	_, ok = store.ParticipantBySession("sess-alice-2")
	require.False(t, ok)

	committed, _ = store.Apply(&signalv2pb.CallState{
		Epoch: 2, Version: 1, IsSnapshot: true,
		Participants: []*signalv2pb.Participant{{ParticipantId: 20, UserId: "bob", SessionId: "sess-bob"}},
	})
	require.True(t, committed)
	_, ok = store.ParticipantBySession("sess-bob")
	require.True(t, ok)
}
