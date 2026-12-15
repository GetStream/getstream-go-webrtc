package rtc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sfu_events "github.com/GetStream/protocol/protobuf/video/sfu/event"
	sfu_models "github.com/GetStream/protocol/protobuf/video/sfu/models"
	"github.com/GetStream/protocol/protobuf/video/sfu/signal_rpc"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/coordinator"
	"github.com/GetStream/getstream-go-webrtc/coordinator/models"
	"github.com/GetStream/getstream-go-webrtc/internal/testutil"
	"github.com/GetStream/getstream-go-webrtc/jointrace"
	"github.com/GetStream/getstream-go-webrtc/signal"
)

// mediaSFU is a fake SFU with a real peer connection per client peer: it answers the
// publisher, offers alice's audio to the subscriber, and routes trickled candidates.
type mediaSFU struct {
	fake       *testutil.FakeSFU
	pub, sub   *sfuWebRTCPeer
	aliceAudio *webrtc.TrackLocalStaticSample
	// holdAnswers, when set, holds every SendAnswer until it is closed.
	holdAnswers atomic.Pointer[chan struct{}]
	// fastJoined is set once a FastJoin has reached the SFU, which has then
	// authenticated its token.
	fastJoined atomic.Bool
}

func newMediaSFU(t *testing.T, opts ...testutil.FakeSFUOption) *mediaSFU {
	t.Helper()

	m := &mediaSFU{}
	var pub, sub atomic.Pointer[sfuWebRTCPeer]
	callState := &sfu_models.CallState{
		Participants: []*sfu_models.Participant{
			{UserId: "alice", SessionId: "session-a", TrackLookupPrefix: "prefix-a"},
		},
		ParticipantCount: &sfu_models.ParticipantCount{Total: 2},
	}
	opts = append([]testutil.FakeSFUOption{
		testutil.WithJoinResponse(&sfu_events.JoinResponse{CallState: callState}),
		testutil.WithSignalRPC(testutil.SignalRPC{
			// As the SFU's: the publisher answered, and the subscriber offered alice's
			// audio, which a fast-joined participant is subscribed to.
			FastJoin: func(_ context.Context, req *signal_rpc.FastJoinRequest) (*signal_rpc.FastJoinResponse, error) {
				m.fastJoined.Store(true)
				resp := &signal_rpc.FastJoinResponse{
					CallState:               callState,
					SubscriberNegotiationId: 1,
					ServerTimings:           []*signal_rpc.ServerTiming{{Name: "total", DurationMs: 2}},
				}
				if req.GetPublisherSdp() != "" {
					answer, err := pub.Load().Answer(req.GetPublisherSdp())
					if err != nil {
						return nil, err
					}
					resp.PublisherSdp = answer
				}
				offer, err := sub.Load().Offer()
				if err != nil {
					return nil, err
				}
				resp.SubscriberSdp = offer
				return resp, nil
			},
			SetPublisher: func(_ context.Context, req *signal_rpc.SetPublisherRequest) (*signal_rpc.SetPublisherResponse, error) {
				answer, err := pub.Load().Answer(req.GetSdp())
				if err != nil {
					return nil, err
				}
				return &signal_rpc.SetPublisherResponse{Sdp: answer}, nil
			},
			SendAnswer: func(ctx context.Context, req *signal_rpc.SendAnswerRequest) (*signal_rpc.SendAnswerResponse, error) {
				if hold := m.holdAnswers.Load(); hold != nil {
					select {
					case <-*hold:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				if err := sub.Load().AcceptAnswer(req.GetSdp()); err != nil {
					return nil, err
				}
				return &signal_rpc.SendAnswerResponse{}, nil
			},
			IceTrickle: func(_ context.Context, trickle *sfu_models.ICETrickle) (*signal_rpc.ICETrickleResponse, error) {
				peer := pub.Load()
				if trickle.GetPeerType() == sfu_models.PeerType_PEER_TYPE_SUBSCRIBER {
					peer = sub.Load()
				}
				if err := peer.AddRemoteCandidate(trickle.GetIceCandidate()); err != nil {
					return nil, err
				}
				return &signal_rpc.ICETrickleResponse{}, nil
			},
			UpdateSubscriptions: func(context.Context, *signal_rpc.UpdateSubscriptionsRequest) (*signal_rpc.UpdateSubscriptionsResponse, error) {
				return &signal_rpc.UpdateSubscriptionsResponse{}, nil
			},
		}),
	}, opts...)
	m.fake = testutil.NewFakeSFU(opts...)
	t.Cleanup(m.fake.Close)

	m.pub = newSFUWebRTCPeer(t, m.fake, sfu_models.PeerType_PEER_TYPE_PUBLISHER_UNSPECIFIED)
	m.sub = newSFUWebRTCPeer(t, m.fake, sfu_models.PeerType_PEER_TYPE_SUBSCRIBER)
	pub.Store(m.pub)
	sub.Store(m.sub)

	var err error
	m.aliceAudio, err = webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus}, "audio", "prefix-a:TRACK_TYPE_AUDIO",
	)
	require.NoError(t, err)
	_, err = m.sub.PC.AddTrack(m.aliceAudio)
	require.NoError(t, err)
	return m
}

// newTracedCall is newFakeSFUCall with client options, and signal options for the SFU.
func newTracedCall(t *testing.T, sfu *testutil.FakeSFU, clientOpts []Option, signalOpts ...signal.Option) *Call {
	t.Helper()

	const userID = "fake-sfu-user"
	token, err := testutil.GenerateToken("test-api-key", "test-api-secret", userID, time.Hour)
	require.NoError(t, err)

	clientOpts = append([]Option{WithoutCoordinatorWS(), WithoutKeepWarm()}, clientOpts...)
	client, err := NewClient(token.APIKey, User{ID: userID}, StaticToken(token.Token), clientOpts...)
	require.NoError(t, err)

	cred := fakeSFUCredentials(sfu, "sfu-fake", token.Token)
	call := newCall(client, testutil.DefaultCallType, "fake-sfu-call-id")
	call.GetCred = func(bool, string) (models.Credentials, error) { return cred, nil }
	call.getPeer().client.Store(signal.NewClient(cred, call, append(call.signalOptions(), signalOpts...)...))
	call.SetCredentials(cred)
	call.onceConnect.Do(func() {})
	t.Cleanup(func() { call.callCancel() })
	return call
}

// joinWithMedia runs a whole join the way an agent does: Join, publish a track and
// subscribe to alice's, and waits for media both ways. It returns the trace handed to
// OnJoinTrace and when Join was called.
func joinWithMedia(t *testing.T, m *mediaSFU, call *Call) (jointrace.Trace, time.Time) {
	t.Helper()

	traces := make(chan jointrace.Trace, 1)
	call.OnJoinTrace(func(tr jointrace.Trace) { traces <- tr })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	joinCalled := time.Now()
	_, err := call.Join(ctx,
		WithOnTrack(SubscriberFunc(func(OnTrackReceived) {})),
		WithPublisherPeerConfiguration(loopbackPeerConfig()),
		WithSubscriberPeerConfiguration(loopbackPeerConfig()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = call.Leave("test over") })

	audio, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus}, "audio", "prefix:TRACK_TYPE_AUDIO",
	)
	require.NoError(t, err)
	_, err = call.AddTrack(&sfu_models.TrackInfo{
		TrackId:   "published-audio",
		TrackType: sfu_models.TrackType_TRACK_TYPE_AUDIO,
	}, audio)
	require.NoError(t, err)
	go writeSamplesUntilDone(ctx, audio)

	require.NoError(t, call.SubscribeToTracks(ctx, &signal_rpc.TrackSubscriptionDetails{
		UserId: "alice", SessionId: "session-a", TrackType: sfu_models.TrackType_TRACK_TYPE_AUDIO,
	}))
	offer, err := m.sub.Offer()
	require.NoError(t, err)
	require.NoError(t, m.fake.Send(&sfu_events.SfuEvent{
		EventPayload: &sfu_events.SfuEvent_SubscriberOffer{
			SubscriberOffer: &sfu_events.SubscriberOffer{Sdp: offer, NegotiationId: 1},
		},
	}, iceTimeout))
	go writeSamplesUntilDone(ctx, m.aliceAudio)

	select {
	case tr := <-traces:
		return tr, joinCalled
	case <-time.After(iceTimeout):
		t.Fatalf("OnJoinTrace never fired; recorded so far:\n%s", call.JoinTrace())
		return jointrace.Trace{}, time.Time{}
	}
}

// TestJoinTraceRecordsTheLegacyJoin joins with media both ways and checks the trace has
// every step of today's join the fake exercises (all but the coordinator's), each after
// what it depends on, and that its critical path accounts for the whole join.
func TestJoinTraceRecordsTheLegacyJoin(t *testing.T) {
	t.Parallel()

	m := newMediaSFU(t)
	call := newTracedCall(t, m.fake, nil)
	trace, joinCalled := joinWithMedia(t, m, call)
	t.Logf("\n%s", trace)

	for _, name := range []string{
		jointrace.PCsCreate, jointrace.SFUWSDial, jointrace.SFUJoin,
		jointrace.PubDebounce, jointrace.PubOffer, jointrace.PubSetPublisher,
		jointrace.PubSFUCandidates, jointrace.PubTrickleOut, jointrace.PubICE, jointrace.PubDTLS, jointrace.PubRTP,
		jointrace.SubSubscribe, jointrace.SubDebounce, jointrace.SubOffer, jointrace.SubSendAnswer,
		jointrace.SubICE, jointrace.SubDTLS, jointrace.SubRTP,
		jointrace.SFUWSDial + jointrace.DetailTCP, jointrace.SFUWSDial + jointrace.DetailFirstByte,
	} {
		_, ok := trace.Span(name)
		require.True(t, ok, "no %s span", name)
	}

	for _, s := range trace.Spans {
		require.False(t, s.End.Before(s.Start), s.Name)
		require.False(t, s.Start.Before(trace.Origin), s.Name)
		for _, dep := range s.After {
			d, ok := trace.Span(dep)
			if !ok {
				continue
			}
			require.False(t, s.End.Before(d.Start), "%s ends before %s, which it depends on, starts", s.Name, dep)
		}
	}
	require.Positive(t, trace.RTT[jointrace.PeerSFU], "the SFU websocket's TCP connect")
	require.Positive(t, trace.RTT[jointrace.PeerUDP], "the ICE pair's RTT")

	path := trace.CriticalPath()
	require.Equal(t, []string{jointrace.PCsCreate, jointrace.SFUWSDial, jointrace.SFUJoin},
		path.Names()[:3])
	last := path.Steps[len(path.Steps)-1].Span
	require.Contains(t, jointrace.Terminals, last.Name)
	measured := last.End.Sub(joinCalled)
	require.InDelta(t, float64(measured), float64(path.Total), float64(5*time.Millisecond),
		"the critical path (%s, %s waiting) accounts for Join to the last first RTP (%s)",
		path.Total, path.Wait, measured)

	require.GreaterOrEqual(t, len(call.JoinTrace().Spans), len(trace.Spans),
		"JoinTrace returns what OnJoinTrace got, and anything recorded since")
}

// TestJoinTraceWithNetworkDelay joins over a simulated 100 ms network: every step is
// then a whole number of round trips, which is what the trace has to show.
func TestJoinTraceWithNetworkDelay(t *testing.T) {
	t.Parallel()

	const rtt = 100 * time.Millisecond
	m := newMediaSFU(t, testutil.WithTLS())
	call := newTracedCall(t, m.fake, []Option{WithNetworkDelay(rtt)}, signal.WithTLSConfig(m.fake.TLSConfig()))
	trace, _ := joinWithMedia(t, m, call)
	t.Logf("\n%s", trace)

	within := func(name string, want float64, got time.Duration) {
		t.Helper()
		exact := time.Duration(want * float64(rtt))
		require.InDelta(t, float64(exact), float64(got), max(float64(exact)/10, float64(rtt)/4),
			"%s: want %.1f RTT (%s), got %s", name, want, exact, got)
	}
	withinTLS := func(name string, want float64, got time.Duration) {
		t.Helper()
		exact := time.Duration(want * float64(rtt))
		// ECDSA handshake CPU under -race on shared CI runners can add ~50ms on top
		// of the network RTT; 0.75 RTT still catches an extra round trip (>= 1.0 RTT).
		require.InDelta(t, float64(exact), float64(got), max(float64(exact)/10, float64(rtt)*3/4),
			"%s: want %.1f RTT (%s), got %s", name, want, exact, got)
	}
	span := func(name string) jointrace.Span {
		t.Helper()
		s, ok := trace.Span(name)
		require.True(t, ok, "no %s span", name)
		return s
	}

	within("RTT sfu", 1, trace.RTT[jointrace.PeerSFU])
	within("RTT udp", 1, trace.RTT[jointrace.PeerUDP])
	// TCP, TLS 1.3, then the websocket upgrade.
	withinTLS(jointrace.SFUWSDial, 3, span(jointrace.SFUWSDial).Duration())
	within(jointrace.SFUJoin, 1, span(jointrace.SFUJoin).Duration())
	within(jointrace.SFUWSDial+jointrace.DetailTCP, 1, span(jointrace.SFUWSDial+jointrace.DetailTCP).Duration())
	withinTLS(jointrace.SFUWSDial+jointrace.DetailTLS, 1, span(jointrace.SFUWSDial+jointrace.DetailTLS).Duration())
	within(jointrace.SFUWSDial+jointrace.DetailFirstByte, 1, span(jointrace.SFUWSDial+jointrace.DetailFirstByte).Duration())
}

func TestJoinTraceIgnoresRepairsAfterTheFirstJoin(t *testing.T) {
	t.Parallel()

	var j joinTracer
	first := j.begin(time.Now(), false)
	require.NotNil(t, first)
	require.Same(t, first, j.begin(time.Now(), true), "a retry of the first join still records")

	j.markJoined()
	require.Nil(t, j.begin(time.Now(), true), "a reconnect after the join does not")
	first.Add(jointrace.Span{Name: jointrace.SFUJoin, Start: time.Now(), End: time.Now()})
	require.False(t, first.Has(jointrace.SFUJoin), "and the trace is sealed")
	j.timer.Stop()
}

// TestJoinTraceOfASecondJoinOnTheSameClient is the warm join: the client's coordinator
// connection is already open, so the second call's trace starts at its Join, its
// coordinator request pays one round trip, and that round trip is counted in the RTT
// the client measured on its first join.
func TestJoinTraceOfASecondJoinOnTheSameClient(t *testing.T) {
	t.Parallel()

	const rtt = 50 * time.Millisecond
	const userID = "warm-user"
	sfu := testutil.NewFakeSFU()
	t.Cleanup(sfu.Close)
	token, err := testutil.GenerateToken("test-api-key", "test-api-secret", userID, time.Hour)
	require.NoError(t, err)
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(models.JoinCallResponse{Credentials: fakeSFUCredentials(sfu, "sfu-fake", token.Token)})
	}))
	t.Cleanup(coord.Close)

	client, err := NewClient(token.APIKey, User{ID: userID}, StaticToken(token.Token),
		WithCoordinatorOptions(coordinator.ApiURL(coord.URL)),
		WithoutCoordinatorWS(), WithoutKeepWarm(), WithNetworkDelay(rtt))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	join := func(id string) jointrace.Trace {
		t.Helper()
		call := client.Call(testutil.DefaultCallType, id)
		call.onceConnect.Do(func() {})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := call.Join(ctx, WithJoinFlow(JoinFlowLegacy))
		require.NoError(t, err)
		trace := call.JoinTrace()
		require.NoError(t, call.Leave("test over"))
		return trace
	}
	first, second := join("cold-call"), join("warm-call")

	_, dialed := first.Span(jointrace.CoordJoin + jointrace.DetailTCP)
	require.True(t, dialed, "the first join opens the coordinator connection")
	require.InDelta(t, float64(rtt), float64(first.RTT[jointrace.PeerCoordinator]), float64(rtt)/4)

	require.Equal(t, second.JoinAt, second.Origin, "the second trace starts at its own Join")
	_, dialed = second.Span(jointrace.CoordJoin + jointrace.DetailTCP)
	require.False(t, dialed, "the second join reuses the connection")
	require.Equal(t, first.RTT[jointrace.PeerCoordinator], second.RTT[jointrace.PeerCoordinator])
	join2, ok := second.Span(jointrace.CoordJoin)
	require.True(t, ok)
	require.InDelta(t, 1, second.RTTs(jointrace.PeerCoordinator, join2.Duration()), 0.3, "one round trip, not a new connection's two")
	_, ok = second.Span(jointrace.SFUJoin)
	require.True(t, ok, "and records the SFU side")
}

// TestCoordinatorRTTIsTheWebsocketRoundTrip puts the coordinator behind an edge: the
// TCP connect is answered 10 ms away, the coordinator 100 ms away, and the upgrade costs
// it 50 ms of work more than the auth. Coordinator steps are counted in the faster
// websocket exchange: the round trip every request pays.
func TestCoordinatorRTTIsTheWebsocketRoundTrip(t *testing.T) {
	t.Parallel()

	const edge, backend, work = 10 * time.Millisecond, 90 * time.Millisecond, 50 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(backend + work)
		conn, _, _, err := ws.UpgradeHTTP(r, w)
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := wsutil.ReadClientText(conn); err != nil {
			return
		}
		time.Sleep(backend)
		_ = wsutil.WriteServerText(conn, []byte(`{"type":"connection.ok","connection_id":"conn-1","me":{"id":"edge-user"}}`))
		for {
			if _, _, err := wsutil.ReadClientData(conn); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)

	token, err := testutil.GenerateToken("test-api-key", "test-api-secret", "edge-user", time.Hour)
	require.NoError(t, err)
	client, err := NewClient(token.APIKey, User{ID: "edge-user"}, StaticToken(token.Token),
		WithCoordinatorOptions(coordinator.WithWsURL("ws"+strings.TrimPrefix(srv.URL, "http")+"/api/v2/connect")), WithNetworkDelay(edge),
		WithoutKeepWarm())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	require.True(t, client.awaitWS(context.Background()))
	trace := client.connectTrace.Trace()
	tcp, ok := trace.Span(jointrace.CoordWSDial + jointrace.DetailTCP)
	require.True(t, ok)
	require.Less(t, tcp.Duration(), 3*edge, "the connect is answered at the edge")
	require.InDelta(t, float64(edge+backend), float64(trace.RTT[jointrace.PeerCoordinator]), float64(edge+backend)/5)
}
