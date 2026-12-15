package rtc

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	sfu_events "github.com/GetStream/protocol/protobuf/video/sfu/event"
	sfu_models "github.com/GetStream/protocol/protobuf/video/sfu/models"
	"github.com/pion/interceptor/pkg/stats"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/coordinator"
	"github.com/GetStream/getstream-go-webrtc/coordinator/models"
	"github.com/GetStream/getstream-go-webrtc/internal/testutil"
	"github.com/GetStream/getstream-go-webrtc/signal"
)

// TestMigrateAfterGoAwayDoesNotWaitForConfirmation verifies that when OnGoAway
// already closed the old SFU websocket, migrate() does not stall for
// MigrationCompleteTimeout waiting for ParticipantMigrationComplete on a dead
// socket.
func TestMigrateAfterGoAwayDoesNotWaitForConfirmation(t *testing.T) {
	t.Parallel()

	f := newMigrationFixture(t)
	f.call.cc.reconnectConfig.MigrationCompleteTimeout = 5 * time.Second

	// Simulate OnGoAway closing the old websocket before migrate runs.
	require.NoError(t, f.call.Client().Disconnect(false))
	require.Nil(t, f.call.Client().GetConnection())

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, f.call.migrate(ctx, f.fromCred, f.targetCred))
	require.Less(t, time.Since(start), 2*time.Second, "migrate must not wait on a closed old websocket")
	require.Equal(t, CallConnectionStateConnected, f.call.connState.Load())
}

// TestFailedMigrateDoesNotLeaveDetachedSignalClientForRejoin verifies that when
// migrate() fails and monitorHealth escalates to REJOIN, the new peer gets a
// non-detached signal.Client so SFU events are not silently dropped forever.
func TestFailedMigrateDoesNotLeaveDetachedSignalClientForRejoin(t *testing.T) {
	t.Parallel()

	f := newMigrationFixture(t, testutil.WithJoinHandler(
		func(*sfu_events.JoinRequest) *sfu_events.SfuEvent { return nil },
	))

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.Error(t, f.call.migrate(ctx, f.fromCred, f.targetCred))
	require.False(t, f.call.Client().IsDetached(), "failed migrate must not leave a permanently detached signal.Client")

	// Rejoin against a healthy SFU and verify events still dispatch into Call.
	recoverySFU := testutil.NewFakeSFU()
	t.Cleanup(recoverySFU.Close)
	f.call.GetCred = func(bool, string) (models.Credentials, error) {
		return fakeSFUCredentials(recoverySFU, "sfu-recovered", f.fromCred.Token), nil
	}
	rejoinCtx, rejoinCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer rejoinCancel()
	require.NoError(t, f.call.rejoinReconnect(rejoinCtx))
	require.False(t, f.call.Client().IsDetached())

	require.NoError(t, recoverySFU.Send(&sfu_events.SfuEvent{
		EventPayload: &sfu_events.SfuEvent_ParticipantJoined{
			ParticipantJoined: &sfu_events.ParticipantJoined{
				Participant: &sfu_models.Participant{
					UserId:            "carol",
					SessionId:         "session-c",
					TrackLookupPrefix: "prefix-c",
				},
			},
		},
	}, 5*time.Second))

	require.Eventually(t, func() bool {
		store := f.call.participantStore()
		return store != nil && store.GetByID(ParticipantID{UserID: "carol", SessionID: "session-c"}) != nil
	}, 5*time.Second, 10*time.Millisecond, "events after post-migration REJOIN must not be dropped")
}

// TestLeaveAlwaysDisconnectsEvenWhenSendLeaveFailsOrClientNil guards against
// Leave() panicking on an unjoined call or returning early without disconnecting
// when the SFU socket is broken (which would let monitorHealth resurrect the call).
func TestLeaveAlwaysDisconnectsEvenWhenSendLeaveFailsOrClientNil(t *testing.T) {
	t.Parallel()

	t.Run("unjoined call with nil signal client", func(t *testing.T) {
		t.Parallel()
		call := newUnconnectedCall(t)
		call.peer.Store(&peer{})
		require.Nil(t, call.Client())

		require.NotPanics(t, func() {
			require.NoError(t, call.Leave("before-join"))
		})
		require.Error(t, call.callCtx.Err())
		require.Equal(t, strategyDisconnect, getNextReconnectStrategy(call))
	})

	t.Run("broken websocket during Leave still disconnects", func(t *testing.T) {
		t.Parallel()
		sfu := testutil.NewFakeSFU()
		defer sfu.Close()

		var failWrites atomic.Bool
		call := newFakeSFUCall(t, sfu, "sfu-fake")
		call.onceConnect.Do(func() {})
		call.getPeer().client.Store(signal.NewClient(call.credentials(), call, signal.WithDialContext(
			func(ctx context.Context, network, addr string) (net.Conn, error) {
				c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &failWriteNetConn{Conn: c, fail: &failWrites}, nil
			},
		)))

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := call.Join(ctx)
		require.NoError(t, err)
		require.NotNil(t, call.Client().GetConnection())

		// Make subsequent WS writes fail while Read stays open so c.conn remains live.
		failWrites.Store(true)

		err = call.Leave("hangup-on-broken-ws")
		require.Error(t, err)
		require.Error(t, call.callCtx.Err(), "Leave must still cancel callCtx when SendLeaveCallRequest fails")
		require.Equal(t, strategyDisconnect, getNextReconnectStrategy(call))
		require.Nil(t, call.Client().GetConnection())
	})
}

type failWriteNetConn struct {
	net.Conn
	fail *atomic.Bool
}

func (c *failWriteNetConn) Write(p []byte) (int, error) {
	if c.fail.Load() {
		return 0, errors.New("injected write failure")
	}
	return c.Conn.Write(p)
}

// TestMonitorHealthSingleMigrationAndRestoresConnectedOnPreMigrateFailure guards
// against two proactive-migration bugs:
//  1. A buffered migrateRequest token causing a second migration right after the first.
//  2. A live-WS migration failing before detaching the healthy connection leaving
//     connState stuck in CONNECTING and disconnectedSinceNanos poisoned.
func TestMonitorHealthSingleMigrationAndRestoresConnectedOnPreMigrateFailure(t *testing.T) {
	t.Parallel()

	t.Run("proactive migration runs exactly once despite buffered migrateRequest", func(t *testing.T) {
		t.Parallel()

		sfu := testutil.NewFakeSFU()
		defer sfu.Close()

		call, _ := joinFakeSFU(t, sfu)
		call.livenessPoll = 20 * time.Millisecond
		call.reconnectBackoff = 10 * time.Millisecond

		var migrations atomic.Int32
		call.runReconnect = func(_ context.Context, strategy sfu_models.WebsocketReconnectStrategy) error {
			require.Equal(t, strategyMigrate, strategy)
			migrations.Add(1)
			return nil
		}

		// Queue migration BEFORE monitorHealth enters select so both
		// pendingRequested and c.migrateRequest are populated.
		call.requestMigrationToTargetSFU("sfu-better")

		done := make(chan struct{})
		go func() {
			defer close(done)
			call.monitorHealth()
		}()

		require.Eventually(t, func() bool {
			return migrations.Load() == 1
		}, 3*time.Second, 10*time.Millisecond)

		// Give monitorHealth several poll intervals to ensure the buffered token was drained.
		time.Sleep(100 * time.Millisecond)
		require.Equal(t, int32(1), migrations.Load(), "proactive migration must not fire twice")

		call.callCancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("monitorHealth did not exit")
		}
	})

	t.Run("failed pre-migrate restores Connected and clears disconnectedSince", func(t *testing.T) {
		t.Parallel()

		sfu := testutil.NewFakeSFU()
		defer sfu.Close()

		call, _ := joinFakeSFU(t, sfu)
		call.livenessPoll = 20 * time.Millisecond
		call.reconnectBackoff = 10 * time.Millisecond

		attempted := make(chan struct{}, 1)
		call.runReconnect = func(_ context.Context, strategy sfu_models.WebsocketReconnectStrategy) error {
			require.Equal(t, strategyMigrate, strategy)
			select {
			case attempted <- struct{}{}:
			default:
			}
			// Fail before detaching the still-healthy websocket (e.g. JoinCallPinned 503).
			return errors.New("temporary coordinator 503")
		}

		call.requestMigrationToTargetSFU("sfu-better")

		done := make(chan struct{})
		go func() {
			defer close(done)
			call.monitorHealth()
		}()

		select {
		case <-attempted:
		case <-time.After(3 * time.Second):
			t.Fatal("migration attempt never ran")
		}

		require.Eventually(t, func() bool {
			return call.connState.Load() == CallConnectionStateConnected && call.disconnectedSince().IsZero()
		}, 3*time.Second, 10*time.Millisecond, "healthy call must return to Connected with zero disconnectedSince")

		call.callCancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("monitorHealth did not exit")
		}
	})
}

// TestMonitorHealthHonorsPendingRejoinRequestedBeforeWSConnected ensures that an
// ICE-triggered REJOIN requested before the SFU websocket installs (e.g. during
// Fast Join attach) is not ignored once monitorHealth starts with a live WS.
func TestMonitorHealthHonorsPendingRejoinRequestedBeforeWSConnected(t *testing.T) {
	t.Parallel()

	sfu := testutil.NewFakeSFU()
	defer sfu.Close()

	call, _ := joinFakeSFU(t, sfu)
	call.mu.Lock()
	call.nextReconnectStrategy = strategyRejoin
	call.requestedStrategyPending = true
	call.mu.Unlock()

	got := make(chan sfu_models.WebsocketReconnectStrategy, 1)
	runMonitorHealth(t, call, func(_ int, strategy sfu_models.WebsocketReconnectStrategy) error {
		got <- strategy
		setNextReconnectStrategy(call, strategyDisconnect)
		return nil
	})

	require.Equal(t, strategyRejoin, <-got)
}

// TestMonitorHealthStopsImmediatelyOnUnretryableError verifies that an
// unretryable coordinator error abandons the call on the first attempt instead
// of retrying up to RejoinLimit times.
func TestMonitorHealthStopsImmediatelyOnUnretryableError(t *testing.T) {
	t.Parallel()

	call := newUnconnectedCall(t)
	call.cc.reconnectConfig.RejoinLimit = 5
	call.rejoinLimiter = newRejoinLimiter(call.cc.reconnectConfig)

	var reported atomic.Int32
	call.OnUnretryableError(func(error) { reported.Add(1) })

	var attempts atomic.Int32
	runMonitorHealth(t, call, func(int, sfu_models.WebsocketReconnectStrategy) error {
		attempts.Add(1)
		return coordinator.NewError(17, "blocked", false)
	})

	require.Equal(t, int32(1), attempts.Load(), "unretryable error must stop immediately")
	require.Equal(t, int32(1), reported.Load(), "unretryable error handler must fire once")
	require.Equal(t, CallConnectionStateDisconnected, call.connState.Load())
}

// TestReceiveSlotDeliversWhenParticipantJoinsAfterBinding verifies that a
// receive-slot track whose AudioReceiveSlotBound arrives before ParticipantJoined
// waits briefly instead of permanently dropping the participant's audio.
func TestReceiveSlotDeliversWhenParticipantJoinsAfterBinding(t *testing.T) {
	t.Parallel()

	j := joinWithReceiveSlot(t, "receive-slot-late-join")
	// Remove bob so ParticipantJoined has not been seen yet when bind arrives.
	j.call.participantStore().Remove(&Participant{
		ParticipantID: ParticipantID{UserID: "bob", SessionID: "session-b"},
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	j.bind(t)
	go writeSamplesUntilDone(ctx, j.slot)

	// Announce bob shortly after binding + media started.
	time.AfterFunc(60*time.Millisecond, func() {
		_ = j.m.fake.Send(&sfu_events.SfuEvent{EventPayload: &sfu_events.SfuEvent_ParticipantJoined{
			ParticipantJoined: &sfu_events.ParticipantJoined{Participant: &sfu_models.Participant{
				UserId: "bob", SessionId: "session-b", TrackLookupPrefix: "prefix-b",
			}},
		}}, iceTimeout)
	})

	j.requireBob(t)
}

// TestParticipantStoreUpdateAndRemoveCountsAndPrefixCleanup verifies that
// updating an existing participant does not inflate Total, and OnParticipantLeft
// (which omits TrackLookupPrefix) cleans up pByTrackPrefix as well.
func TestParticipantStoreUpdateAndRemoveCountsAndPrefixCleanup(t *testing.T) {
	t.Parallel()

	call := newUnconnectedCall(t)
	store := NewParticipantStore(call, &sfu_models.CallState{
		Participants:     []*sfu_models.Participant{sfuParticipant("alice", "session-a", "prefix-a")},
		ParticipantCount: &sfu_models.ParticipantCount{Total: 1},
	})
	call.store.Store(store)

	// Re-setting alice (as OnTrackPublished/OnTrackUnpublished do) must not inflate Total.
	store.Set(NewParticipant(call, sfuParticipant("alice", "session-a", "prefix-a")))
	require.Equal(t, int32(1), store.Total.Load())

	// OnParticipantLeft does not carry TrackLookupPrefix; Remove must still drop prefix-a.
	call.OnParticipantLeft(&sfu_events.SfuEvent_ParticipantLeft{
		ParticipantLeft: &sfu_events.ParticipantLeft{
			Participant: &sfu_models.Participant{UserId: "alice", SessionId: "session-a"},
		},
	})
	require.Equal(t, int32(0), store.Total.Load())
	require.Nil(t, store.GetByID(ParticipantID{UserID: "alice", SessionID: "session-a"}))
	require.Nil(t, store.GetByTrackPrefix("prefix-a"))

	// Removing an already-absent participant must not push Total negative.
	call.OnParticipantLeft(&sfu_events.SfuEvent_ParticipantLeft{
		ParticipantLeft: &sfu_events.ParticipantLeft{
			Participant: &sfu_models.Participant{UserId: "alice", SessionId: "session-a"},
		},
	})
	require.Equal(t, int32(0), store.Total.Load())
}

type nilStatsGetter struct{}

func (nilStatsGetter) Get(uint32) *stats.Stats { return nil }

// TestSubscriberGetStatsHandlesNilStatsEntry ensures subscriber.GetStats skips
// tracks whose SSRC has no stats sample yet rather than nil-panicking.
func TestSubscriberGetStatsHandlesNilStatsEntry(t *testing.T) {
	t.Parallel()

	call := GetDummyCall(t, "stats-nil-user", false)
	sub := call.subscriberPeer()
	sub.statsGetter = nilStatsGetter{}
	sub.subscribedTracks.Set(subscribedTrackEntry{
		SSRC:      12345,
		TrackID:   "audio-1",
		StreamID:  "prefix-a:TRACK_TYPE_AUDIO",
		TrackType: sfu_models.TrackType_TRACK_TYPE_AUDIO,
	})

	require.NotPanics(t, func() {
		_ = sub.GetStats()
	})
}

// TestAddTrackDoesNotCorruptPublishedTracksOnFailure verifies that AddTrack
// does not append to publishedTracks when there is no publisher peer.
func TestAddTrackDoesNotCorruptPublishedTracksOnFailure(t *testing.T) {
	t.Parallel()

	call := newUnconnectedCall(t)
	_, err := call.AddTrack(dummyAudioTrackInfo(), nil)
	require.ErrorIs(t, err, errNoPeerConnection)
	require.Empty(t, call.getAnnouncedTracks())

	// Ensure unused import stays clean if signal is referenced via terminal check.
	require.True(t, isTerminalSignalError(signal.NewError(sfu_models.ErrorCode_ERROR_CODE_PERMISSION_DENIED, "denied", false)))
}
