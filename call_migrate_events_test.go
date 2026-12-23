package rtc

import (
	"context"
	"testing"
	"time"

	sfu_events "github.com/GetStream/protocol/protobuf/video/sfu/event"
	sfu_models "github.com/GetStream/protocol/protobuf/video/sfu/models"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/internal/testutil"
)

func participantLeft(sessionID string) *sfu_events.SfuEvent {
	return &sfu_events.SfuEvent{EventPayload: &sfu_events.SfuEvent_ParticipantLeft{
		ParticipantLeft: &sfu_events.ParticipantLeft{
			Participant: &sfu_models.Participant{UserId: "carol", SessionId: sessionID},
		},
	}}
}

// TestCallEventHandlersSurviveAMigration registers handlers before the call moves to
// another SFU. They used to stay on the old SFU's signal client, so the application heard
// nothing from the new one. While both SFUs are connected, only the new one is heard.
func TestCallEventHandlersSurviveAMigration(t *testing.T) {
	t.Parallel()

	f := newMigrationFixture(t)
	left := make(chan string, 8)
	remove := HandleCallEvent(f.call, func(e *sfu_events.SfuEvent_ParticipantLeft) {
		left <- e.ParticipantLeft.GetParticipant().GetSessionId()
	})
	joined := make(chan struct{}, 8)
	HandleCallSignalEvent(f.call, func(*sfu_events.SfuEvent_JoinResponse) { joined <- struct{}{} })
	next := func() string {
		select {
		case sessionID := <-left:
			return sessionID
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the handler was not called")
			return ""
		}
	}

	require.NoError(t, f.from.Send(participantLeft("before"), 5*time.Second))
	require.Equal(t, "before", next())

	migrated := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		migrated <- f.call.migrate(ctx, f.fromCred, f.targetCred)
	}()
	_, err := testutil.NextRequestOf[*sfu_events.SfuRequest_JoinRequest](f.to, 10*time.Second)
	require.NoError(t, err)
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the new SFU's JoinResponse did not reach the handler")
	}

	// The old SFU sends this before the confirmation that ends the migration, so it has
	// been handled by the time migrate returns.
	require.NoError(t, f.from.Send(participantLeft("from the old SFU"), 5*time.Second))
	require.NoError(t, f.from.Send(&sfu_events.SfuEvent{
		EventPayload: &sfu_events.SfuEvent_ParticipantMigrationComplete{
			ParticipantMigrationComplete: &sfu_events.ParticipantMigrationComplete{},
		},
	}, 5*time.Second))
	require.NoError(t, <-migrated)

	require.NoError(t, f.to.Send(participantLeft("after"), 5*time.Second))
	require.Equal(t, "after", next())

	// A handler registered before the migration can still be removed after it.
	last := make(chan struct{}, 1)
	remove()
	HandleCallEvent(f.call, func(*sfu_events.SfuEvent_ParticipantLeft) { last <- struct{}{} })
	require.NoError(t, f.to.Send(participantLeft("removed"), 5*time.Second))
	select {
	case <-last:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the last event did not arrive")
	}
	require.Empty(t, left)
}
