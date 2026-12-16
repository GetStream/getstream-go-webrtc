package quicaudio

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

func TestCallbackQueueSkipsReplacedAttachmentBeforeShutdown(t *testing.T) {
	old := &attachment{ctx: t.Context()}
	next := &attachment{ctx: t.Context()}
	c := &Client{att: old, cbCh: make(chan func(), 3)}
	var seen []int
	c.enqueueCallback(old, func() { seen = append(seen, 1) })
	c.att = next
	c.enqueueCallback(next, func() { seen = append(seen, 2) })
	c.enqueueCallback(next, func() { seen = append(seen, 3) })
	for len(c.cbCh) > 0 {
		(<-c.cbCh)()
	}
	require.Equal(t, []int{2, 3}, seen)
}

func TestReplacementRejectsInFlightPacketsFromPreviousSSRC(t *testing.T) {
	old := TrackConfig{SourceEpoch: 1, SSRC: 11, PayloadType: 96}
	fresh := old
	fresh.SSRC = 22
	rt := newRemoteTrack(1, old)
	require.True(t, rt.replaceConfig(1, fresh))
	rt.pushDatagram(1, old.SSRC, old.PayloadType, []byte{1})
	require.Equal(t, pushObsolete, rt.pushStream(t.Context(), 1, old, 0, []byte{2}))
	rt.pushDatagram(1, fresh.SSRC, fresh.PayloadType, []byte{3})
	pkt, err := rt.ReadRTP(t.Context())
	require.NoError(t, err)
	require.Equal(t, []byte{3}, pkt)
}

func TestQueuedSpeechCancelRespectsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Client{cancelSlot: make(chan struct{}, 1)}
		c.cancelSlot <- struct{}{}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- c.CancelSpeech(ctx, 1) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Fatal("canceled request still waiting for the previous write")
		}
	})
}

func (t *RemoteTrack) QuarantinedForTest() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.quarantined && len(t.queue) == 0
}

func TestQuarantineTakesPrecedenceOverRegisteredReader(t *testing.T) {
	p := StreamPreface{TrackID: 1, SourceEpoch: 1}
	att := &attachment{gen: 1, inUni: map[StreamPreface]*quic.ReceiveStream{p: {}}}
	rt := newRemoteTrack(1, TrackConfig{TrackID: 1, SourceEpoch: 1})
	c := &Client{att: att, tracks: map[uint32]*RemoteTrack{1: rt}}
	var parked bool
	_, _, code, _ := c.classifyUniStream(att, p, nil, &parked)
	require.Equal(t, quic.StreamErrorCode(StreamInvalid), code)
	require.True(t, rt.quarantineSpeechEpoch(1, 1, 0))
	_, _, code, _ = c.classifyUniStream(att, p, nil, &parked)
	require.Equal(t, quic.StreamErrorCode(StreamObsolete), code)
}
