package piccolo

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

// joinOverPipe attaches a Client over an in-memory ReliableConn without QUIC,
// so large reliable events take the FrameFragment (0x30) path.
func joinOverPipe(t *testing.T, lis Listener) (*Client, *pipeFrameConn) {
	t.Helper()
	cliPipe, srvPipe := newPipePair()
	cli := NewClient(ClientConfig{
		URL: "pipe:1",
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliPipe, nil, nil
		}),
		Tokens:   staticToken("tok"),
		Listener: lis,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joined := make(chan error, 1)
	go func() { joined <- cli.Join(ctx) }()
	require.NotNil(t, readMockReq(t, srvPipe).GetAttach())
	sendMockEv(t, srvPipe, &testSfuEvent{Attached: &piccolopb.Attached{
		SessionId:   "sess-frag",
		Epoch:       1,
		ResumeToken: []byte("res-frag"),
	}})
	require.NoError(t, <-joined)
	t.Cleanup(func() {
		_ = srvPipe.Close()
		_ = cli.Leave(context.Background(), nil)
	})
	return cli, srvPipe
}

func TestSendEventFragmentSequencesNeverInterleave(t *testing.T) {
	cli, srvPipe := joinOverPipe(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// More concurrent senders than MaxInflightFragments: without per-link
	// serialization the peer's assembler would reject the overflow.
	const senders = 2 * MaxInflightFragments
	payload := bytes.Repeat([]byte("x"), 4*MaxTunnelFragmentPayload+17)
	var wg sync.WaitGroup
	errs := make(chan error, senders)
	for i := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- cli.SendEvent(ctx, fmt.Sprintf("ev-%d", i), payload)
		}()
	}

	assembler := NewWireFragmentAssembler(MaxCustomEventWireBytes, FrameClientEvent)
	var openID uint32
	completed := 0
	for completed < senders {
		b, err := srvPipe.ReadFrame(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, FrameFragment, b[0])
		id := binary.BigEndian.Uint32(b[1:5])
		if openID == 0 {
			require.Zero(t, b[5], "sequence must start at chunk 0")
			openID = id
		}
		require.Equal(t, openID, id, "fragment sequences interleaved on the wire")
		full, err := assembler.Push(b[1:])
		require.NoError(t, err)
		if full != nil {
			ce, dErr := DecodeCustomEvent(full[1:], true)
			require.NoError(t, dErr)
			require.Equal(t, payload, ce.Data)
			openID = 0
			completed++
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestSendEventCompletesFragmentSequenceAfterCancel(t *testing.T) {
	cli, srvPipe := joinOverPipe(t, nil)

	// 65 chunks exceed the pipe's 32-frame buffer, so the sender stalls mid-sequence.
	payload := bytes.Repeat([]byte("y"), MaxCustomEventData)
	sendCtx, sendCancel := context.WithCancel(context.Background())
	defer sendCancel()
	done := make(chan error, 1)
	go func() { done <- cli.SendEvent(sendCtx, "big", payload) }()
	require.Eventually(t, func() bool {
		return len(srvPipe.in) == cap(srvPipe.in)
	}, 2*time.Second, 5*time.Millisecond)
	sendCancel()

	// The peer must still receive the complete sequence rather than a dangling
	// partial reassembly that would pin one of its MaxInflightFragments slots.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	assembler := NewWireFragmentAssembler(MaxCustomEventWireBytes, FrameClientEvent)
	var full []byte
	chunks := 0
	for full == nil {
		b, err := srvPipe.ReadFrame(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, FrameFragment, b[0])
		chunks++
		full, err = assembler.Push(b[1:])
		require.NoError(t, err)
	}
	require.Equal(t, MaxWireFragments, chunks)
	ce, err := DecodeCustomEvent(full[1:], true)
	require.NoError(t, err)
	require.Equal(t, payload, ce.Data)
	require.NoError(t, <-done)
	require.Equal(t, StateAttached, cli.State())
}

func TestQUICLinkIgnoresWireFragments(t *testing.T) {
	srvTLS, cliTLS := tunnelTestTLS(t)
	ln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{
		EnableDatagrams:       true,
		MaxIncomingUniStreams: MaxIncomingUniStreams,
	})
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		qc, aErr := ln.Accept(ctx)
		if aErr != nil {
			return
		}
		defer func() { _ = qc.CloseWithError(0, "done") }()
		st, sErr := qc.AcceptStream(ctx)
		if sErr != nil {
			return
		}
		fc := NewQUICStreamConn(st, nil, nil)
		for {
			b, rErr := fc.ReadFrame(ctx, nil)
			if rErr != nil || len(b) == 0 {
				return
			}
			switch b[0] {
			case FrameAttach:
				out, _ := MarshalTypedFrame(FrameAttached, &piccolopb.Attached{
					SessionId:   "sess-q",
					Epoch:       1,
					ResumeToken: []byte("res-q"),
				})
				if fc.WriteFrame(ctx, out) != nil {
					return
				}
				// A well-formed 0x30 sequence on QUIC Stream 0 violates the wire
				// registry (TCP/WSS only) and must not be reassembled.
				raw, _ := EncodeCustomEventInto(nil, FrameServerEvent, "fragmented", make([]byte, 2*MaxTunnelFragmentPayload))
				frags, _ := SplitWireFragments(raw, MaxTunnelFragmentPayload, func() uint32 { return 7 })
				for _, fr := range frags {
					if fc.WriteFrame(ctx, fr) != nil {
						return
					}
				}
				after, _ := EncodeCustomEventInto(nil, FrameServerEvent, "after", []byte("ok"))
				if fc.WriteFrame(ctx, after) != nil {
					return
				}
			case FrameClientClose:
				return
			}
		}
	}()

	lis := &customEventTestListener{}
	cli := NewClient(ClientConfig{
		URL: ln.Addr().String(),
		Connector: funcConnector(func(ctx context.Context, addr string) (ReliableConn, *quicmedia.Conn, error) {
			cc, qc, dErr := DialQUIC(ctx, addr, cliTLS)
			if dErr != nil {
				return nil, nil, dErr
			}
			return cc.ReliableConn(), quicmedia.NewConn(qc), nil
		}),
		Tokens:   staticToken("tok"),
		Listener: lis,
	})
	require.NoError(t, cli.Join(ctx))
	require.Eventually(t, func() bool {
		return len(lis.snapshot()) > 0
	}, 3*time.Second, 10*time.Millisecond)
	evs := lis.snapshot()
	require.Len(t, evs, 1)
	require.Equal(t, "after", evs[0].Name)
	require.NoError(t, cli.Leave(ctx, nil))
	<-srvDone
}
