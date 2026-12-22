package signalv2

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/gobwas/ws"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
	"sync/atomic"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type customEventTestListener struct {
	NopListener
	mu       sync.Mutex
	events   []*signalv2pb.CustomEvent
	internal []*signalv2pb.CustomEvent
}

func (l *customEventTestListener) OnCustomEvent(ev *signalv2pb.CustomEvent) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *customEventTestListener) OnInternalEvent(ev *signalv2pb.CustomEvent) {
	l.mu.Lock()
	l.internal = append(l.internal, ev)
	l.mu.Unlock()
}

func (l *customEventTestListener) snapshot() []*signalv2pb.CustomEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*signalv2pb.CustomEvent(nil), l.events...)
}

func (l *customEventTestListener) snapshotInternal() []*signalv2pb.CustomEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*signalv2pb.CustomEvent(nil), l.internal...)
}

type ephemEchoSink struct {
	send func(frame []byte) error
}

func (s ephemEchoSink) OnRTP([]byte)                    {}
func (s ephemEchoSink) OnRTCP([]rtcp.Packet)            {}
func (s ephemEchoSink) OnStats(quicmedia.StatsSnapshot) {}
func (s ephemEchoSink) OnEphemeral(frame []byte) {
	req, err := UnmarshalRequest(frame)
	if err != nil {
		return
	}
	ce := req.GetCustomEvent()
	if ce == nil {
		return
	}
	out, err := MarshalFrame(&signalv2pb.SfuEvent{
		Payload: &signalv2pb.SfuEvent_CustomEvent{CustomEvent: ce},
	})
	if err != nil {
		return
	}
	_ = s.send(out)
}

func TestValidateCustomEventBounds(t *testing.T) {
	validName := strings.Repeat("a", MaxCustomEventName)
	tooLongName := strings.Repeat("a", MaxCustomEventName+1)
	badUTF8 := string([]byte{0xff, 0xfe})

	require.NoError(t, ValidateCustomEvent("ping", nil, true))
	require.NoError(t, ValidateCustomEvent("ping", []byte{}, false))
	require.NoError(t, ValidateCustomEvent(validName, make([]byte, MaxCustomEventData), true))
	require.NoError(t, ValidateCustomEvent(validName, make([]byte, MaxUnreliableCustomEventData), false))

	require.ErrorIs(t, ValidateCustomEvent("", nil, true), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent("", nil, false), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent(tooLongName, nil, true), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent(tooLongName, nil, false), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent(badUTF8, nil, true), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent(badUTF8, nil, false), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent("ev", make([]byte, MaxCustomEventData+1), true), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent("ev", make([]byte, MaxUnreliableCustomEventData+1), false), ErrInvalid)
	require.ErrorIs(t, ValidateCustomEvent("a\x00b", nil, true), ErrInvalid)
	require.NoError(t, ValidateCustomEvent("sys.health", []byte("ok"), true))
	require.ErrorIs(t, ValidateClientCustomEvent("sys.health", []byte("ok"), true), ErrInvalid)
	require.ErrorIs(t, ValidateClientCustomEvent("sys.health", []byte("ok"), false), ErrInvalid)
	require.NoError(t, ValidateClientCustomEvent("app.chat", []byte("hi"), true))
}

func TestCustomEventAssemblerAndChunking(t *testing.T) {
	// Small payload (<= 16 KiB) uses single frame with zero chunk overhead.
	small := bytes.Repeat([]byte("s"), MaxCustomEventSingleData)
	chunks, err := SplitCustomEvent("app.small", small, MaxTunnelCustomEventChunkData, func() uint32 { return 1 })
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	require.True(t, IsSingleFrameCustomEvent(chunks[0]))

	// Large 48 KiB and max 256 KiB payloads split cleanly into <= 4 KiB TCP/WSS chunks.
	var nextID uint32
	genID := func() uint32 { nextID++; return nextID }
	payloadA := bytes.Repeat([]byte("A"), 48*1024+123)
	payloadB := bytes.Repeat([]byte("B"), MaxCustomEventData)
	chunksA, err := SplitCustomEvent("app.a", payloadA, MaxTunnelCustomEventChunkData, genID)
	require.NoError(t, err)
	require.Len(t, chunksA, 13)
	chunksB, err := SplitCustomEvent("app.b", payloadB, MaxTunnelCustomEventChunkData, genID)
	require.NoError(t, err)
	require.Len(t, chunksB, 64)
	require.Equal(t, "app.b", chunksB[0].Name)
	require.Empty(t, chunksB[1].Name)

	// Interleave chunks from A and B concurrently.
	a := NewCustomEventAssembler(MaxCustomEventData, true)
	var gotA, gotB *signalv2pb.CustomEvent
	for i := 0; i < max(len(chunksA), len(chunksB)); i++ {
		if i < len(chunksA) {
			ev, err := a.Push(chunksA[i])
			require.NoError(t, err)
			if ev != nil {
				gotA = ev
			}
		}
		if i < len(chunksB) {
			ev, err := a.Push(chunksB[i])
			require.NoError(t, err)
			if ev != nil {
				gotB = ev
			}
		}
	}
	require.NotNil(t, gotA)
	require.Equal(t, "app.a", gotA.Name)
	require.Equal(t, payloadA, gotA.Data)
	require.NotNil(t, gotB)
	require.Equal(t, "app.b", gotB.Name)
	require.Equal(t, payloadB, gotB.Data)

	// Reject sys.* when rejectSys=true.
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "sys.spoof", Data: []byte("x")})
	require.ErrorIs(t, err, ErrCustomEventAssembly)
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "sys.spoof", Data: []byte("x"), MsgId: 99, MoreChunks: true})
	require.ErrorIs(t, err, ErrCustomEventAssembly)

	// Reject msg_id != 0 with more_chunks == false on chunk 0.
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.bad", Data: []byte("x"), MsgId: 50, ChunkIndex: 0, MoreChunks: false})
	require.ErrorIs(t, err, ErrCustomEventAssembly)

	// Reject mid-message name mutation and out-of-order chunk index.
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.x", Data: []byte("1"), MsgId: 60, ChunkIndex: 0, MoreChunks: true})
	require.NoError(t, err)
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.mutated", Data: []byte("2"), MsgId: 60, ChunkIndex: 1, MoreChunks: false})
	require.ErrorIs(t, err, ErrCustomEventAssembly)

	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.x", Data: []byte("1"), MsgId: 61, ChunkIndex: 0, MoreChunks: true})
	require.NoError(t, err)
	_, err = a.Push(&signalv2pb.CustomEvent{Data: []byte("2"), MsgId: 61, ChunkIndex: 2, MoreChunks: false})
	require.ErrorIs(t, err, ErrCustomEventAssembly)

	// Reject > MaxInflightCustomEvents concurrent reassemblies.
	for id := uint32(1); id <= MaxInflightCustomEvents; id++ {
		_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.open", Data: []byte("1"), MsgId: 100 + id, ChunkIndex: 0, MoreChunks: true})
		require.NoError(t, err)
	}
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.overflow", Data: []byte("1"), MsgId: 200, ChunkIndex: 0, MoreChunks: true})
	require.ErrorIs(t, err, ErrCustomEventAssembly)

	// Reject > MaxCustomEventChunks.
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.many", Data: []byte("0"), MsgId: 300, ChunkIndex: 0, MoreChunks: true})
	require.ErrorIs(t, err, ErrCustomEventAssembly)
	a.Reset()
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.many", Data: []byte("0"), MsgId: 300, ChunkIndex: 0, MoreChunks: true})
	require.NoError(t, err)
	for idx := uint32(1); idx < MaxCustomEventChunks; idx++ {
		_, err = a.Push(&signalv2pb.CustomEvent{Data: []byte{byte(idx)}, MsgId: 300, ChunkIndex: idx, MoreChunks: true})
		require.NoError(t, err)
	}
	_, err = a.Push(&signalv2pb.CustomEvent{Data: []byte("x"), MsgId: 300, ChunkIndex: MaxCustomEventChunks, MoreChunks: false})
	require.ErrorIs(t, err, ErrCustomEventAssembly)

	// Reject > MaxInflightCustomEventBytes across 4 open reassemblies.
	a.Reset()
	chunk4k := bytes.Repeat([]byte("Z"), MaxTunnelCustomEventChunkData)
	for id := uint32(1); id <= 2; id++ {
		_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.big", Data: chunk4k, MsgId: 400 + id, ChunkIndex: 0, MoreChunks: true})
		require.NoError(t, err)
		for idx := uint32(1); idx < 64; idx++ {
			_, err = a.Push(&signalv2pb.CustomEvent{Data: chunk4k, MsgId: 400 + id, ChunkIndex: idx, MoreChunks: true})
			require.NoError(t, err)
		}
	}
	// Now 2 * 256 KiB = 512 KiB buffered; any additional chunk must fail.
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.cap", Data: []byte("1"), MsgId: 403, ChunkIndex: 0, MoreChunks: true})
	require.ErrorIs(t, err, ErrCustomEventAssembly)

	// Reject chunked frame exceeding MaxTunnelCustomEventChunkData (4 KiB).
	a.Reset()
	_, err = a.Push(&signalv2pb.CustomEvent{Name: "app.bigchunk", Data: make([]byte, MaxTunnelCustomEventChunkData+1), MsgId: 500, ChunkIndex: 0, MoreChunks: true})
	require.ErrorIs(t, err, ErrCustomEventAssembly)
}

func TestCustomEventRoundTripAllTransports(t *testing.T) {
	srvTLS, cliTLS := tunnelTestTLS(t)

	serveEcho := func(fc ReliableConn, mc *quicmedia.Conn, dgram EphemeralSender, qc *quic.Conn, sawUni *atomic.Bool, sawStream0Chunks *atomic.Int32) func() {
		mc.SetSink(ephemEchoSink{send: dgram.SendDatagram}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		if qc != nil {
			go func() {
				for {
					st, err := qc.AcceptUniStream(ctx)
					if err != nil {
						return
					}
					raw, rErr := ReadUniFrame(ctx, st, MaxUniStreamMessageBytes)
					if rErr != nil {
						continue
					}
					req, uErr := UnmarshalRequest(raw)
					if uErr != nil {
						continue
					}
					ce := req.GetCustomEvent()
					if ce == nil {
						continue
					}
					if sawUni != nil && IsSingleFrameCustomEvent(ce) {
						sawUni.Store(true)
					}
					// Echo sys.* over a QUIC uni-stream as well to verify client inbound uni-streams.
					if ce.Name == "reliable-ev" {
						sysRaw, _ := MarshalFrameIntoMax(nil, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CustomEvent{
							CustomEvent: &signalv2pb.CustomEvent{Name: "sys.notice", Data: []byte("ok")},
						}}, MaxUniStreamMessageBytes)
						_ = WriteUniFrame(ctx, qc, sysRaw)
					}
					out, _ := MarshalFrameIntoMax(nil, &signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CustomEvent{
						CustomEvent: ce,
					}}, MaxUniStreamMessageBytes)
					_ = WriteUniFrame(ctx, qc, out)
				}
			}()
		}
		go func() {
			defer close(done)
			defer func() { _ = fc.Close() }()
			var buf []byte
			for {
				b, err := fc.ReadFrame(ctx, buf[:0])
				if err != nil {
					return
				}
				buf = b
				req, err := UnmarshalRequest(b)
				if err != nil {
					continue
				}
				switch p := req.Payload.(type) {
				case *signalv2pb.SfuRequest_Attach:
					out, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
						Attached: &signalv2pb.Attached{
							SessionId:    "sess-ce",
							Epoch:        1,
							StateVersion: 1,
							ResumeToken:  []byte("res-ce"),
						},
					}})
					if err := fc.WriteFrame(ctx, out); err != nil {
						return
					}
				case *signalv2pb.SfuRequest_CustomEvent:
					if sawStream0Chunks != nil && p.CustomEvent.MsgId != 0 {
						sawStream0Chunks.Add(1)
					}
					// First inject an invalid oversized single-frame event (must be dropped by client).
					if p.CustomEvent.ChunkIndex == 0 {
						bad, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CustomEvent{
							CustomEvent: &signalv2pb.CustomEvent{Name: "bad", Data: make([]byte, MaxCustomEventSingleData+1)},
						}})
						_ = fc.WriteFrame(ctx, bad)
						// Also inject a server-originated sys.* event once when echoing reliable-ev on Stream 0.
						if p.CustomEvent.Name == "reliable-ev" {
							sysEv, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CustomEvent{
								CustomEvent: &signalv2pb.CustomEvent{Name: "sys.notice", Data: []byte("ok")},
							}})
							_ = fc.WriteFrame(ctx, sysEv)
						}
					}
					out, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CustomEvent{
						CustomEvent: p.CustomEvent,
					}})
					if err := fc.WriteFrame(ctx, out); err != nil {
						return
					}
				case *signalv2pb.SfuRequest_Close:
					return
				}
			}
		}()
		return func() {
			cancel()
			_ = fc.Close()
			<-done
		}
	}

	for _, mode := range []string{"quic", "tcp", "wss"} {
		t.Run(mode, func(t *testing.T) {
			var target string
			var conn Connector
			var stopMu sync.Mutex
			var stopFn func()
			setStop := func(fn func()) {
				stopMu.Lock()
				stopFn = fn
				stopMu.Unlock()
			}
			defer func() {
				stopMu.Lock()
				fn := stopFn
				stopMu.Unlock()
				if fn != nil {
					fn()
				}
			}()

			var sawUni atomic.Bool
			var sawStream0Chunks atomic.Int32
			switch mode {
			case "quic":
				ln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{
					EnableDatagrams:       true,
					MaxIncomingUniStreams: MaxIncomingUniStreams,
				})
				require.NoError(t, err)
				defer func() { _ = ln.Close() }()
				go func() {
					qc, aErr := ln.Accept(context.Background())
					if aErr != nil {
						return
					}
					st, sErr := qc.AcceptStream(context.Background())
					if sErr != nil {
						_ = qc.CloseWithError(1, "no stream")
						return
					}
					mc := quicmedia.NewConn(qc)
					fc := NewQUICStreamConn(st, mc, func() error {
						mc.Stop()
						e := qc.CloseWithError(0, "done")
						mc.Wait()
						return e
					})
					setStop(serveEcho(fc, mc, mc, qc, &sawUni, &sawStream0Chunks))
				}()
				target = ln.Addr().String()
				conn = funcConnector(func(ctx context.Context, addr string) (ReliableConn, *quicmedia.Conn, error) {
					cc, qc, dErr := DialQUIC(ctx, addr, cliTLS)
					if dErr != nil {
						return nil, nil, dErr
					}
					return cc.ReliableConn(), quicmedia.NewConn(qc), nil
				})
			case "tcp":
				ln, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
				require.NoError(t, err)
				defer func() { _ = ln.Close() }()
				go func() {
					c, aErr := ln.Accept()
					if aErr != nil {
						return
					}
					tc := c.(*tls.Conn)
					if hErr := tc.Handshake(); hErr != nil {
						_ = tc.Close()
						return
					}
					fc, mc := WrapMediaTunnel(context.Background(), NewTCPConn(tc))
					setStop(serveEcho(fc, mc, mc, nil, nil, &sawStream0Chunks))
				}()
				target = ln.Addr().String()
				conn = DefaultConnector{TLS: cliTLS}
			case "wss":
				wsTLS := srvTLS.Clone()
				wsTLS.NextProtos = []string{"http/1.1"}
				ln, err := tls.Listen("tcp", "127.0.0.1:0", wsTLS)
				require.NoError(t, err)
				defer func() { _ = ln.Close() }()
				mux := http.NewServeMux()
				mux.HandleFunc("/signal/v2", func(w http.ResponseWriter, r *http.Request) {
					c, _, _, uErr := ws.UpgradeHTTP(r, w)
					if uErr != nil {
						return
					}
					fc, mc := WrapMediaTunnel(context.Background(), &gobwasServerWSConn{conn: c, br: bufio.NewReader(c)})
					setStop(serveEcho(fc, mc, mc, nil, nil, &sawStream0Chunks))
				})
				srv := &http.Server{Handler: mux}
				go func() { _ = srv.Serve(ln) }()
				defer func() { _ = srv.Close() }()
				target = "wss://" + ln.Addr().String() + "/signal/v2"
				conn = DefaultConnector{TLS: cliTLS}
			}

			lis := &customEventTestListener{}
			cli := NewClient(ClientConfig{
				URL:       target,
				Connector: conn,
				Tokens:    staticToken("tok"),
				Listener:  lis,
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, cli.Join(ctx))
			defer func() { _ = cli.Leave(ctx, nil) }()

			// Outbound bounds and reserved sys.* prefix enforced client-side.
			require.ErrorIs(t, cli.SendEvent(ctx, "", nil), ErrInvalid)
			require.ErrorIs(t, cli.SendEvent(ctx, "sys.spoof", []byte("no")), ErrInvalid)
			require.ErrorIs(t, cli.SendEvent(ctx, "rel", make([]byte, MaxCustomEventData+1)), ErrInvalid)
			require.False(t, cli.SendUnreliableEvent("", nil))
			require.False(t, cli.SendUnreliableEvent("sys.spoof", []byte("no")))
			require.False(t, cli.SendUnreliableEvent("eph", make([]byte, MaxUnreliableCustomEventData+1)))

			// Max-size chunked reliable (256 KiB) + max-size unreliable round-trip.
			relPayload := bytes.Repeat([]byte("R"), MaxCustomEventData)
			ephPayload := bytes.Repeat([]byte("U"), MaxUnreliableCustomEventData)
			require.NoError(t, cli.SendEvent(ctx, "reliable-ev", relPayload))
			require.True(t, cli.SendUnreliableEvent("ephemeral-ev", ephPayload))

			require.Eventually(t, func() bool {
				return len(lis.snapshot()) == 2 && len(lis.snapshotInternal()) == 1
			}, 3*time.Second, 10*time.Millisecond)

			got := make(map[string][]byte, 2)
			for _, ev := range lis.snapshot() {
				got[ev.Name] = ev.Data
			}
			require.Equal(t, relPayload, got["reliable-ev"])
			require.Equal(t, ephPayload, got["ephemeral-ev"])
			require.Equal(t, "sys.notice", lis.snapshotInternal()[0].Name)
			require.Equal(t, []byte("ok"), lis.snapshotInternal()[0].Data)
			if mode == "quic" {
				require.True(t, sawUni.Load(), "expected 256 KiB event on QUIC uni-stream with msg_id=0")
				require.Zero(t, sawStream0Chunks.Load(), "expected zero chunked frames on QUIC Stream 0")
			} else {
				require.Equal(t, int32(64), sawStream0Chunks.Load(), "expected 64 x 4 KiB chunks on %s", mode)
			}
		})
	}
}
