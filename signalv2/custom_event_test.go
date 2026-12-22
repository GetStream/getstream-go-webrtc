package signalv2

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/gobwas/ws"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type customEventTestListener struct {
	NopListener
	mu     sync.Mutex
	events []CustomEvent
}

func (l *customEventTestListener) OnCustomEvent(ev CustomEvent) {
	l.mu.Lock()
	l.events = append(l.events, CustomEvent{Name: ev.Name, Data: append([]byte(nil), ev.Data...)})
	l.mu.Unlock()
}

func (l *customEventTestListener) snapshot() []CustomEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]CustomEvent(nil), l.events...)
}

type ephemEchoSink struct {
	send func(frame []byte) error
}

func (s ephemEchoSink) OnRTP([]byte)                    {}
func (s ephemEchoSink) OnRTCP([]rtcp.Packet)            {}
func (s ephemEchoSink) OnStats(quicmedia.StatsSnapshot) {}
func (s ephemEchoSink) OnEphemeral(frame []byte) {
	ce, err := DecodeCustomEvent(frame, false)
	if err != nil {
		return
	}
	out, err := EncodeCustomEventPayloadInto(nil, ce.Name, ce.Data, false)
	if err != nil {
		return
	}
	_ = s.send(out)
}

func TestValidateAndEncodeCustomEvent(t *testing.T) {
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

	// Binary [type][u8 name_len][name][data] round-trip with zero proto overhead.
	payload := []byte("hello-binary")
	raw, err := EncodeCustomEventInto(nil, FrameClientEvent, "app.chat", payload)
	require.NoError(t, err)
	require.Equal(t, FrameClientEvent, raw[0])
	require.Equal(t, byte(len("app.chat")), raw[1])
	got, err := DecodeCustomEvent(raw[1:], true)
	require.NoError(t, err)
	require.Equal(t, "app.chat", got.Name)
	require.Equal(t, payload, got.Data)

	// Reject wrong frame type.
	_, err = EncodeCustomEventInto(nil, FrameAttach, "app.chat", payload)
	require.ErrorIs(t, err, ErrInvalid)

	// Reject truncated/invalid decoded payloads.
	_, err = DecodeCustomEvent([]byte{0x01}, true)
	require.ErrorIs(t, err, ErrInvalid)
	_, err = DecodeCustomEvent([]byte{0x00, 'a'}, true)
	require.ErrorIs(t, err, ErrInvalid)
	_, err = DecodeCustomEvent([]byte{0x05, 'a', 'b'}, true)
	require.ErrorIs(t, err, ErrInvalid)
}

func TestWireFragmentAssembler(t *testing.T) {
	var nextID uint32
	genID := func() uint32 { nextID++; return nextID }

	rawA, err := EncodeCustomEventInto(nil, FrameServerEvent, "app.a", bytes.Repeat([]byte("A"), 48*1024+123))
	require.NoError(t, err)
	rawB, err := EncodeCustomEventInto(nil, FrameServerEvent, "app.b", bytes.Repeat([]byte("B"), MaxCustomEventData))
	require.NoError(t, err)

	fragsA, err := SplitWireFragments(rawA, MaxTunnelFragmentPayload, genID)
	require.NoError(t, err)
	require.Equal(t, FrameFragment, fragsA[0][0])
	fragsB, err := SplitWireFragments(rawB, MaxTunnelFragmentPayload, genID)
	require.NoError(t, err)
	require.Len(t, fragsB, 65)

	// Interleave fragments from A and B concurrently.
	a := NewWireFragmentAssembler(MaxCustomEventWireBytes, FrameServerEvent)
	var gotA, gotB []byte
	for i := 0; i < max(len(fragsA), len(fragsB)); i++ {
		if i < len(fragsA) {
			out, pErr := a.Push(fragsA[i][1:])
			require.NoError(t, pErr)
			if out != nil {
				gotA = out
			}
		}
		if i < len(fragsB) {
			out, pErr := a.Push(fragsB[i][1:])
			require.NoError(t, pErr)
			if out != nil {
				gotB = out
			}
		}
	}
	require.Equal(t, rawA, gotA)
	require.Equal(t, rawB, gotB)

	// Reject nested FrameFragment (0x30) and disallowed inner type.
	_, err = a.Push([]byte{0, 0, 0, 10, 0, FragmentFlagMore, FrameFragment, 1})
	require.ErrorIs(t, err, ErrWireFragment)
	_, err = a.Push([]byte{0, 0, 0, 11, 0, FragmentFlagMore, FrameClientEvent, 1})
	require.ErrorIs(t, err, ErrWireFragment)

	// Reject zero msg_id, unknown flags, and chunk 0 without more flag.
	_, err = a.Push([]byte{0, 0, 0, 0, 0, FragmentFlagMore, FrameServerEvent, 1})
	require.ErrorIs(t, err, ErrWireFragment)
	_, err = a.Push([]byte{0, 0, 0, 12, 0, 0x02, FrameServerEvent, 1})
	require.ErrorIs(t, err, ErrWireFragment)
	_, err = a.Push([]byte{0, 0, 0, 13, 0, 0x00, FrameServerEvent, 1})
	require.ErrorIs(t, err, ErrWireFragment)

	// Reject out-of-order chunk index.
	_, err = a.Push([]byte{0, 0, 0, 20, 0, FragmentFlagMore, FrameServerEvent, 1})
	require.NoError(t, err)
	_, err = a.Push([]byte{0, 0, 0, 20, 2, 0x00, 2})
	require.ErrorIs(t, err, ErrWireFragment)

	// Reject > MaxInflightFragments concurrent reassemblies.
	a.Reset()
	for id := uint32(1); id <= MaxInflightFragments; id++ {
		_, err = a.Push([]byte{0, 0, 0, byte(id), 0, FragmentFlagMore, FrameServerEvent, 1})
		require.NoError(t, err)
	}
	_, err = a.Push([]byte{0, 0, 0, 99, 0, FragmentFlagMore, FrameServerEvent, 1})
	require.ErrorIs(t, err, ErrWireFragment)

	// Reject > MaxInflightFragmentBytes across active reassemblies.
	a.Reset()
	chunk4k := bytes.Repeat([]byte("Z"), MaxTunnelFragmentPayload)
	for id := uint32(1); id <= 2; id++ {
		first := append([]byte{0, 0, 0, byte(id), 0, FragmentFlagMore, FrameServerEvent}, chunk4k[:len(chunk4k)-1]...)
		_, err = a.Push(first)
		require.NoError(t, err)
		for idx := byte(1); idx < 64; idx++ {
			cont := append([]byte{0, 0, 0, byte(id), idx, FragmentFlagMore}, chunk4k...)
			_, err = a.Push(cont)
			require.NoError(t, err)
		}
	}
	// Total buffered is just under 512 KiB; one more 4 KiB chunk exceeds MaxInflightFragmentBytes.
	_, err = a.Push(append([]byte{0, 0, 0, 3, 0, FragmentFlagMore, FrameServerEvent}, chunk4k...))
	require.ErrorIs(t, err, ErrWireFragment)

	// Reject chunk slice > MaxTunnelFragmentPayload.
	a.Reset()
	tooBig := append([]byte{0, 0, 0, 4, 0, FragmentFlagMore, FrameServerEvent}, make([]byte, MaxTunnelFragmentPayload)...)
	_, err = a.Push(tooBig)
	require.ErrorIs(t, err, ErrWireFragment)
}

func TestCustomEventRoundTripAllTransports(t *testing.T) {
	srvTLS, cliTLS := tunnelTestTLS(t)

	serveEcho := func(fc ReliableConn, mc *quicmedia.Conn, dgram EphemeralSender, qc *quic.Conn, sawUni *atomic.Bool, sawStream0Frags *atomic.Int32) func() {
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
					if rErr != nil || len(raw) == 0 || raw[0] != FrameClientEvent {
						continue
					}
					if sawUni != nil {
						sawUni.Store(true)
					}
					out := append([]byte(nil), raw...)
					out[0] = FrameServerEvent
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
				if len(b) == 0 {
					continue
				}
				switch b[0] {
				case FrameAttach:
					out, _ := MarshalTypedFrame(FrameAttached, &signalv2pb.Attached{
						SessionId:   "sess-ce",
						Epoch:       1,
						ResumeToken: []byte("res-ce"),
					})
					if err := fc.WriteFrame(ctx, out); err != nil {
						return
					}
				case FrameClientEvent:
					out := append([]byte(nil), b...)
					out[0] = FrameServerEvent
					if err := fc.WriteFrame(ctx, out); err != nil {
						return
					}
				case FrameFragment:
					if sawStream0Frags != nil {
						sawStream0Frags.Add(1)
					}
					// Swap inner type 0x14 -> 0x25 on fragment 0 and echo straight back.
					out := append([]byte(nil), b...)
					if len(out) > 1+FragmentHeaderBytes && out[5] == 0 && out[7] == FrameClientEvent {
						out[7] = FrameServerEvent
					}
					if err := fc.WriteFrame(ctx, out); err != nil {
						return
					}
				case FrameClientClose:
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
			var sawStream0Frags atomic.Int32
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
					setStop(serveEcho(fc, mc, mc, qc, &sawUni, &sawStream0Frags))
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
					setStop(serveEcho(fc, mc, mc, nil, nil, &sawStream0Frags))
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
					setStop(serveEcho(fc, mc, mc, nil, nil, &sawStream0Frags))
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

			require.ErrorIs(t, cli.SendEvent(ctx, "", nil), ErrInvalid)
			require.ErrorIs(t, cli.SendEvent(ctx, "rel", make([]byte, MaxCustomEventData+1)), ErrInvalid)
			require.False(t, cli.SendUnreliableEvent("", nil))
			require.False(t, cli.SendUnreliableEvent("eph", make([]byte, MaxUnreliableCustomEventData+1)))

			// Max-size reliable (256 KiB) + max-size unreliable (1100 B) round-trip.
			relPayload := bytes.Repeat([]byte("R"), MaxCustomEventData)
			ephPayload := bytes.Repeat([]byte("U"), MaxUnreliableCustomEventData)
			require.NoError(t, cli.SendEvent(ctx, "reliable-ev", relPayload))
			require.True(t, cli.SendUnreliableEvent("ephemeral-ev", ephPayload))

			require.Eventually(t, func() bool {
				return len(lis.snapshot()) == 2
			}, 3*time.Second, 10*time.Millisecond)

			got := make(map[string][]byte, 2)
			for _, ev := range lis.snapshot() {
				got[ev.Name] = ev.Data
			}
			require.Equal(t, relPayload, got["reliable-ev"])
			require.Equal(t, ephPayload, got["ephemeral-ev"])
			if mode == "quic" {
				require.True(t, sawUni.Load(), "expected 256 KiB event on QUIC uni-stream")
				require.Zero(t, sawStream0Frags.Load(), "expected zero 0x30 fragments on QUIC Stream 0")
			} else {
				require.Equal(t, int32(65), sawStream0Frags.Load(), "expected 65 x 4 KiB 0x30 fragments on %s", mode)
			}
		})
	}
}
