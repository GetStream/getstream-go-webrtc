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

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

type customEventTestListener struct {
	NopListener
	mu     sync.Mutex
	events []*signalv2pb.CustomEvent
}

func (l *customEventTestListener) OnCustomEvent(ev *signalv2pb.CustomEvent) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *customEventTestListener) snapshot() []*signalv2pb.CustomEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*signalv2pb.CustomEvent(nil), l.events...)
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
}

func TestCustomEventRoundTripAllTransports(t *testing.T) {
	srvTLS, cliTLS := tunnelTestTLS(t)

	serveEcho := func(fc ReliableConn, mc *quicmedia.Conn, dgram EphemeralSender) func() {
		mc.SetSink(ephemEchoSink{send: dgram.SendDatagram}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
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
					// First inject an invalid oversized reliable event (must be dropped by client).
					bad, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CustomEvent{
						CustomEvent: &signalv2pb.CustomEvent{Name: "bad", Data: make([]byte, MaxCustomEventData+1)},
					}})
					_ = fc.WriteFrame(ctx, bad)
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

			switch mode {
			case "quic":
				ln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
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
					setStop(serveEcho(fc, mc, mc))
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
					setStop(serveEcho(fc, mc, mc))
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
					setStop(serveEcho(fc, mc, mc))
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

			// Outbound bounds enforced client-side.
			require.ErrorIs(t, cli.SendEvent(ctx, "", nil), ErrInvalid)
			require.ErrorIs(t, cli.SendEvent(ctx, "rel", make([]byte, MaxCustomEventData+1)), ErrInvalid)
			require.False(t, cli.SendUnreliableEvent("", nil))
			require.False(t, cli.SendUnreliableEvent("eph", make([]byte, MaxUnreliableCustomEventData+1)))

			// Max-size reliable + max-size unreliable round-trip.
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
		})
	}
}
