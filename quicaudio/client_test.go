package quicaudio_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicaudio"
)

type testServer struct {
	t         *testing.T
	ln        *quic.Listener
	clientTLS *tls.Config
	wg        sync.WaitGroup
}

func newTestServer(t *testing.T) *testServer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, DNSNames: []string{"localhost"},
		IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	ln, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{quicaudio.ALPN},
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}, &quic.Config{EnableDatagrams: true, MaxIncomingUniStreams: 16, MaxIdleTimeout: 10 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return &testServer{
		t: t, ln: ln,
		clientTLS: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: "localhost"},
	}
}

func (s *testServer) acceptControl(ctx context.Context) (*quic.Conn, *quic.Stream, bool) {
	conn, err := s.ln.Accept(ctx)
	if err != nil {
		return nil, nil, false
	}
	ctl, err := conn.AcceptStream(ctx)
	if err != nil {
		_ = conn.CloseWithError(0, "no ctl")
		return nil, nil, false
	}
	return conn, ctl, true
}

func (s *testServer) serveJoin(ctx context.Context, fn func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope)) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		conn, ctl, ok := s.acceptControl(ctx)
		if !ok {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()
		fn(conn, ctl, readCtl(s.t, ctl))
	}()
}

func (s *testServer) dialCfg(token string) quicaudio.Config {
	return quicaudio.Config{
		Addr: s.ln.Addr().String(), Token: token, Room: "room-" + token,
		TLSConfig: s.clientTLS, AllowPlaintextDev: true,
	}
}

func defaultJoined(mode string, track *quicaudio.TrackInfo) quicaudio.Joined {
	return quicaudio.Joined{
		SessionID: "sess-1", MediaSessionID: "msess-1", Grant: "grant-1",
		EndpointGeneration: "1", AttachmentID: "att-1", AttachmentGeneration: "1",
		Track: track, Flows: &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
		MaxAudioMessage: quicaudio.MaxAudioRTP, LivenessIntervalMs: 10000, RTPMode: mode,
	}
}

func defaultReady(gen, mode string, track *quicaudio.TrackInfo) quicaudio.Ready {
	return quicaudio.Ready{
		AttachmentID: "att-" + gen, AttachmentGeneration: gen, SourceEpoch: 1,
		Track: track, Flows: &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
		MaxAudioMessage: quicaudio.MaxAudioRTP, LivenessIntervalMs: 10000, RTPMode: mode,
	}
}

func activeTrack(trackID, sourceEpoch, ssrc uint32) quicaudio.TrackConfig {
	return quicaudio.TrackConfig{
		State: "active", TrackID: trackID, SourceEpoch: sourceEpoch, SSRC: ssrc,
		PayloadType: quicaudio.DefaultPayloadType, Codec: "opus",
		SampleRate: 48000, Channels: 1, FrameMs: 20, E2EEProfile: quicaudio.PlainDevProfile,
	}
}

func pubTrackInfo(epoch, ssrc uint32) *quicaudio.TrackInfo {
	return &quicaudio.TrackInfo{TrackID: 0, SourceEpoch: epoch, SSRC: ssrc, PayloadType: quicaudio.DefaultPayloadType, Codec: "opus"}
}

func sendCtl(t *testing.T, ctl *quic.Stream, typ, reqID string, body any) {
	t.Helper()
	js, err := quicaudio.MarshalControl(typ, reqID, body)
	require.NoError(t, err)
	rec, err := quicaudio.AppendControlRecord(nil, js)
	require.NoError(t, err)
	_, err = ctl.Write(rec)
	require.NoError(t, err)
}

func readCtl(t *testing.T, ctl *quic.Stream) quicaudio.Envelope {
	t.Helper()
	raw, err := quicaudio.ReadControlRecord(ctl)
	require.NoError(t, err)
	env, err := quicaudio.ParseControl(raw)
	require.NoError(t, err)
	return env
}

func makeRTP(pt uint8, seq uint16, ts, ssrc uint32, payload []byte) []byte {
	pkt := make([]byte, 12+len(payload))
	pkt[0], pkt[1] = 0x80, pt&0x7f
	binary.BigEndian.PutUint16(pkt[2:4], seq)
	binary.BigEndian.PutUint32(pkt[4:8], ts)
	binary.BigEndian.PutUint32(pkt[8:12], ssrc)
	copy(pkt[12:], payload)
	return pkt
}

func openDownlink(t *testing.T, ctx context.Context, conn *quic.Conn, p quicaudio.StreamPreface) *quic.SendStream {
	t.Helper()
	st, err := conn.OpenUniStreamSync(ctx)
	require.NoError(t, err)
	_, err = st.Write(quicaudio.AppendStreamPreface(nil, p))
	require.NoError(t, err)
	return st
}

func writeStreamRTP(t *testing.T, st *quic.SendStream, pkt []byte) {
	t.Helper()
	frame, err := quicaudio.AppendRFC4571(nil, pkt)
	require.NoError(t, err)
	_, err = st.Write(frame)
	require.NoError(t, err)
}

func sendDatagramRTP(t *testing.T, conn *quic.Conn, pkt []byte) {
	t.Helper()
	dgram, err := quicaudio.AppendFlowDatagram(nil, quicaudio.FlowRTP, pkt)
	require.NoError(t, err)
	require.NoError(t, conn.SendDatagram(dgram))
}

func waitStopSending(t *testing.T, st *quic.SendStream, want quic.StreamErrorCode) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		select {
		case <-st.Context().Done():
			var se *quic.StreamError
			if errors.As(context.Cause(st.Context()), &se) {
				require.Equal(t, want, se.ErrorCode)
				return
			}
		case <-time.After(10 * time.Millisecond):
		}
		var se *quic.StreamError
		if _, err := st.Write(nil); errors.As(err, &se) {
			require.Equal(t, want, se.ErrorCode)
			return
		}
	}
	t.Fatalf("timed out waiting for STOP_SENDING(%#x)", uint64(want))
}

func TestClientStreamDuplex(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const pubSSRC, subSSRC uint32 = 0x11223344, 0xaabbccdd
	type uniResult struct {
		preface quicaudio.StreamPreface
		pkts    [][]byte
	}
	uniCh, closeCh, pongCh := make(chan uniResult, 1), make(chan quicaudio.Close, 1), make(chan quicaudio.Nonce, 1)

	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		require.Equal(t, "MEDIA_JOIN", env.Type)
		var join quicaudio.Join
		require.NoError(t, json.Unmarshal(env.Body, &join))
		require.Equal(t, "quic", join.Transport)
		require.Equal(t, quicaudio.RTPModeStream, join.RTPMode)
		require.Equal(t, pubSSRC, join.SSRC)

		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, pubTrackInfo(3, pubSSRC)))
		sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(42, 7, subSSRC))

		dl := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: 42, SourceEpoch: 7})
		writeStreamRTP(t, dl, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("down-1")))
		writeStreamRTP(t, dl, makeRTP(quicaudio.DefaultPayloadType, 2, 1920, subSSRC, []byte("down-2")))
		require.NoError(t, dl.Close())
		sendCtl(t, ctl, "PING", "p1", quicaudio.Nonce{Nonce: "n-42"})

		var uniWG sync.WaitGroup
		rs, err := conn.AcceptUniStream(ctx)
		require.NoError(t, err)
		uniWG.Add(1)
		go func() {
			defer uniWG.Done()
			pref, err := quicaudio.ReadStreamPreface(rs)
			require.NoError(t, err)
			var pkts [][]byte
			for {
				pkt, err := quicaudio.ReadStreamRecord(rs)
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				pkts = append(pkts, pkt)
			}
			uniCh <- uniResult{pref, pkts}
		}()

		for {
			raw, err := quicaudio.ReadControlRecord(ctl)
			if err != nil {
				break
			}
			e, err := quicaudio.ParseControl(raw)
			require.NoError(t, err)
			switch e.Type {
			case "PONG":
				var n quicaudio.Nonce
				require.NoError(t, json.Unmarshal(e.Body, &n))
				pongCh <- n
			case "CLOSE":
				var cl quicaudio.Close
				require.NoError(t, json.Unmarshal(e.Body, &cl))
				closeCh <- cl
				uniWG.Wait()
				return
			}
		}
		uniWG.Wait()
	})

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	cfg := srv.dialCfg("duplex")
	cfg.Publish, cfg.SSRC = true, pubSSRC
	cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt }

	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)
	require.Equal(t, quicaudio.RTPModeStream, client.EffectiveMode())
	require.Equal(t, "msess-1", client.MediaSessionID())

	rt := <-trackCh
	for _, want := range []string{"down-1", "down-2"} {
		p, err := rt.ReadRTP(ctx)
		require.NoError(t, err)
		require.Equal(t, []byte(want), p[12:])
	}

	require.NoError(t, client.WriteOpus([]byte("up-1"), 960, true))
	require.NoError(t, client.WriteOpus([]byte("up-2"), 960, false))
	_, err = client.PublishTrack(quicaudio.TrackInfo{TrackID: 9, SourceEpoch: 1, SSRC: 0x55667788})
	require.ErrorIs(t, err, quicaudio.ErrMultiplePublications)

	require.Equal(t, "n-42", (<-pongCh).Nonce)
	require.NoError(t, client.Close())
	require.Equal(t, "leave", (<-closeCh).Reason)

	got := <-uniCh
	require.Equal(t, quicaudio.StreamPreface{TrackID: 0, SourceEpoch: 3}, got.preface)
	require.Len(t, got.pkts, 2)
	require.Equal(t, []byte("up-1"), got.pkts[0][12:])
	require.Equal(t, []byte("up-2"), got.pkts[1][12:])
	require.Equal(t, uint8(0x80|quicaudio.DefaultPayloadType), got.pkts[0][1])
	require.Equal(t, uint8(quicaudio.DefaultPayloadType), got.pkts[1][1])
	srv.wg.Wait()
}

func TestClientStreamDeclinedFallsBackToDatagram(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const pubSSRC, subSSRC uint32 = 0x22334455, 0x66778899
	upCh := make(chan []byte, 1)

	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined("", pubTrackInfo(1, pubSSRC)))
		sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(7, 1, subSSRC))
		d, err := conn.ReceiveDatagram(ctx)
		require.NoError(t, err)
		flow, pkt, err := quicaudio.ParseFlowDatagram(d)
		require.NoError(t, err)
		require.Equal(t, uint64(quicaudio.FlowRTP), flow)
		upCh <- pkt
		sendDatagramRTP(t, conn, makeRTP(quicaudio.DefaultPayloadType, 10, 4800, subSSRC, []byte("dg-down")))
		<-conn.Context().Done()
	})

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	cfg := srv.dialCfg("dg")
	cfg.Publish, cfg.SSRC, cfg.RTPMode = true, pubSSRC, quicaudio.RTPModeStream
	cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt }

	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = client.Close() }()
	require.Equal(t, quicaudio.RTPModeDatagram, client.EffectiveMode())

	rt := <-trackCh
	require.NoError(t, client.WriteOpus([]byte("dg-up"), 960, false))
	require.Equal(t, []byte("dg-up"), (<-upCh)[12:])
	down, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("dg-down"), down[12:])
	require.NoError(t, client.Close())
	srv.wg.Wait()
}

func TestClientMediaCancelAndEpochRotation(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const trackID, sourceEpoch, subSSRC uint32 = 42, 7, 0xdeadbeef
	epoch0Sent, stop0, stop1 := make(chan struct{}), make(chan struct{}), make(chan struct{})

	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
		sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(trackID, sourceEpoch, subSSRC))

		st0 := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: trackID, SourceEpoch: sourceEpoch})
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("stale-0a")))
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 2, 1920, subSSRC, []byte("stale-0b")))
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 3, 2880, subSSRC, []byte("stale-0c")))
		close(epoch0Sent)

		for {
			if e := readCtl(t, ctl); e.Type == quicaudio.TypeMediaCancel {
				var mc quicaudio.MediaCancel
				require.NoError(t, json.Unmarshal(e.Body, &mc))
				require.Equal(t, quicaudio.MediaCancel{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1}, mc)
				break
			}
		}
		waitStopSending(t, st0, quic.StreamErrorCode(quicaudio.StreamObsolete))
		close(stop0)

		sendCtl(t, ctl, quicaudio.TypeMediaCancel, "", quicaudio.MediaCancel{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1})
		st1 := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1})
		writeStreamRTP(t, st1, makeRTP(quicaudio.DefaultPayloadType, 4, 3840, subSSRC, []byte("fresh-1")))

		sendCtl(t, ctl, quicaudio.TypeMediaCancel, "", quicaudio.MediaCancel{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 2})
		waitStopSending(t, st1, quic.StreamErrorCode(quicaudio.StreamObsolete))
		close(stop1)

		st2 := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 2})
		writeStreamRTP(t, st2, makeRTP(quicaudio.DefaultPayloadType, 5, 4800, subSSRC, []byte("fresh-2")))
		require.NoError(t, st2.Close())
		<-conn.Context().Done()
	})

	trackCh, cancelCh := make(chan *quicaudio.RemoteTrack, 1), make(chan quicaudio.MediaCancel, 2)
	cfg := srv.dialCfg("cancel")
	cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt }
	cfg.OnSpeechCancelled = func(tid, src, sp uint32) {
		cancelCh <- quicaudio.MediaCancel{TrackID: tid, SourceEpoch: src, SpeechEpoch: sp}
	}

	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	rt := <-trackCh
	<-epoch0Sent
	first, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("stale-0a"), first[12:])

	require.NoError(t, client.CancelSpeech(ctx, trackID))
	require.Equal(t, uint32(1), rt.SpeechEpoch())
	<-stop0

	require.Equal(t, quicaudio.MediaCancel{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 2}, <-cancelCh)
	<-stop1

	for {
		pkt, err := rt.ReadRTP(ctx)
		require.NoError(t, err)
		p := string(pkt[12:])
		require.NotEqual(t, "stale-0b", p)
		require.NotEqual(t, "stale-0c", p)
		if p == "fresh-2" {
			break
		}
	}
	require.NoError(t, client.Close())
	srv.wg.Wait()
}

func TestClientReconnectWithGrant(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const pubSSRC, subSSRC uint32 = 0x33445566, 0x778899aa
	drop1, dropped1, upCh := make(chan struct{}), make(chan struct{}), make(chan []byte, 1)

	srv.serveJoin(ctx, func(conn1 *quic.Conn, ctl1 *quic.Stream, env1 quicaudio.Envelope) {
		track := pubTrackInfo(1, pubSSRC)
		sendCtl(t, ctl1, "MEDIA_JOINED", env1.RequestID, defaultJoined(quicaudio.RTPModeStream, track))
		<-drop1
		_ = conn1.CloseWithError(0, "simulated drop")
		close(dropped1)

		conn2, ctl2, ok := srv.acceptControl(ctx)
		if !ok {
			return
		}
		defer func() { _ = conn2.CloseWithError(0, "done") }()
		env2 := readCtl(t, ctl2)
		require.Equal(t, "MEDIA_HELLO", env2.Type)
		var hello quicaudio.Hello
		require.NoError(t, json.Unmarshal(env2.Body, &hello))
		require.Equal(t, "msess-1", hello.MediaSessionID)
		require.Equal(t, "grant-1", hello.Grant)
		require.Equal(t, "2", hello.AttachmentGeneration)
		require.Equal(t, "quic", hello.Transport)
		require.Equal(t, quicaudio.RTPModeStream, hello.RTPMode)

		sendCtl(t, ctl2, "MEDIA_READY", env2.RequestID, defaultReady("2", quicaudio.RTPModeStream, track))
		sendCtl(t, ctl2, "TRACK_CONFIG", "", activeTrack(5, 2, subSSRC))
		dl := openDownlink(t, ctx, conn2, quicaudio.StreamPreface{TrackID: 5, SourceEpoch: 2})
		writeStreamRTP(t, dl, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("after-reconnect-down")))
		require.NoError(t, dl.Close())

		rs, err := conn2.AcceptUniStream(ctx)
		require.NoError(t, err)
		pref, err := quicaudio.ReadStreamPreface(rs)
		require.NoError(t, err)
		require.Equal(t, quicaudio.StreamPreface{TrackID: 0, SourceEpoch: 1}, pref)
		pkt, err := quicaudio.ReadStreamRecord(rs)
		require.NoError(t, err)
		upCh <- pkt
		<-conn2.Context().Done()
	})

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	cfg := srv.dialCfg("reconn")
	cfg.Publish, cfg.SSRC = true, pubSSRC
	cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt }

	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	close(drop1)
	<-dropped1
	require.NoError(t, client.Reconnect(ctx))
	require.Equal(t, quicaudio.RTPModeStream, client.EffectiveMode())

	require.NoError(t, client.WriteOpus([]byte("after-reconnect-up"), 960, true))
	require.Equal(t, []byte("after-reconnect-up"), (<-upCh)[12:])
	down, err := (<-trackCh).ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("after-reconnect-down"), down[12:])
	require.NoError(t, client.Close())
	srv.wg.Wait()
}

func TestClientRejectsBadPrefaceAndOversizeRecord(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan struct{})
	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
		sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(11, 2, 0xcafebabe))

		badPref, err := conn.OpenUniStreamSync(ctx)
		require.NoError(t, err)
		_, err = badPref.Write([]byte("BAD!000000000000"))
		require.NoError(t, err)
		waitStopSending(t, badPref, quic.StreamErrorCode(quicaudio.StreamInvalid))

		for _, badLen := range []uint16{quicaudio.MaxAudioRTP + 1, quicaudio.MinAudioRTP - 1} {
			st := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: 11, SourceEpoch: 2})
			var l [2]byte
			binary.BigEndian.PutUint16(l[:], badLen)
			_, err = st.Write(l[:])
			require.NoError(t, err)
			waitStopSending(t, st, quic.StreamErrorCode(quicaudio.StreamInvalid))
		}
		close(done)
		<-conn.Context().Done()
	})

	client, err := quicaudio.Dial(ctx, srv.dialCfg("bad"))
	require.NoError(t, err)
	<-done
	require.NoError(t, client.Close())
	srv.wg.Wait()
}

func TestClientConcurrentWriteRTPAndClose(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const pubSSRC uint32 = 0x44556677
	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, pubTrackInfo(1, pubSSRC)))
		go func() {
			for {
				rs, err := conn.AcceptUniStream(conn.Context())
				if err != nil {
					return
				}
				go func() { _, _ = io.Copy(io.Discard, rs) }()
			}
		}()
		<-conn.Context().Done()
	})

	cfg := srv.dialCfg("race")
	cfg.Publish, cfg.SSRC = true, pubSSRC
	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)

	pkt := makeRTP(quicaudio.DefaultPayloadType, 1, 960, pubSSRC, []byte("race-payload"))
	started := make(chan struct{}, 4)
	var writers sync.WaitGroup
	for range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			started <- struct{}{}
			for range 200 {
				if err := client.WriteRTP(pkt); err != nil {
					return
				}
			}
		}()
	}
	for range 4 {
		<-started
	}

	require.NoError(t, client.Close())
	writers.Wait()
	<-client.Done()
	srv.wg.Wait()
}

func TestClientHybridMode(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const pubSSRC, subSSRC uint32 = 0x10203040, 0x50607080
	upCh := make(chan []byte, 1)

	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		var join quicaudio.Join
		require.NoError(t, json.Unmarshal(env.Body, &join))
		require.Empty(t, join.RTPMode)
		require.Equal(t, quicaudio.RTPModeStream, join.UplinkRTPMode)
		require.Equal(t, quicaudio.RTPModeDatagram, join.DownlinkRTPMode)

		j := defaultJoined("", pubTrackInfo(4, pubSSRC))
		j.UplinkRTPMode, j.DownlinkRTPMode = quicaudio.RTPModeStream, quicaudio.RTPModeDatagram
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, j)
		sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(19, 1, subSSRC))

		rs, err := conn.AcceptUniStream(ctx)
		require.NoError(t, err)
		pref, err := quicaudio.ReadStreamPreface(rs)
		require.NoError(t, err)
		require.Equal(t, quicaudio.StreamPreface{TrackID: 0, SourceEpoch: 4}, pref)
		pkt, err := quicaudio.ReadStreamRecord(rs)
		require.NoError(t, err)
		upCh <- pkt

		sendDatagramRTP(t, conn, makeRTP(quicaudio.DefaultPayloadType, 7, 6720, subSSRC, []byte("hybrid-down-dg")))
		<-conn.Context().Done()
	})

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	cfg := srv.dialCfg("hyb")
	cfg.Publish, cfg.SSRC = true, pubSSRC
	cfg.UplinkRTPMode, cfg.DownlinkRTPMode = quicaudio.RTPModeStream, quicaudio.RTPModeDatagram
	cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt }

	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	require.Equal(t, "hybrid", client.EffectiveMode())
	require.Equal(t, quicaudio.RTPModeStream, client.EffectiveUplinkMode())
	require.Equal(t, quicaudio.RTPModeDatagram, client.EffectiveDownlinkMode())

	rt := <-trackCh
	require.Error(t, client.CancelSpeech(ctx, 19))
	require.NoError(t, client.WriteOpus([]byte("hybrid-up-stream"), 960, true))
	require.Equal(t, []byte("hybrid-up-stream"), (<-upCh)[12:])
	down, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("hybrid-down-dg"), down[12:])
	require.NoError(t, client.Close())
	srv.wg.Wait()
}

// P0 #1: Profile negotiation & validation.
func TestClientProfileNegotiationAndValidation(t *testing.T) {
	t.Parallel()

	t.Run("default_rejects_unoffered_plaintext", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
			var join quicaudio.Join
			require.NoError(t, json.Unmarshal(env.Body, &join))
			require.Empty(t, join.Capabilities.E2EEProfiles)
			sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
			sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(1, 1, 0x1001))
			emptyProf := activeTrack(2, 1, 0x1002)
			emptyProf.E2EEProfile = ""
			sendCtl(t, ctl, "TRACK_CONFIG", "", emptyProf)
			<-conn.Context().Done()
		})

		onTrack := make(chan uint32, 2)
		cfg := srv.dialCfg("p1")
		cfg.AllowPlaintextDev = false
		cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { onTrack <- rt.TrackConfig().TrackID }

		client, err := quicaudio.Dial(ctx, cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		select {
		case tid := <-onTrack:
			t.Fatalf("unexpected OnTrack(%d)", tid)
		case <-time.After(150 * time.Millisecond):
		}
		_, ok1 := client.Track(1)
		_, ok2 := client.Track(2)
		require.False(t, ok1)
		require.False(t, ok2)
		require.NoError(t, client.Close())
		srv.wg.Wait()
	})

	t.Run("explicit_dev_plaintext_on_join_and_hello", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		srv.serveJoin(ctx, func(conn1 *quic.Conn, ctl1 *quic.Stream, env1 quicaudio.Envelope) {
			var join quicaudio.Join
			require.NoError(t, json.Unmarshal(env1.Body, &join))
			require.Equal(t, []string{quicaudio.PlainDevProfile}, join.Capabilities.E2EEProfiles)
			sendCtl(t, ctl1, "MEDIA_JOINED", env1.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))

			unoffered := activeTrack(10, 1, 0x2010)
			unoffered.E2EEProfile = "qa-sframe-mls/1"
			sendCtl(t, ctl1, "TRACK_CONFIG", "", unoffered)
			sendCtl(t, ctl1, "TRACK_CONFIG", "", activeTrack(11, 1, 0x2011))

			conn2, ctl2, ok := srv.acceptControl(ctx)
			if !ok {
				return
			}
			defer func() { _ = conn2.CloseWithError(0, "done") }()
			env2 := readCtl(t, ctl2)
			var hello quicaudio.Hello
			require.NoError(t, json.Unmarshal(env2.Body, &hello))
			require.Equal(t, []string{quicaudio.PlainDevProfile}, hello.Capabilities.E2EEProfiles)
			sendCtl(t, ctl2, "MEDIA_READY", env2.RequestID, defaultReady(hello.AttachmentGeneration, quicaudio.RTPModeStream, nil))
			<-conn2.Context().Done()
		})

		trackCh := make(chan uint32, 2)
		cfg := srv.dialCfg("p2")
		cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt.TrackConfig().TrackID }

		client, err := quicaudio.Dial(ctx, cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		require.Equal(t, uint32(11), <-trackCh)
		_, ok10 := client.Track(10)
		require.False(t, ok10)
		require.NoError(t, client.Reconnect(ctx))
		require.NoError(t, client.Close())
		srv.wg.Wait()
	})
}

// P0 #2: Reentrant Close() and Reconnect() from OnTrack must never deadlock.
func TestClientReentrantCloseAndReconnectFromOnTrack(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"close", "reconnect"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			srv.serveJoin(ctx, func(conn1 *quic.Conn, ctl1 *quic.Stream, env1 quicaudio.Envelope) {
				sendCtl(t, ctl1, "MEDIA_JOINED", env1.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
				sendCtl(t, ctl1, "TRACK_CONFIG", "", activeTrack(1, 1, 0x3001))
				if action == "reconnect" {
					conn2, ctl2, ok := srv.acceptControl(ctx)
					if !ok {
						return
					}
					defer func() { _ = conn2.CloseWithError(0, "done") }()
					env2 := readCtl(t, ctl2)
					var hello quicaudio.Hello
					require.NoError(t, json.Unmarshal(env2.Body, &hello))
					sendCtl(t, ctl2, "MEDIA_READY", env2.RequestID, defaultReady(hello.AttachmentGeneration, quicaudio.RTPModeStream, nil))
					<-conn2.Context().Done()
					return
				}
				<-conn1.Context().Done()
			})

			var mu sync.Mutex
			var client *quicaudio.Client
			resCh := make(chan error, 1)
			cfg := srv.dialCfg("re-" + action)
			cfg.OnTrack = func(_ *quicaudio.RemoteTrack) {
				mu.Lock()
				cl := client
				mu.Unlock()
				if action == "close" {
					resCh <- cl.Close()
				} else {
					resCh <- cl.Reconnect(ctx)
				}
			}

			c, err := quicaudio.Dial(ctx, cfg)
			require.NoError(t, err)
			mu.Lock()
			client = c
			mu.Unlock()

			select {
			case err := <-resCh:
				require.NoError(t, err)
			case <-time.After(3 * time.Second):
				t.Fatalf("deadlock: %s from OnTrack did not return", action)
			}
			require.NoError(t, c.Close())
			<-c.Done()
			srv.wg.Wait()
		})
	}
}

// P0 #3a: Close() racing with MEDIA_CANCEL must never double-close epochCh.
func TestClientCloseRacingMediaCancelNoPanic(t *testing.T) {
	t.Parallel()
	for i := range 10 {
		srv := newTestServer(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
			sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
			sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(1, 1, 0x4001))
			for ep := uint32(1); ep <= 20; ep++ {
				js, _ := quicaudio.MarshalControl(quicaudio.TypeMediaCancel, "", quicaudio.MediaCancel{TrackID: 1, SourceEpoch: 1, SpeechEpoch: ep})
				rec, _ := quicaudio.AppendControlRecord(nil, js)
				if _, err := ctl.Write(rec); err != nil {
					return
				}
			}
			<-conn.Context().Done()
		})

		ready := make(chan struct{}, 1)
		cfg := srv.dialCfg("rc")
		cfg.OnTrack = func(_ *quicaudio.RemoteTrack) {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
		client, err := quicaudio.Dial(ctx, cfg)
		require.NoError(t, err, "iter %d", i)
		<-ready
		require.NoError(t, client.Close())
		srv.wg.Wait()
		cancel()
	}
}

// P0 #3b: Invalid flow IDs (>= 1<<62 or duplicate) and bad media limits must fail without panic.
func TestClientRejectsInvalidFlowIDAndVarintHelper(t *testing.T) {
	t.Parallel()
	_, err := quicaudio.AppendFlowDatagram(nil, 1<<62, []byte("abc"))
	require.ErrorIs(t, err, quicaudio.ErrInvalidFlow)

	cases := []struct {
		name  string
		flows *quicaudio.Flows
		max   uint32
	}{
		{"rtp_overflow", &quicaudio.Flows{RTP: 1 << 62, RTCP: 1}, quicaudio.MaxAudioRTP},
		{"rtcp_overflow", &quicaudio.Flows{RTP: 0, RTCP: 1 << 62}, quicaudio.MaxAudioRTP},
		{"duplicate_flows", &quicaudio.Flows{RTP: 5, RTCP: 5}, quicaudio.MaxAudioRTP},
		{"max_too_small", &quicaudio.Flows{RTP: 0, RTCP: 1}, quicaudio.MinAudioRTP - 1},
		{"max_too_large", &quicaudio.Flows{RTP: 0, RTCP: 1}, quicaudio.MaxAudioRTP + 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
				j := defaultJoined(quicaudio.RTPModeDatagram, nil)
				j.Flows, j.MaxAudioMessage = tc.flows, tc.max
				sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, j)
				<-conn.Context().Done()
			})

			cfg := srv.dialCfg("fl")
			cfg.RTPMode = quicaudio.RTPModeDatagram
			client, err := quicaudio.Dial(ctx, cfg)
			require.Error(t, err)
			require.Nil(t, client)
			srv.wg.Wait()
		})
	}
}

// P0 #4 + P1: Reconnect fresh authorization boundary, track: null, Done() across reconnect,
// decimal u64 attempt_id, and echoed attachment_generation validation.
func TestClientReconnectFreshAuthorizationBoundary(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const pubSSRC, subSSRC uint32 = 0x51525354, 0x61626364
	drop1, sendFresh := make(chan struct{}), make(chan struct{})

	srv.serveJoin(ctx, func(conn1 *quic.Conn, ctl1 *quic.Stream, env1 quicaudio.Envelope) {
		sendCtl(t, ctl1, "MEDIA_JOINED", env1.RequestID, defaultJoined(quicaudio.RTPModeStream, pubTrackInfo(1, pubSSRC)))
		sendCtl(t, ctl1, "TRACK_CONFIG", "", activeTrack(5, 1, subSSRC))
		<-drop1
		_ = conn1.CloseWithError(0, "dropped")

		conn2, ctl2, ok := srv.acceptControl(ctx)
		if !ok {
			return
		}
		defer func() { _ = conn2.CloseWithError(0, "done") }()
		env2 := readCtl(t, ctl2)
		var hello quicaudio.Hello
		require.NoError(t, json.Unmarshal(env2.Body, &hello))
		n, err := strconv.ParseUint(hello.AttemptID, 10, 64)
		require.NoError(t, err)
		require.Greater(t, n, uint64(0))

		sendCtl(t, ctl2, "MEDIA_READY", env2.RequestID, defaultReady(hello.AttachmentGeneration, quicaudio.RTPModeStream, nil))
		dl := openDownlink(t, ctx, conn2, quicaudio.StreamPreface{TrackID: 5, SourceEpoch: 1})
		writeStreamRTP(t, dl, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("parked-until-config")))
		require.NoError(t, dl.Close())

		<-sendFresh
		sendCtl(t, ctl2, "TRACK_CONFIG", "", activeTrack(5, 1, subSSRC))
		<-conn2.Context().Done()
	})

	trackCh := make(chan *quicaudio.RemoteTrack, 2)
	cfg := srv.dialCfg("bound")
	cfg.Publish, cfg.SSRC = true, pubSSRC
	cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt }

	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	rt1 := <-trackCh
	att1Done := client.AttachmentDone()

	close(drop1)
	<-att1Done
	_, stillAuthorized := client.Track(5)
	require.False(t, stillAuthorized)
	_, err = rt1.ReadRTP(ctx)
	require.ErrorIs(t, err, io.EOF)
	select {
	case <-client.Done():
		t.Fatal("Client.Done() closed on transport drop")
	default:
	}

	require.NoError(t, client.Reconnect(ctx))
	require.Nil(t, client.OwnTrack())
	require.Nil(t, client.LocalTrack())
	require.Error(t, client.WriteOpus([]byte("nope"), 960, false))
	select {
	case <-client.Done():
		t.Fatal("Client.Done() closed after Reconnect")
	case <-client.AttachmentDone():
		t.Fatal("new AttachmentDone() closed after Reconnect")
	default:
	}
	_, ok := client.Track(5)
	require.False(t, ok)

	close(sendFresh)
	pkt, err := (<-trackCh).ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("parked-until-config"), pkt[12:])
	require.NoError(t, client.Close())
	<-client.Done()
	srv.wg.Wait()
}

// P0 #5: Obsolete stream reset (0x5101) flushes queued speech immediately before delayed MEDIA_CANCEL.
func TestClientObsoleteStreamResetFlushesBeforeControl(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const trackID, sourceEpoch, subSSRC uint32 = 42, 7, 0x99887766
	firstRead, quarantined, reopenRejected := make(chan struct{}), make(chan struct{}), make(chan struct{})

	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
		sendCtl(t, ctl, "TRACK_CONFIG", "", activeTrack(trackID, sourceEpoch, subSSRC))

		st0 := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: trackID, SourceEpoch: sourceEpoch})
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("pkt-0-1")))
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 2, 1920, subSSRC, []byte("pkt-0-2-obsolete")))
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 3, 2880, subSSRC, []byte("pkt-0-3-obsolete")))

		<-firstRead
		st0.CancelWrite(quic.StreamErrorCode(quicaudio.StreamObsolete))
		// Different QUIC streams can overtake RESET_STREAM on the wire.
		select {
		case <-quarantined:
		case <-ctx.Done():
			return
		}
		reopen := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: trackID, SourceEpoch: sourceEpoch})
		waitStopSending(t, reopen, quic.StreamErrorCode(quicaudio.StreamObsolete))
		close(reopenRejected)

		time.Sleep(200 * time.Millisecond)
		sendCtl(t, ctl, quicaudio.TypeMediaCancel, "", quicaudio.MediaCancel{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1})
		st1 := openDownlink(t, ctx, conn, quicaudio.StreamPreface{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1})
		writeStreamRTP(t, st1, makeRTP(quicaudio.DefaultPayloadType, 4, 3840, subSSRC, []byte("pkt-1-fresh")))
		require.NoError(t, st1.Close())
		<-conn.Context().Done()
	})

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	cfg := srv.dialCfg("ob")
	cfg.OnTrack = func(rt *quicaudio.RemoteTrack) { trackCh <- rt }
	client, err := quicaudio.Dial(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	rt := <-trackCh
	p1, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("pkt-0-1"), p1[12:])

	close(firstRead)
	require.Eventually(t, rt.QuarantinedForTest, time.Second, time.Millisecond)
	close(quarantined)
	select {
	case <-reopenRejected:
	case <-ctx.Done():
		t.Fatal("obsolete stream was not rejected")
	}

	next, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("pkt-1-fresh"), next[12:])
	require.NoError(t, client.Close())
	srv.wg.Wait()
}

// P1: Reject unsolicited or malformed per-direction RTP mode replies.
func TestClientRejectsUnsolicitedAndMalformedDirectionModes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, reqUp, reqDown, repUp, repDown string
	}{
		{"unsolicited_downlink_stream", quicaudio.RTPModeStream, quicaudio.RTPModeDatagram, quicaudio.RTPModeStream, quicaudio.RTPModeStream},
		{"unsolicited_uplink_stream", quicaudio.RTPModeDatagram, quicaudio.RTPModeStream, quicaudio.RTPModeStream, quicaudio.RTPModeStream},
		{"unknown_uplink_mode", quicaudio.RTPModeStream, quicaudio.RTPModeStream, "bogus-v9", quicaudio.RTPModeStream},
		{"unknown_downlink_mode", quicaudio.RTPModeStream, quicaudio.RTPModeStream, quicaudio.RTPModeStream, "bogus-v9"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
				j := defaultJoined("", nil)
				j.UplinkRTPMode, j.DownlinkRTPMode = tc.repUp, tc.repDown
				sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, j)
				<-conn.Context().Done()
			})

			cfg := srv.dialCfg("modes")
			cfg.UplinkRTPMode, cfg.DownlinkRTPMode = tc.reqUp, tc.reqDown
			client, err := quicaudio.Dial(ctx, cfg)
			require.Error(t, err)
			require.Nil(t, client)
			srv.wg.Wait()
		})
	}
}

func TestDialRejectsMissingSessionIdentity(t *testing.T) {
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	srv.serveJoin(ctx, func(conn *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, nil)
		<-conn.Context().Done()
	})
	client, err := quicaudio.Dial(ctx, srv.dialCfg("missing"))
	if client != nil {
		_ = client.Close()
	}
	require.Error(t, err)
	srv.wg.Wait()
}

func TestCloseDuringReplacement(t *testing.T) {
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	srv.serveJoin(ctx, func(_ *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
		conn, ctl2, ok := srv.acceptControl(ctx)
		if !ok {
			return
		}
		hello := readCtl(t, ctl2)
		sendCtl(t, ctl2, "MEDIA_READY", hello.RequestID, defaultReady("2", quicaudio.RTPModeStream, nil))
		<-conn.Context().Done()
	})
	c, err := quicaudio.Dial(ctx, srv.dialCfg("replace"))
	require.NoError(t, err)
	first := c.AttachmentDone()
	reconnected := make(chan error, 1)
	go func() { reconnected <- c.Reconnect(ctx) }()
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal("first attachment still live")
	}
	second := c.AttachmentDone()
	require.NoError(t, c.Close())
	require.NoError(t, <-reconnected)
	select {
	case <-second:
	default:
		t.Fatal("replacement survived Close")
	}
	srv.wg.Wait()
}

func TestCloseDuringReconnectHandshakeLeavesOnReplacement(t *testing.T) {
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	helloSeen, clientClosed := make(chan struct{}), make(chan struct{})
	gotClose := make(chan quicaudio.Close, 1)
	srv.serveJoin(ctx, func(_ *quic.Conn, ctl *quic.Stream, env quicaudio.Envelope) {
		sendCtl(t, ctl, "MEDIA_JOINED", env.RequestID, defaultJoined(quicaudio.RTPModeStream, nil))
		conn, ctl2, ok := srv.acceptControl(ctx)
		if !ok {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()
		hello := readCtl(t, ctl2)
		close(helloSeen)
		<-clientClosed
		// The server has made generation 2 current; the CLOSE sent on generation 1 is moot.
		sendCtl(t, ctl2, "MEDIA_READY", hello.RequestID, defaultReady("2", quicaudio.RTPModeStream, nil))
		for {
			raw, err := quicaudio.ReadControlRecord(ctl2)
			if err != nil {
				return
			}
			if e, err := quicaudio.ParseControl(raw); err == nil && e.Type == "CLOSE" {
				var body quicaudio.Close
				_ = json.Unmarshal(e.Body, &body)
				gotClose <- body
				return
			}
		}
	})
	c, err := quicaudio.Dial(ctx, srv.dialCfg("close-mid-reconnect"))
	require.NoError(t, err)
	reconnected := make(chan error, 1)
	go func() { reconnected <- c.Reconnect(ctx) }()
	<-helloSeen
	require.NoError(t, c.Close())
	close(clientClosed)
	require.Error(t, <-reconnected)
	select {
	case body := <-gotClose:
		require.Equal(t, "leave", body.Reason)
	case <-ctx.Done():
		t.Fatal("replacement attachment closed without CLOSE leave")
	}
	srv.wg.Wait()
}

func TestCancelHandshakeWhileWaitingForJoined(t *testing.T) {
	srv := newTestServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	srv.serveJoin(ctx, func(conn *quic.Conn, _ *quic.Stream, _ quicaudio.Envelope) {
		cancel()
		<-conn.Context().Done()
	})
	client, err := quicaudio.Dial(ctx, srv.dialCfg("cancel"))
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, client)
	srv.wg.Wait()
}
