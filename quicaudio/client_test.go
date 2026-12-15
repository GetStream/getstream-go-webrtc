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
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/quicaudio"
)

type testTLS struct {
	server *tls.Config
	client *tls.Config
}

func newLoopbackTLS(t *testing.T) testTLS {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	pool := x509.NewCertPool()
	pool.AddCert(cert)

	return testTLS{
		server: &tls.Config{
			MinVersion: tls.VersionTLS13,
			NextProtos: []string{quicaudio.ALPN},
			Certificates: []tls.Certificate{{
				Certificate: [][]byte{der},
				PrivateKey:  key,
			}},
		},
		client: &tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    pool,
			ServerName: "localhost",
		},
	}
}

func listenLoopbackQUIC(t *testing.T, tlsCfg *tls.Config) *quic.Listener {
	t.Helper()
	ln, err := quic.ListenAddr("127.0.0.1:0", tlsCfg, &quic.Config{
		EnableDatagrams:       true,
		MaxIncomingUniStreams: 16,
		MaxIdleTimeout:        10 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func sendServerControl(t *testing.T, ctl *quic.Stream, typ, reqID string, body any) {
	t.Helper()
	js, err := quicaudio.MarshalControl(typ, reqID, body)
	require.NoError(t, err)
	rec, err := quicaudio.AppendControlRecord(nil, js)
	require.NoError(t, err)
	_, err = ctl.Write(rec)
	require.NoError(t, err)
}

func readServerControl(t *testing.T, ctl *quic.Stream) quicaudio.Envelope {
	t.Helper()
	raw, err := quicaudio.ReadControlRecord(ctl)
	require.NoError(t, err)
	env, err := quicaudio.ParseControl(raw)
	require.NoError(t, err)
	return env
}

func makeRTP(pt uint8, seq uint16, ts, ssrc uint32, payload []byte) []byte {
	pkt := make([]byte, 12+len(payload))
	pkt[0] = 0x80
	pkt[1] = pt & 0x7f
	binary.BigEndian.PutUint16(pkt[2:4], seq)
	binary.BigEndian.PutUint32(pkt[4:8], ts)
	binary.BigEndian.PutUint32(pkt[8:12], ssrc)
	copy(pkt[12:], payload)
	return pkt
}

func openDownlinkStream(t *testing.T, ctx context.Context, conn *quic.Conn, p quicaudio.StreamPreface) *quic.SendStream {
	t.Helper()
	st, err := conn.OpenUniStreamSync(ctx)
	require.NoError(t, err)
	preface := quicaudio.AppendStreamPreface(nil, p)
	_, err = st.Write(preface)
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

func waitForStopSending(t *testing.T, st *quic.SendStream, wantCode quic.StreamErrorCode) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-st.Context().Done():
			err := context.Cause(st.Context())
			var se *quic.StreamError
			if errors.As(err, &se) {
				require.Equal(t, wantCode, se.ErrorCode)
				return
			}
		case <-time.After(10 * time.Millisecond):
		}
		// Trigger a write check if context hasn't surfaced yet.
		_, err := st.Write(nil)
		var se *quic.StreamError
		if errors.As(err, &se) {
			require.Equal(t, wantCode, se.ErrorCode)
			return
		}
	}
	t.Fatalf("timed out waiting for STOP_SENDING(%#x)", uint64(wantCode))
}

func TestClientStreamDuplex(t *testing.T) {
	t.Parallel()

	tlsPair := newLoopbackTLS(t)
	ln := listenLoopbackQUIC(t, tlsPair.server)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		pubTrackID     uint32 = 0
		pubSourceEpoch uint32 = 3
		pubSSRC        uint32 = 0x11223344

		extraTrackID     uint32 = 9
		extraSourceEpoch uint32 = 1
		extraSSRC        uint32 = 0x55667788

		subTrackID     uint32 = 42
		subSourceEpoch uint32 = 7
		subSSRC        uint32 = 0xaabbccdd
	)

	type receivedUni struct {
		preface quicaudio.StreamPreface
		pkts    [][]byte
	}
	srvUniCh := make(chan receivedUni, 2)
	srvCloseCh := make(chan quicaudio.Close, 1)
	srvPongCh := make(chan quicaudio.Nonce, 1)

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()

		ctl, err := conn.AcceptStream(ctx)
		require.NoError(t, err)

		env := readServerControl(t, ctl)
		require.Equal(t, "MEDIA_JOIN", env.Type)
		var join quicaudio.Join
		require.NoError(t, json.Unmarshal(env.Body, &join))
		require.Equal(t, "tok-1", join.Token)
		require.Equal(t, "room-1", join.Room)
		require.Equal(t, "quic", join.Transport)
		require.Equal(t, quicaudio.RTPModeStream, join.RTPMode)
		require.True(t, join.Publish)
		require.Equal(t, pubSSRC, join.SSRC)

		sendServerControl(t, ctl, "MEDIA_JOINED", env.RequestID, quicaudio.Joined{
			SessionID:            "sess-1",
			MediaSessionID:       "msess-1",
			Grant:                "grant-1",
			EndpointGeneration:   "1",
			AttachmentID:         "att-1",
			AttachmentGeneration: "1",
			Track: &quicaudio.TrackInfo{
				TrackID:     pubTrackID,
				SourceEpoch: pubSourceEpoch,
				SSRC:        pubSSRC,
				PayloadType: quicaudio.DefaultPayloadType,
				Codec:       "opus",
			},
			Flows:              &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:    quicaudio.MaxAudioRTP,
			LivenessIntervalMs: 10000,
			RTPMode:            quicaudio.RTPModeStream,
		})

		// Send TRACK_CONFIG and two downlink RTP packets over a uni stream.
		sendServerControl(t, ctl, "TRACK_CONFIG", "", quicaudio.TrackConfig{
			State:         "active",
			TrackID:       subTrackID,
			SourceEpoch:   subSourceEpoch,
			SSRC:          subSSRC,
			PayloadType:   quicaudio.DefaultPayloadType,
			ParticipantID: "remote-user",
			Codec:         "opus",
			SampleRate:    48000,
			Channels:      1,
			FrameMs:       20,
		})

		dl := openDownlinkStream(t, ctx, conn, quicaudio.StreamPreface{
			TrackID:     subTrackID,
			SourceEpoch: subSourceEpoch,
			SpeechEpoch: 0,
		})
		writeStreamRTP(t, dl, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("down-1")))
		writeStreamRTP(t, dl, makeRTP(quicaudio.DefaultPayloadType, 2, 1920, subSSRC, []byte("down-2")))
		require.NoError(t, dl.Close())

		// Exercise server->client PING and expect PONG.
		sendServerControl(t, ctl, "PING", "ping-1", quicaudio.Nonce{Nonce: "n-42"})

		// Accept two client uplink uni streams (primary + extra PublishTrack).
		var uniWG sync.WaitGroup
		for range 2 {
			rs, err := conn.AcceptUniStream(ctx)
			require.NoError(t, err)
			uniWG.Add(1)
			go func(rs *quic.ReceiveStream) {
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
				srvUniCh <- receivedUni{preface: pref, pkts: pkts}
			}(rs)
		}

		// Read control messages until CLOSE.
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
				srvPongCh <- n
			case "CLOSE":
				var cl quicaudio.Close
				require.NoError(t, json.Unmarshal(e.Body, &cl))
				srvCloseCh <- cl
				uniWG.Wait()
				return
			}
		}
		uniWG.Wait()
	}()

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	client, err := quicaudio.Dial(ctx, quicaudio.Config{
		Addr:      ln.Addr().String(),
		Token:     "tok-1",
		Room:      "room-1",
		TLSConfig: tlsPair.client,
		Publish:   true,
		SSRC:      pubSSRC,
		OnTrack: func(rt *quicaudio.RemoteTrack) {
			trackCh <- rt
		},
	})
	require.NoError(t, err)
	require.Equal(t, quicaudio.RTPModeStream, client.EffectiveMode())
	require.Equal(t, "msess-1", client.MediaSessionID())

	// Receive downlink packets in order.
	rt := <-trackCh
	require.Equal(t, subTrackID, rt.TrackConfig().TrackID)

	p1, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("down-1"), p1[12:])
	p2, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("down-2"), p2[12:])

	// Publish on primary track via WriteOpus and on a second LocalTrack via PublishTrack.
	require.NoError(t, client.WriteOpus([]byte("up-1"), 960, true))
	require.NoError(t, client.WriteOpus([]byte("up-2"), 960, false))

	extra := client.PublishTrack(quicaudio.TrackInfo{
		TrackID:     extraTrackID,
		SourceEpoch: extraSourceEpoch,
		SSRC:        extraSSRC,
		PayloadType: quicaudio.DefaultPayloadType,
		Codec:       "opus",
	})
	require.NoError(t, extra.WriteOpus([]byte("extra-1"), 960, true))
	require.NoError(t, extra.Close())

	// Verify server received PONG.
	select {
	case pong := <-srvPongCh:
		require.Equal(t, "n-42", pong.Nonce)
	case <-ctx.Done():
		t.Fatal("timed out waiting for PONG")
	}

	require.NoError(t, client.Close())

	// Verify server received CLOSE ("leave") and both uplink streams with exact prefaces and payloads.
	cl := <-srvCloseCh
	require.Equal(t, "leave", cl.Reason)

	got := make(map[uint32]receivedUni, 2)
	for range 2 {
		u := <-srvUniCh
		got[u.preface.TrackID] = u
	}

	primary := got[pubTrackID]
	require.Equal(t, quicaudio.StreamPreface{TrackID: pubTrackID, SourceEpoch: pubSourceEpoch, SpeechEpoch: 0}, primary.preface)
	require.Len(t, primary.pkts, 2)
	require.Equal(t, []byte("up-1"), primary.pkts[0][12:])
	require.Equal(t, []byte("up-2"), primary.pkts[1][12:])
	require.Equal(t, pubSSRC, binary.BigEndian.Uint32(primary.pkts[0][8:12]))
	require.Equal(t, uint8(0x80|quicaudio.DefaultPayloadType), primary.pkts[0][1])
	require.Equal(t, uint8(quicaudio.DefaultPayloadType), primary.pkts[1][1])

	secondary := got[extraTrackID]
	require.Equal(t, quicaudio.StreamPreface{TrackID: extraTrackID, SourceEpoch: extraSourceEpoch, SpeechEpoch: 0}, secondary.preface)
	require.Len(t, secondary.pkts, 1)
	require.Equal(t, []byte("extra-1"), secondary.pkts[0][12:])

	srvWG.Wait()
}

func TestClientStreamDeclinedFallsBackToDatagram(t *testing.T) {
	t.Parallel()

	tlsPair := newLoopbackTLS(t)
	ln := listenLoopbackQUIC(t, tlsPair.server)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		pubSSRC uint32 = 0x22334455
		subSSRC uint32 = 0x66778899
	)

	srvDgramCh := make(chan []byte, 1)

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()

		ctl, err := conn.AcceptStream(ctx)
		require.NoError(t, err)

		env := readServerControl(t, ctl)
		require.Equal(t, "MEDIA_JOIN", env.Type)

		// Omit rtp_mode to decline stream-v1.
		sendServerControl(t, ctl, "MEDIA_JOINED", env.RequestID, quicaudio.Joined{
			SessionID:            "sess-dg",
			MediaSessionID:       "msess-dg",
			Grant:                "grant-dg",
			EndpointGeneration:   "1",
			AttachmentID:         "att-dg",
			AttachmentGeneration: "1",
			Track: &quicaudio.TrackInfo{
				TrackID:     0,
				SourceEpoch: 1,
				SSRC:        pubSSRC,
				PayloadType: quicaudio.DefaultPayloadType,
				Codec:       "opus",
			},
			Flows:              &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:    quicaudio.MaxAudioRTP,
			LivenessIntervalMs: 10000,
		})

		sendServerControl(t, ctl, "TRACK_CONFIG", "", quicaudio.TrackConfig{
			State:       "active",
			TrackID:     7,
			SourceEpoch: 1,
			SSRC:        subSSRC,
			PayloadType: quicaudio.DefaultPayloadType,
			Codec:       "opus",
		})

		// Wait for uplink datagram from client.
		d, err := conn.ReceiveDatagram(ctx)
		require.NoError(t, err)
		flow, pkt, err := quicaudio.ParseFlowDatagram(d)
		require.NoError(t, err)
		require.Equal(t, uint64(quicaudio.FlowRTP), flow)
		srvDgramCh <- pkt

		// Send downlink datagram to client.
		dlPkt := makeRTP(quicaudio.DefaultPayloadType, 10, 4800, subSSRC, []byte("dg-down"))
		require.NoError(t, conn.SendDatagram(quicaudio.AppendFlowDatagram(nil, quicaudio.FlowRTP, dlPkt)))

		<-conn.Context().Done()
	}()

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	client, err := quicaudio.Dial(ctx, quicaudio.Config{
		Addr:      ln.Addr().String(),
		Token:     "tok-dg",
		Room:      "room-dg",
		TLSConfig: tlsPair.client,
		Publish:   true,
		SSRC:      pubSSRC,
		RTPMode:   quicaudio.RTPModeStream,
		OnTrack: func(rt *quicaudio.RemoteTrack) {
			trackCh <- rt
		},
	})
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	require.Equal(t, quicaudio.RTPModeDatagram, client.EffectiveMode())

	rt := <-trackCh
	require.NoError(t, client.WriteOpus([]byte("dg-up"), 960, false))

	upPkt := <-srvDgramCh
	require.Equal(t, []byte("dg-up"), upPkt[12:])

	downPkt, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("dg-down"), downPkt[12:])

	require.NoError(t, client.Close())
	srvWG.Wait()
}

func TestClientMediaCancelAndEpochRotation(t *testing.T) {
	t.Parallel()

	tlsPair := newLoopbackTLS(t)
	ln := listenLoopbackQUIC(t, tlsPair.server)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		trackID     uint32 = 42
		sourceEpoch uint32 = 7
		subSSRC     uint32 = 0xdeadbeef
	)

	epoch0Sent := make(chan struct{})
	srvStop0Ch := make(chan struct{})
	srvStop1Ch := make(chan struct{})

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()

		ctl, err := conn.AcceptStream(ctx)
		require.NoError(t, err)

		env := readServerControl(t, ctl)
		require.Equal(t, "MEDIA_JOIN", env.Type)

		sendServerControl(t, ctl, "MEDIA_JOINED", env.RequestID, quicaudio.Joined{
			SessionID:            "sess-c",
			MediaSessionID:       "msess-c",
			Grant:                "grant-c",
			EndpointGeneration:   "1",
			AttachmentID:         "att-c",
			AttachmentGeneration: "1",
			Flows:                &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:      quicaudio.MaxAudioRTP,
			LivenessIntervalMs:   10000,
			RTPMode:              quicaudio.RTPModeStream,
		})

		sendServerControl(t, ctl, "TRACK_CONFIG", "", quicaudio.TrackConfig{
			State:       "active",
			TrackID:     trackID,
			SourceEpoch: sourceEpoch,
			SSRC:        subSSRC,
			PayloadType: quicaudio.DefaultPayloadType,
			Codec:       "opus",
		})

		// Epoch 0 stream: send 3 packets (client will leave them buffered, then cancel).
		st0 := openDownlinkStream(t, ctx, conn, quicaudio.StreamPreface{
			TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 0,
		})
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("stale-0a")))
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 2, 1920, subSSRC, []byte("stale-0b")))
		writeStreamRTP(t, st0, makeRTP(quicaudio.DefaultPayloadType, 3, 2880, subSSRC, []byte("stale-0c")))
		close(epoch0Sent)

		// Expect client MEDIA_CANCEL for speech_epoch=1 and STOP_SENDING(0x5101) on st0.
		for {
			e := readServerControl(t, ctl)
			if e.Type == quicaudio.TypeMediaCancel {
				var mc quicaudio.MediaCancel
				require.NoError(t, json.Unmarshal(e.Body, &mc))
				require.Equal(t, quicaudio.MediaCancel{
					TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1,
				}, mc)
				break
			}
		}
		waitForStopSending(t, st0, quic.StreamErrorCode(quicaudio.StreamObsolete))
		close(srvStop0Ch)

		// Echo MEDIA_CANCEL(1) and open epoch 1 stream.
		sendServerControl(t, ctl, quicaudio.TypeMediaCancel, "", quicaudio.MediaCancel{
			TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1,
		})
		st1 := openDownlinkStream(t, ctx, conn, quicaudio.StreamPreface{
			TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 1,
		})
		writeStreamRTP(t, st1, makeRTP(quicaudio.DefaultPayloadType, 4, 3840, subSSRC, []byte("fresh-1")))

		// Server-initiated MEDIA_CANCEL(2) while st1 is open.
		sendServerControl(t, ctl, quicaudio.TypeMediaCancel, "", quicaudio.MediaCancel{
			TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 2,
		})
		waitForStopSending(t, st1, quic.StreamErrorCode(quicaudio.StreamObsolete))
		close(srvStop1Ch)

		st2 := openDownlinkStream(t, ctx, conn, quicaudio.StreamPreface{
			TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 2,
		})
		writeStreamRTP(t, st2, makeRTP(quicaudio.DefaultPayloadType, 5, 4800, subSSRC, []byte("fresh-2")))
		require.NoError(t, st2.Close())

		<-conn.Context().Done()
	}()

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	cancelCbCh := make(chan quicaudio.MediaCancel, 2)
	client, err := quicaudio.Dial(ctx, quicaudio.Config{
		Addr:      ln.Addr().String(),
		Token:     "tok-c",
		Room:      "room-c",
		TLSConfig: tlsPair.client,
		OnTrack: func(rt *quicaudio.RemoteTrack) {
			trackCh <- rt
		},
		OnSpeechCancelled: func(tid, srcEpoch, spEpoch uint32) {
			cancelCbCh <- quicaudio.MediaCancel{TrackID: tid, SourceEpoch: srcEpoch, SpeechEpoch: spEpoch}
		},
	})
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	rt := <-trackCh
	<-epoch0Sent

	// Read one epoch 0 packet so we know the epoch 0 stream is active and the other two are queued.
	first, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("stale-0a"), first[12:])

	// Cancel speech from client side: must flush stale-0b/stale-0c and send STOP_SENDING(0x5101).
	require.NoError(t, client.CancelSpeech(ctx, trackID))
	require.Equal(t, uint32(1), rt.SpeechEpoch())
	<-srvStop0Ch

	// Wait for server-initiated cancel to epoch 2 and verify OnSpeechCancelled fired.
	mc := <-cancelCbCh
	require.Equal(t, quicaudio.MediaCancel{TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 2}, mc)
	<-srvStop1Ch

	// Read from track: must never see stale-0b or stale-0c; should see fresh-2 (or fresh-1 if read before server cancel, then fresh-2).
	for {
		pkt, err := rt.ReadRTP(ctx)
		require.NoError(t, err)
		payload := string(pkt[12:])
		require.NotEqual(t, "stale-0b", payload)
		require.NotEqual(t, "stale-0c", payload)
		if payload == "fresh-2" {
			break
		}
	}

	require.NoError(t, client.Close())
	srvWG.Wait()
}

func TestClientReconnectWithGrant(t *testing.T) {
	t.Parallel()

	tlsPair := newLoopbackTLS(t)
	ln := listenLoopbackQUIC(t, tlsPair.server)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		pubSSRC uint32 = 0x33445566
		subSSRC uint32 = 0x778899aa
	)

	dropConn1 := make(chan struct{})
	conn1Dropped := make(chan struct{})
	srvConn2Uplink := make(chan []byte, 1)

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()

		// Connection 1: MEDIA_JOIN -> MEDIA_JOINED, then drop connection once client joined.
		conn1, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		ctl1, err := conn1.AcceptStream(ctx)
		if err != nil {
			return
		}
		env1 := readServerControl(t, ctl1)
		require.Equal(t, "MEDIA_JOIN", env1.Type)

		sendServerControl(t, ctl1, "MEDIA_JOINED", env1.RequestID, quicaudio.Joined{
			SessionID:            "sess-r",
			MediaSessionID:       "msess-r",
			Grant:                "secret-grant-r",
			EndpointGeneration:   "1",
			AttachmentID:         "att-1",
			AttachmentGeneration: "1",
			Track: &quicaudio.TrackInfo{
				TrackID:     0,
				SourceEpoch: 1,
				SSRC:        pubSSRC,
				PayloadType: quicaudio.DefaultPayloadType,
				Codec:       "opus",
			},
			Flows:              &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:    quicaudio.MaxAudioRTP,
			LivenessIntervalMs: 10000,
			RTPMode:            quicaudio.RTPModeStream,
		})

		select {
		case <-dropConn1:
		case <-ctx.Done():
			return
		}
		// Simulate network drop on connection 1.
		_ = conn1.CloseWithError(0, "simulated drop")
		close(conn1Dropped)

		// Connection 2: expect MEDIA_HELLO with grant and attachment_generation "2".
		conn2, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		defer func() { _ = conn2.CloseWithError(0, "done") }()

		ctl2, err := conn2.AcceptStream(ctx)
		require.NoError(t, err)
		env2 := readServerControl(t, ctl2)
		require.Equal(t, "MEDIA_HELLO", env2.Type)

		var hello quicaudio.Hello
		require.NoError(t, json.Unmarshal(env2.Body, &hello))
		require.Equal(t, "msess-r", hello.MediaSessionID)
		require.Equal(t, "secret-grant-r", hello.Grant)
		require.Equal(t, "2", hello.AttachmentGeneration)
		require.Equal(t, "quic", hello.Transport)
		require.Equal(t, quicaudio.RTPModeStream, hello.RTPMode)

		sendServerControl(t, ctl2, "MEDIA_READY", env2.RequestID, quicaudio.Ready{
			AttachmentID:         "att-2",
			AttachmentGeneration: "2",
			SourceEpoch:          1,
			Track: &quicaudio.TrackInfo{
				TrackID:     0,
				SourceEpoch: 1,
				SSRC:        pubSSRC,
				PayloadType: quicaudio.DefaultPayloadType,
				Codec:       "opus",
			},
			Flows:              &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:    quicaudio.MaxAudioRTP,
			LivenessIntervalMs: 10000,
			RTPMode:            quicaudio.RTPModeStream,
		})

		sendServerControl(t, ctl2, "TRACK_CONFIG", "", quicaudio.TrackConfig{
			State:       "active",
			TrackID:     5,
			SourceEpoch: 2,
			SSRC:        subSSRC,
			PayloadType: quicaudio.DefaultPayloadType,
			Codec:       "opus",
		})

		dl := openDownlinkStream(t, ctx, conn2, quicaudio.StreamPreface{
			TrackID: 5, SourceEpoch: 2, SpeechEpoch: 0,
		})
		writeStreamRTP(t, dl, makeRTP(quicaudio.DefaultPayloadType, 1, 960, subSSRC, []byte("after-reconnect-down")))
		require.NoError(t, dl.Close())

		rs, err := conn2.AcceptUniStream(ctx)
		require.NoError(t, err)
		pref, err := quicaudio.ReadStreamPreface(rs)
		require.NoError(t, err)
		require.Equal(t, quicaudio.StreamPreface{TrackID: 0, SourceEpoch: 1, SpeechEpoch: 0}, pref)
		pkt, err := quicaudio.ReadStreamRecord(rs)
		require.NoError(t, err)
		srvConn2Uplink <- pkt

		<-conn2.Context().Done()
	}()

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	client, err := quicaudio.Dial(ctx, quicaudio.Config{
		Addr:      ln.Addr().String(),
		Token:     "tok-r",
		Room:      "room-r",
		TLSConfig: tlsPair.client,
		Publish:   true,
		SSRC:      pubSSRC,
		OnTrack: func(rt *quicaudio.RemoteTrack) {
			trackCh <- rt
		},
	})
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	// Trigger simulated connection drop on conn 1, then reconnect using saved grant.
	close(dropConn1)
	<-conn1Dropped

	require.NoError(t, client.Reconnect(ctx))
	require.Equal(t, quicaudio.RTPModeStream, client.EffectiveMode())

	// Exchange media on the new stream-v1 attachment.
	require.NoError(t, client.WriteOpus([]byte("after-reconnect-up"), 960, true))
	upPkt := <-srvConn2Uplink
	require.Equal(t, []byte("after-reconnect-up"), upPkt[12:])

	rt := <-trackCh
	downPkt, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("after-reconnect-down"), downPkt[12:])

	require.NoError(t, client.Close())
	srvWG.Wait()
}

func TestClientRejectsBadPrefaceAndOversizeRecord(t *testing.T) {
	t.Parallel()

	tlsPair := newLoopbackTLS(t)
	ln := listenLoopbackQUIC(t, tlsPair.server)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		trackID     uint32 = 11
		sourceEpoch uint32 = 2
		subSSRC     uint32 = 0xcafebabe
	)

	srvDone := make(chan struct{})

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		conn, err := ln.Accept(ctx)
		require.NoError(t, err)
		defer func() { _ = conn.CloseWithError(0, "done") }()

		ctl, err := conn.AcceptStream(ctx)
		require.NoError(t, err)

		env := readServerControl(t, ctl)
		require.Equal(t, "MEDIA_JOIN", env.Type)

		sendServerControl(t, ctl, "MEDIA_JOINED", env.RequestID, quicaudio.Joined{
			SessionID:            "sess-bad",
			MediaSessionID:       "msess-bad",
			Grant:                "grant-bad",
			EndpointGeneration:   "1",
			AttachmentID:         "att-bad",
			AttachmentGeneration: "1",
			Flows:                &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:      quicaudio.MaxAudioRTP,
			LivenessIntervalMs:   10000,
			RTPMode:              quicaudio.RTPModeStream,
		})

		sendServerControl(t, ctl, "TRACK_CONFIG", "", quicaudio.TrackConfig{
			State:       "active",
			TrackID:     trackID,
			SourceEpoch: sourceEpoch,
			SSRC:        subSSRC,
			PayloadType: quicaudio.DefaultPayloadType,
			Codec:       "opus",
		})

		// Case 1: Bad magic in preface -> STOP_SENDING(0x5103).
		badPref, err := conn.OpenUniStreamSync(ctx)
		require.NoError(t, err)
		_, err = badPref.Write([]byte("BAD!000000000000"))
		require.NoError(t, err)
		waitForStopSending(t, badPref, quic.StreamErrorCode(quicaudio.StreamInvalid))

		// Case 2: Valid preface, oversize RFC 4571 record length (1101 > MaxAudioRTP) -> STOP_SENDING(0x5103).
		overSt := openDownlinkStream(t, ctx, conn, quicaudio.StreamPreface{
			TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 0,
		})
		var lenBuf [2]byte
		binary.BigEndian.PutUint16(lenBuf[:], quicaudio.MaxAudioRTP+1)
		_, err = overSt.Write(lenBuf[:])
		require.NoError(t, err)
		waitForStopSending(t, overSt, quic.StreamErrorCode(quicaudio.StreamInvalid))

		// Case 3: Valid preface, undersize non-zero RFC 4571 record length (12 < MinAudioRTP) -> STOP_SENDING(0x5103).
		underSt := openDownlinkStream(t, ctx, conn, quicaudio.StreamPreface{
			TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: 0,
		})
		binary.BigEndian.PutUint16(lenBuf[:], quicaudio.MinAudioRTP-1)
		_, err = underSt.Write(lenBuf[:])
		require.NoError(t, err)
		waitForStopSending(t, underSt, quic.StreamErrorCode(quicaudio.StreamInvalid))

		close(srvDone)
		<-conn.Context().Done()
	}()

	client, err := quicaudio.Dial(ctx, quicaudio.Config{
		Addr:      ln.Addr().String(),
		Token:     "tok-bad",
		Room:      "room-bad",
		TLSConfig: tlsPair.client,
	})
	require.NoError(t, err)

	<-srvDone
	require.NoError(t, client.Close())
	srvWG.Wait()
}

func TestClientConcurrentWriteRTPAndClose(t *testing.T) {
	t.Parallel()

	tlsPair := newLoopbackTLS(t)
	ln := listenLoopbackQUIC(t, tlsPair.server)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const pubSSRC uint32 = 0x44556677

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()

		ctl, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		env := readServerControl(t, ctl)
		require.Equal(t, "MEDIA_JOIN", env.Type)
		sendServerControl(t, ctl, "MEDIA_JOINED", env.RequestID, quicaudio.Joined{
			SessionID:            "sess-race",
			MediaSessionID:       "msess-race",
			Grant:                "grant-race",
			EndpointGeneration:   "1",
			AttachmentID:         "att-race",
			AttachmentGeneration: "1",
			Track: &quicaudio.TrackInfo{
				TrackID:     0,
				SourceEpoch: 1,
				SSRC:        pubSSRC,
				PayloadType: quicaudio.DefaultPayloadType,
				Codec:       "opus",
			},
			Flows:              &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:    quicaudio.MaxAudioRTP,
			LivenessIntervalMs: 10000,
			RTPMode:            quicaudio.RTPModeStream,
		})

		// Drain any incoming uni stream until connection closes.
		go func() {
			for {
				rs, err := conn.AcceptUniStream(conn.Context())
				if err != nil {
					return
				}
				go func(rs *quic.ReceiveStream) {
					_, _ = io.Copy(io.Discard, rs)
				}(rs)
			}
		}()

		<-conn.Context().Done()
	}()

	client, err := quicaudio.Dial(ctx, quicaudio.Config{
		Addr:      ln.Addr().String(),
		Token:     "tok-race",
		Room:      "room-race",
		TLSConfig: tlsPair.client,
		Publish:   true,
		SSRC:      pubSSRC,
	})
	require.NoError(t, err)

	pkt := makeRTP(quicaudio.DefaultPayloadType, 1, 960, pubSSRC, []byte("race-payload"))
	started := make(chan struct{}, 4)
	var writers sync.WaitGroup
	for range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			started <- struct{}{}
			for i := 0; i < 200; i++ {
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

	select {
	case <-client.Done():
	case <-time.After(time.Second):
		t.Fatal("Client.Done() was not closed after Close()")
	}

	srvWG.Wait()
}

func TestClientHybridMode(t *testing.T) {
	t.Parallel()

	tlsPair := newLoopbackTLS(t)
	ln := listenLoopbackQUIC(t, tlsPair.server)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		pubTrackID     uint32 = 0
		pubSourceEpoch uint32 = 4
		pubSSRC        uint32 = 0x10203040
		subTrackID     uint32 = 19
		subSSRC        uint32 = 0x50607080
	)

	srvUpCh := make(chan []byte, 1)

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseWithError(0, "done") }()

		ctl, err := conn.AcceptStream(ctx)
		require.NoError(t, err)

		env := readServerControl(t, ctl)
		require.Equal(t, "MEDIA_JOIN", env.Type)
		var join quicaudio.Join
		require.NoError(t, json.Unmarshal(env.Body, &join))
		require.Equal(t, "", join.RTPMode)
		require.Equal(t, quicaudio.RTPModeStream, join.UplinkRTPMode)
		require.Equal(t, quicaudio.RTPModeDatagram, join.DownlinkRTPMode)

		sendServerControl(t, ctl, "MEDIA_JOINED", env.RequestID, quicaudio.Joined{
			SessionID:            "sess-hyb",
			MediaSessionID:       "msess-hyb",
			Grant:                "grant-hyb",
			EndpointGeneration:   "1",
			AttachmentID:         "att-hyb",
			AttachmentGeneration: "1",
			Track: &quicaudio.TrackInfo{
				TrackID:     pubTrackID,
				SourceEpoch: pubSourceEpoch,
				SSRC:        pubSSRC,
				PayloadType: quicaudio.DefaultPayloadType,
				Codec:       "opus",
			},
			Flows:              &quicaudio.Flows{RTP: quicaudio.FlowRTP, RTCP: quicaudio.FlowRTCP},
			MaxAudioMessage:    quicaudio.MaxAudioRTP,
			LivenessIntervalMs: 10000,
			UplinkRTPMode:      quicaudio.RTPModeStream,
			DownlinkRTPMode:    quicaudio.RTPModeDatagram,
		})

		sendServerControl(t, ctl, "TRACK_CONFIG", "", quicaudio.TrackConfig{
			State:       "active",
			TrackID:     subTrackID,
			SourceEpoch: 1,
			SSRC:        subSSRC,
			PayloadType: quicaudio.DefaultPayloadType,
			Codec:       "opus",
		})

		// Receive uplink RTP over reliable uni stream with QAS1 preface.
		rs, err := conn.AcceptUniStream(ctx)
		require.NoError(t, err)
		pref, err := quicaudio.ReadStreamPreface(rs)
		require.NoError(t, err)
		require.Equal(t, quicaudio.StreamPreface{
			TrackID:     pubTrackID,
			SourceEpoch: pubSourceEpoch,
			SpeechEpoch: 0,
		}, pref)
		upPkt, err := quicaudio.ReadStreamRecord(rs)
		require.NoError(t, err)
		srvUpCh <- upPkt

		// Send downlink RTP over QUIC datagram.
		dlPkt := makeRTP(quicaudio.DefaultPayloadType, 7, 6720, subSSRC, []byte("hybrid-down-dg"))
		require.NoError(t, conn.SendDatagram(quicaudio.AppendFlowDatagram(nil, quicaudio.FlowRTP, dlPkt)))

		<-conn.Context().Done()
	}()

	trackCh := make(chan *quicaudio.RemoteTrack, 1)
	client, err := quicaudio.Dial(ctx, quicaudio.Config{
		Addr:            ln.Addr().String(),
		Token:           "tok-hyb",
		Room:            "room-hyb",
		TLSConfig:       tlsPair.client,
		Publish:         true,
		SSRC:            pubSSRC,
		UplinkRTPMode:   quicaudio.RTPModeStream,
		DownlinkRTPMode: quicaudio.RTPModeDatagram,
		OnTrack: func(rt *quicaudio.RemoteTrack) {
			trackCh <- rt
		},
	})
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	require.Equal(t, "hybrid", client.EffectiveMode())
	require.Equal(t, quicaudio.RTPModeStream, client.EffectiveUplinkMode())
	require.Equal(t, quicaudio.RTPModeDatagram, client.EffectiveDownlinkMode())

	rt := <-trackCh
	require.Error(t, client.CancelSpeech(ctx, subTrackID))

	require.NoError(t, client.WriteOpus([]byte("hybrid-up-stream"), 960, true))
	upPkt := <-srvUpCh
	require.Equal(t, []byte("hybrid-up-stream"), upPkt[12:])

	downPkt, err := rt.ReadRTP(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("hybrid-down-dg"), downPkt[12:])

	require.NoError(t, client.Close())
	srvWG.Wait()
}
