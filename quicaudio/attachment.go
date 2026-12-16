package quicaudio

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
)

type attachment struct {
	gen              uint64
	conn             *quic.Conn
	ctl              *quic.Stream
	uplinkMode       string
	downlinkMode     string
	flowRTP          uint64
	flowRTCP         uint64
	maxAudioRTP      int
	livenessInterval time.Duration

	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	doneOnce sync.Once
	doneCh   chan struct{}
	failOnce sync.Once

	ctlMu      sync.Mutex
	pubMu      sync.Mutex
	pubStreams map[StreamPreface]*quic.SendStream

	streamMu sync.Mutex
	inUni    map[StreamPreface]*quic.ReceiveStream
	parked   map[StreamPreface]*quic.ReceiveStream
	ctrlWake chan struct{}
	closed   atomic.Bool
}

func buildAttachment(gen uint64, conn *quic.Conn, ctl *quic.Stream, reqUp, reqDown, repMode, repUp, repDown string, flows *Flows, maxAudioMsg, livenessMs uint32) (*attachment, error) {
	effUp, effDown, err := negotiateDirections(reqUp, reqDown, repMode, repUp, repDown)
	if err != nil {
		_ = conn.CloseWithError(1, "invalid rtp_mode")
		return nil, err
	}
	flowRTP, flowRTCP, maxAudio, err := validateAttachmentParams(flows, maxAudioMsg)
	if err != nil {
		_ = conn.CloseWithError(1, "invalid attachment params")
		return nil, err
	}
	ctx, cancel := context.WithCancel(conn.Context())
	pingEvery := defaultPingInterval
	if livenessMs > 0 {
		pingEvery = min(max(time.Duration(livenessMs)*time.Millisecond/2, time.Second), 10*time.Second)
	}
	return &attachment{
		gen:              gen,
		conn:             conn,
		ctl:              ctl,
		uplinkMode:       effUp,
		downlinkMode:     effDown,
		flowRTP:          flowRTP,
		flowRTCP:         flowRTCP,
		maxAudioRTP:      maxAudio,
		livenessInterval: pingEvery,
		ctx:              ctx,
		cancel:           cancel,
		doneCh:           make(chan struct{}),
		pubStreams:       make(map[StreamPreface]*quic.SendStream),
		inUni:            make(map[StreamPreface]*quic.ReceiveStream),
		parked:           make(map[StreamPreface]*quic.ReceiveStream),
		ctrlWake:         make(chan struct{}),
	}, nil
}

func (a *attachment) sendControl(typ, reqID string, body any) error {
	a.ctlMu.Lock()
	defer a.ctlMu.Unlock()
	return writeControl(a.ctl, typ, reqID, body)
}

func (a *attachment) wakeParked() {
	a.streamMu.Lock()
	close(a.ctrlWake)
	a.ctrlWake = make(chan struct{})
	a.streamMu.Unlock()
}

func (a *attachment) cancelStreamsForTrack(trackID, sourceEpoch, belowSpeechEpoch uint32, code quic.StreamErrorCode, allSpeechEpochs bool) {
	a.streamMu.Lock()
	var toCancel []*quic.ReceiveStream
	for p, rs := range a.inUni {
		if p.TrackID == trackID && p.SourceEpoch == sourceEpoch && (allSpeechEpochs || p.SpeechEpoch < belowSpeechEpoch) {
			delete(a.inUni, p)
			toCancel = append(toCancel, rs)
		}
	}
	a.streamMu.Unlock()
	for _, rs := range toCancel {
		rs.CancelRead(code)
	}
}

func (a *attachment) writeRTP(p StreamPreface, pkt []byte) error {
	if len(pkt) < MinAudioRTP || len(pkt) > a.maxAudioRTP {
		return fmt.Errorf("quicaudio: RTP packet length %d out of range [%d, %d]", len(pkt), MinAudioRTP, a.maxAudioRTP)
	}
	if a.closed.Load() {
		return errors.New("quicaudio: attachment closed")
	}
	if a.uplinkMode == RTPModeDatagram {
		dgram, err := AppendFlowDatagram(make([]byte, 0, len(pkt)+8), a.flowRTP, pkt)
		if err != nil {
			return err
		}
		return a.conn.SendDatagram(dgram)
	}
	return a.writeStreamRTP(p, pkt)
}

func (a *attachment) writeStreamRTP(p StreamPreface, pkt []byte) error {
	frame, err := AppendRFC4571(make([]byte, 0, len(pkt)+2), pkt)
	if err != nil {
		return err
	}

	a.pubMu.Lock()
	defer a.pubMu.Unlock()

	if a.closed.Load() {
		return errors.New("quicaudio: attachment closed")
	}
	st := a.pubStreams[p]
	if st == nil {
		openCtx, cancel := context.WithTimeout(a.ctx, streamProgressTimeout)
		st, err = a.conn.OpenUniStreamSync(openCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("quicaudio: open publish stream: %w", err)
		}
		_ = st.SetWriteDeadline(time.Now().Add(streamProgressTimeout))
		if err := writeFull(st, AppendStreamPreface(make([]byte, 0, StreamPrefaceLen), p)); err != nil {
			st.CancelWrite(quic.StreamErrorCode(StreamOverload))
			return fmt.Errorf("quicaudio: write publish preface: %w", err)
		}
		a.pubStreams[p] = st
	}

	_ = st.SetWriteDeadline(time.Now().Add(streamProgressTimeout))
	if err := writeFull(st, frame); err != nil {
		st.CancelWrite(quic.StreamErrorCode(StreamOverload))
		delete(a.pubStreams, p)
		return fmt.Errorf("quicaudio: write RTP record: %w", err)
	}
	return nil
}

func (a *attachment) closePubStream(p StreamPreface) {
	a.pubMu.Lock()
	st, ok := a.pubStreams[p]
	delete(a.pubStreams, p)
	a.pubMu.Unlock()
	if ok && st != nil {
		_ = st.Close()
	}
}

func (a *attachment) closeAllPubStreams() {
	a.pubMu.Lock()
	pubStreams := a.pubStreams
	a.pubStreams = make(map[StreamPreface]*quic.SendStream)
	a.pubMu.Unlock()
	for _, st := range pubStreams {
		_ = st.Close()
	}
}

func (a *attachment) stopTransport(reason string) {
	a.closed.Store(true)
	a.closeAllPubStreams()
	a.cancel()

	a.streamMu.Lock()
	inUni, parked := a.inUni, a.parked
	a.inUni = make(map[StreamPreface]*quic.ReceiveStream)
	a.parked = make(map[StreamPreface]*quic.ReceiveStream)
	close(a.ctrlWake)
	a.ctrlWake = make(chan struct{})
	a.streamMu.Unlock()

	for _, rs := range inUni {
		rs.CancelRead(quic.StreamErrorCode(StreamRetired))
	}
	for _, rs := range parked {
		rs.CancelRead(quic.StreamErrorCode(StreamRetired))
	}
	_ = a.conn.CloseWithError(0, reason)
	a.doneOnce.Do(func() { close(a.doneCh) })
}

func (a *attachment) shutdown(sendClose bool, reason string) {
	a.closed.Store(true)
	a.closeAllPubStreams()
	if sendClose {
		_ = a.sendControl("CLOSE", "", Close{Reason: reason})
		a.ctlMu.Lock()
		_ = a.ctl.Close()
		a.ctlMu.Unlock()
		select {
		case <-a.conn.Context().Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	a.stopTransport(reason)
	a.wg.Wait()
}

func doHandshake(ctx context.Context, addr string, tlsCfg *tls.Config, reqType string, reqBody any, expectType string, out any) (*quic.Conn, *quic.Stream, error) {
	conn, err := quic.DialAddr(ctx, addr, tlsCfg, &quic.Config{
		EnableDatagrams:                true,
		MaxIncomingUniStreams:          128,
		InitialStreamReceiveWindow:     128 * 1024,
		MaxStreamReceiveWindow:         512 * 1024,
		InitialConnectionReceiveWindow: 1024 * 1024,
		MaxConnectionReceiveWindow:     4 * 1024 * 1024,
		MaxIdleTimeout:                 15 * time.Second,
		KeepAlivePeriod:                5 * time.Second,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("quicaudio: dial QUIC %s: %w", addr, err)
	}
	ctl, err := conn.OpenStreamSync(ctx)
	if err != nil {
		_ = conn.CloseWithError(1, "control stream open failed")
		return nil, nil, fmt.Errorf("quicaudio: open control stream: %w", err)
	}
	if err := writeControl(ctl, reqType, randomHex(8), reqBody); err != nil {
		_ = conn.CloseWithError(1, "handshake write failed")
		return nil, nil, fmt.Errorf("quicaudio: send %s: %w", reqType, err)
	}
	env, err := readControlWithContext(ctx, ctl)
	if err != nil {
		_ = conn.CloseWithError(1, "handshake read failed")
		return nil, nil, fmt.Errorf("quicaudio: read %s: %w", expectType, err)
	}
	if env.Type == "ERROR" {
		var se Error
		_ = json.Unmarshal(env.Body, &se)
		_ = conn.CloseWithError(1, "handshake rejected")
		return nil, nil, &ServerError{Code: se.Code, Message: se.Message, Retryable: se.Retryable}
	}
	if env.Type != expectType {
		_ = conn.CloseWithError(1, "unexpected handshake reply")
		return nil, nil, fmt.Errorf("quicaudio: expected %s, got %q", expectType, env.Type)
	}
	if err := json.Unmarshal(env.Body, out); err != nil {
		_ = conn.CloseWithError(1, "malformed handshake reply")
		return nil, nil, fmt.Errorf("quicaudio: decode %s: %w", expectType, err)
	}
	return conn, ctl, nil
}

func wireModeFields(reqUp, reqDown string) (rtpMode, up, down string) {
	if reqUp == reqDown {
		return reqUp, "", ""
	}
	return "", reqUp, reqDown
}

func cloneTLSConfig(in *tls.Config) *tls.Config {
	out := &tls.Config{}
	if in != nil {
		out = in.Clone()
	}
	if out.MinVersion == 0 {
		out.MinVersion = tls.VersionTLS13
	}
	out.NextProtos = []string{ALPN}
	return out
}

func resolveE2EEProfiles(cfg Config) []string {
	out := make([]string, 0, len(cfg.E2EEProfiles)+1)
	for _, p := range cfg.E2EEProfiles {
		if p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	if cfg.AllowPlaintextDev {
		log.Printf("quicaudio: WARNING: AllowPlaintextDev enabled (%s); do not use in production", PlainDevProfile)
		if !slices.Contains(out, PlainDevProfile) {
			out = append(out, PlainDevProfile)
		}
	}
	return out
}

func clientCapabilities(e2ee []string) Capabilities {
	if e2ee == nil {
		e2ee = []string{}
	}
	return Capabilities{Codecs: []string{"opus"}, DredProfiles: []string{}, E2EEProfiles: e2ee}
}

func validateAttachmentParams(flows *Flows, maxAudioMsg uint32) (uint64, uint64, int, error) {
	flowRTP, flowRTCP := uint64(FlowRTP), uint64(FlowRTCP)
	if flows != nil {
		if flows.RTP > MaxQUICVarint || flows.RTCP > MaxQUICVarint {
			return 0, 0, 0, ErrInvalidFlow
		}
		if flows.RTP == flows.RTCP {
			return 0, 0, 0, fmt.Errorf("quicaudio: RTP and RTCP flow IDs must be distinct (%d)", flows.RTP)
		}
		flowRTP, flowRTCP = flows.RTP, flows.RTCP
	}
	maxAudio := MaxAudioRTP
	if maxAudioMsg != 0 {
		if maxAudioMsg < MinAudioRTP || maxAudioMsg > MaxAudioRTP {
			return 0, 0, 0, fmt.Errorf("quicaudio: max_audio_message %d out of range [%d, %d]", maxAudioMsg, MinAudioRTP, MaxAudioRTP)
		}
		maxAudio = int(maxAudioMsg)
	}
	return flowRTP, flowRTCP, maxAudio, nil
}

func resolveRequestedModes(cfg Config) (string, string, error) {
	base := cfg.RTPMode
	if base == "" {
		base = RTPModeStream
	}
	up, down := cfg.UplinkRTPMode, cfg.DownlinkRTPMode
	if up == "" {
		up = base
	}
	if down == "" {
		down = base
	}
	for _, m := range []string{base, up, down} {
		if m != RTPModeStream && m != RTPModeDatagram {
			return "", "", fmt.Errorf("quicaudio: unsupported RTP mode %q", m)
		}
	}
	return up, down, nil
}

func negotiateDirections(reqUp, reqDown, repMode, repUp, repDown string) (string, string, error) {
	for _, m := range []string{repMode, repUp, repDown} {
		if m != "" && m != RTPModeStream && m != RTPModeDatagram {
			return "", "", fmt.Errorf("quicaudio: unknown rtp_mode %q", m)
		}
	}
	if repUp == "" {
		repUp = repMode
	}
	if repDown == "" {
		repDown = repMode
	}
	effUp, err := negotiateMode(reqUp, repUp)
	if err != nil {
		return "", "", err
	}
	effDown, err := negotiateMode(reqDown, repDown)
	if err != nil {
		return "", "", err
	}
	return effUp, effDown, nil
}

func negotiateMode(requested, replied string) (string, error) {
	switch replied {
	case "", RTPModeDatagram:
		return RTPModeDatagram, nil
	case RTPModeStream:
		if requested != RTPModeStream {
			return "", fmt.Errorf("quicaudio: unsolicited rtp_mode %q", replied)
		}
		return RTPModeStream, nil
	default:
		return "", fmt.Errorf("quicaudio: unknown rtp_mode %q", replied)
	}
}

func writeControl(ctl *quic.Stream, typ, reqID string, body any) error {
	js, err := MarshalControl(typ, reqID, body)
	if err != nil {
		return err
	}
	rec, err := AppendControlRecord(nil, js)
	if err != nil {
		return err
	}
	_ = ctl.SetWriteDeadline(time.Now().Add(controlWriteTimeout))
	return writeFull(ctl, rec)
}

func readControlWithContext(ctx context.Context, ctl *quic.Stream) (Envelope, error) {
	dl, ok := ctx.Deadline()
	if !ok {
		dl = time.Now().Add(defaultHandshakeWait)
	}
	_ = ctl.SetReadDeadline(dl)
	stop := context.AfterFunc(ctx, func() { _ = ctl.SetReadDeadline(time.Now()) })
	raw, err := ReadControlRecord(ctl)
	// Once cancellation has started, its deadline could land on the live reader.
	if !stop() {
		return Envelope{}, ctx.Err()
	}
	_ = ctl.SetReadDeadline(time.Time{})
	if err != nil {
		if ctx.Err() != nil {
			return Envelope{}, ctx.Err()
		}
		return Envelope{}, err
	}
	return ParseControl(raw)
}

func writeFull(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func cloneTrackInfo(in *TrackInfo) *TrackInfo {
	if in == nil {
		return nil
	}
	cp := *in
	if in.DredProfile != nil {
		s := *in.DredProfile
		cp.DredProfile = &s
	}
	return &cp
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func randomNonZeroUint32() uint32 {
	var b [4]byte
	for {
		_, _ = rand.Read(b[:])
		if v := binary.BigEndian.Uint32(b[:]); v != 0 {
			return v
		}
	}
}
