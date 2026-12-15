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
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
)

const (
	maxConfigTracks       = 64
	maxTrackQueuePackets  = 64
	streamPrefaceTimeout  = time.Second
	streamProgressTimeout = time.Second
	defaultHandshakeWait  = 10 * time.Second
	defaultPingInterval   = 5 * time.Second
	controlWriteTimeout   = 2 * time.Second
)

// Config configures a QuicAudio client connection.
type Config struct {
	// Addr is the host:port of the QuicAudio QUIC server.
	Addr string
	// Token is the authentication bearer token sent in MEDIA_JOIN.
	Token string
	// Room is the room/call identifier sent in MEDIA_JOIN.
	Room string
	// TLSConfig configures TLS verification (RootCAs, ServerName, etc.).
	// If nil, system roots and TLS 1.3 are used; InsecureSkipVerify is never defaulted.
	TLSConfig *tls.Config
	// Publish enables audio publication on this client.
	Publish bool
	// SSRC is the proposed publication SSRC. If Publish is true and SSRC is 0,
	// a random non-zero SSRC is generated automatically.
	SSRC uint32
	// RTPMode requests the RTP framing mode: RTPModeStream ("stream-v1", default)
	// or RTPModeDatagram ("datagram-v1"). Used as fallback when UplinkRTPMode or
	// DownlinkRTPMode is empty.
	RTPMode string
	// UplinkRTPMode optionally overrides the RTP framing mode for client->server
	// publication. When empty, falls back to RTPMode.
	UplinkRTPMode string
	// DownlinkRTPMode optionally overrides the RTP framing mode for server->client
	// subscription. When empty, falls back to RTPMode.
	DownlinkRTPMode string

	// OnTrack is called when a remote audio track becomes active.
	OnTrack func(*RemoteTrack)
	// OnTrackRemoved is called when a remote audio track is removed.
	OnTrackRemoved func(trackID uint32)
	// OnSpeechCancelled is called when the server advances a remote track's speech epoch.
	OnSpeechCancelled func(trackID, sourceEpoch, speechEpoch uint32)
}

// ServerError represents a control-plane ERROR message returned by the server.
type ServerError struct {
	Code      string
	Message   string
	Retryable bool
}

func (e *ServerError) Error() string {
	return fmt.Sprintf("quicaudio server error %s: %s", e.Code, e.Message)
}

// RemoteTrack receives ordered RTP packets for a single subscribed audio track.
type RemoteTrack struct {
	mu          sync.Mutex
	cfg         TrackConfig
	speechEpoch uint32
	queue       [][]byte
	notify      chan struct{}
	space       chan struct{}
	epochCh     chan struct{}
	closedCh    chan struct{}
	closed      bool
}

func newRemoteTrack(cfg TrackConfig) *RemoteTrack {
	return &RemoteTrack{
		cfg:      cfg,
		notify:   make(chan struct{}, 1),
		space:    make(chan struct{}, 1),
		epochCh:  make(chan struct{}),
		closedCh: make(chan struct{}),
	}
}

// TrackConfig returns the current configuration of the remote track.
func (t *RemoteTrack) TrackConfig() TrackConfig {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cfg
}

// SpeechEpoch returns the current active speech epoch of the remote track.
func (t *RemoteTrack) SpeechEpoch() uint32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.speechEpoch
}

func (t *RemoteTrack) state() (TrackConfig, uint32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cfg, t.speechEpoch
}

// ReadRTP blocks until the next RTP packet is available for this track,
// the context is cancelled, or the track is closed (returning io.EOF).
func (t *RemoteTrack) ReadRTP(ctx context.Context) ([]byte, error) {
	for {
		t.mu.Lock()
		if len(t.queue) > 0 {
			pkt := t.queue[0]
			t.queue[0] = nil
			t.queue = t.queue[1:]
			if len(t.queue) == 0 {
				t.queue = t.queue[:0]
			}
			t.mu.Unlock()
			select {
			case t.space <- struct{}{}:
			default:
			}
			return pkt, nil
		}
		if t.closed {
			t.mu.Unlock()
			return nil, io.EOF
		}
		t.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.notify:
		case <-t.closedCh:
		}
	}
}

// pushStream delivers an RTP packet from a reliable uni stream, backpressuring if the
// bounded queue is full and aborting immediately if the track's epoch advances or closes.
func (t *RemoteTrack) pushStream(ctx context.Context, sourceEpoch, speechEpoch uint32, pkt []byte) bool {
	for {
		t.mu.Lock()
		if t.closed || t.cfg.SourceEpoch != sourceEpoch || t.speechEpoch != speechEpoch {
			t.mu.Unlock()
			return false
		}
		if len(t.queue) < maxTrackQueuePackets {
			t.queue = append(t.queue, pkt)
			t.mu.Unlock()
			select {
			case t.notify <- struct{}{}:
			default:
			}
			return true
		}
		epochCh := t.epochCh
		t.mu.Unlock()

		select {
		case <-t.space:
		case <-epochCh:
			return false
		case <-t.closedCh:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// pushDatagram delivers an RTP packet from a QUIC datagram without blocking; if the
// bounded queue is full, the oldest packet is dropped.
func (t *RemoteTrack) pushDatagram(pkt []byte) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	if len(t.queue) >= maxTrackQueuePackets {
		t.queue[0] = nil
		t.queue = t.queue[1:]
	}
	t.queue = append(t.queue, pkt)
	t.mu.Unlock()
	select {
	case t.notify <- struct{}{}:
	default:
	}
}

func (t *RemoteTrack) updateConfig(cfg TrackConfig) {
	t.mu.Lock()
	t.cfg = cfg
	t.speechEpoch = 0
	clear(t.queue)
	t.queue = t.queue[:0]
	close(t.epochCh)
	t.epochCh = make(chan struct{})
	t.mu.Unlock()
}

func (t *RemoteTrack) resetForReconnect() {
	t.mu.Lock()
	t.speechEpoch = 0
	clear(t.queue)
	t.queue = t.queue[:0]
	close(t.epochCh)
	t.epochCh = make(chan struct{})
	t.mu.Unlock()
}

func (t *RemoteTrack) advanceSpeechEpoch(newEpoch uint32) bool {
	t.mu.Lock()
	if newEpoch <= t.speechEpoch {
		t.mu.Unlock()
		return false
	}
	t.speechEpoch = newEpoch
	clear(t.queue)
	t.queue = t.queue[:0]
	close(t.epochCh)
	t.epochCh = make(chan struct{})
	t.mu.Unlock()
	return true
}

func (t *RemoteTrack) bumpSpeechEpoch() (sourceEpoch, nextEpoch uint32, ok bool) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return 0, 0, false
	}
	t.speechEpoch++
	sourceEpoch = t.cfg.SourceEpoch
	nextEpoch = t.speechEpoch
	clear(t.queue)
	t.queue = t.queue[:0]
	close(t.epochCh)
	t.epochCh = make(chan struct{})
	t.mu.Unlock()
	return sourceEpoch, nextEpoch, true
}

func (t *RemoteTrack) close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	clear(t.queue)
	t.queue = nil
	close(t.closedCh)
	close(t.epochCh)
	t.mu.Unlock()
}

type attachment struct {
	conn         *quic.Conn
	ctl          *quic.Stream
	uplinkMode   string
	downlinkMode string

	flowRTP  uint64
	flowRTCP uint64

	livenessInterval time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	ctlMu sync.Mutex

	pubMu      sync.Mutex
	pubStreams map[StreamPreface]*quic.SendStream

	streamMu sync.Mutex
	inUni    map[StreamPreface]*quic.ReceiveStream
	parked   map[StreamPreface]*quic.ReceiveStream
	ctrlWake chan struct{}
	closed   atomic.Bool
}

func newAttachment(conn *quic.Conn, ctl *quic.Stream, uplinkMode, downlinkMode string, flows *Flows, livenessMs uint32) *attachment {
	ctx, cancel := context.WithCancel(conn.Context())
	flowRTP := uint64(FlowRTP)
	flowRTCP := uint64(FlowRTCP)
	if flows != nil {
		flowRTP = flows.RTP
		flowRTCP = flows.RTCP
	}
	pingEvery := defaultPingInterval
	if livenessMs > 0 {
		pingEvery = time.Duration(livenessMs) * time.Millisecond / 2
		if pingEvery < time.Second {
			pingEvery = time.Second
		}
		if pingEvery > 10*time.Second {
			pingEvery = 10 * time.Second
		}
	}
	return &attachment{
		conn:             conn,
		ctl:              ctl,
		uplinkMode:       uplinkMode,
		downlinkMode:     downlinkMode,
		flowRTP:          flowRTP,
		flowRTCP:         flowRTCP,
		livenessInterval: pingEvery,
		ctx:              ctx,
		cancel:           cancel,
		pubStreams:       make(map[StreamPreface]*quic.SendStream),
		inUni:            make(map[StreamPreface]*quic.ReceiveStream),
		parked:           make(map[StreamPreface]*quic.ReceiveStream),
		ctrlWake:         make(chan struct{}),
	}
}

func (a *attachment) sendControl(typ, reqID string, body any) error {
	js, err := MarshalControl(typ, reqID, body)
	if err != nil {
		return err
	}
	rec, err := AppendControlRecord(nil, js)
	if err != nil {
		return err
	}
	a.ctlMu.Lock()
	defer a.ctlMu.Unlock()
	_ = a.ctl.SetWriteDeadline(time.Now().Add(controlWriteTimeout))
	_, err = a.ctl.Write(rec)
	return err
}

func (a *attachment) wakeParked() {
	a.streamMu.Lock()
	close(a.ctrlWake)
	a.ctrlWake = make(chan struct{})
	a.streamMu.Unlock()
}

func (a *attachment) cancelStreamsForTrack(trackID, sourceEpoch uint32, belowSpeechEpoch uint32, code quic.StreamErrorCode, matchAllEpochs bool) {
	a.streamMu.Lock()
	var toCancel []*quic.ReceiveStream
	for p, rs := range a.inUni {
		if p.TrackID != trackID {
			continue
		}
		if matchAllEpochs || (p.SourceEpoch == sourceEpoch && p.SpeechEpoch < belowSpeechEpoch) {
			delete(a.inUni, p)
			toCancel = append(toCancel, rs)
		}
	}
	a.streamMu.Unlock()
	for _, rs := range toCancel {
		rs.CancelRead(code)
	}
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
		var err error
		st, err = a.conn.OpenUniStreamSync(openCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("quicaudio: open publish stream: %w", err)
		}
		preface := AppendStreamPreface(make([]byte, 0, StreamPrefaceLen), p)
		_ = st.SetWriteDeadline(time.Now().Add(streamProgressTimeout))
		if err := writeFull(st, preface); err != nil {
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
	if ok {
		delete(a.pubStreams, p)
	}
	a.pubMu.Unlock()
	if ok && st != nil {
		_ = st.Close()
	}
}

func (a *attachment) shutdown(sendClose bool, reason string) {
	a.closed.Store(true)

	a.pubMu.Lock()
	pubStreams := a.pubStreams
	a.pubStreams = make(map[StreamPreface]*quic.SendStream)
	a.pubMu.Unlock()
	for _, st := range pubStreams {
		_ = st.Close()
	}

	if sendClose {
		_ = a.sendControl("CLOSE", "", Close{Reason: reason})
		a.ctlMu.Lock()
		_ = a.ctl.Close()
		a.ctlMu.Unlock()
		// Give the peer a brief chance to receive queued stream FINs and CLOSE
		// before CONNECTION_CLOSE tears down the QUIC transport.
		select {
		case <-a.conn.Context().Done():
		case <-time.After(100 * time.Millisecond):
		}
	}

	a.cancel()

	a.streamMu.Lock()
	inUni := a.inUni
	parked := a.parked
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
	a.wg.Wait()
}

// LocalTrack publishes ordered RTP packets for a single local audio track over a Client.
// Multiple LocalTracks can publish concurrently on the same QUIC connection; each track
// lazily opens its own unidirectional QUIC stream keyed by (track_id, source_epoch, speech_epoch).
type LocalTrack struct {
	client *Client

	mu     sync.Mutex
	info   TrackInfo
	seq    uint16
	ts     uint32
	closed bool
}

func newLocalTrack(c *Client, info TrackInfo) *LocalTrack {
	return &LocalTrack{
		client: c,
		info:   *cloneTrackInfo(&info),
		seq:    uint16(randomNonZeroUint32()),
		ts:     randomNonZeroUint32(),
	}
}

// TrackInfo returns a copy of this local track's metadata.
func (t *LocalTrack) TrackInfo() TrackInfo {
	t.mu.Lock()
	defer t.mu.Unlock()
	return *cloneTrackInfo(&t.info)
}

func (t *LocalTrack) setTrackInfo(info TrackInfo) {
	t.mu.Lock()
	t.info = *cloneTrackInfo(&info)
	t.mu.Unlock()
}

// WriteRTP sends a complete RTP packet on this local track.
func (t *LocalTrack) WriteRTP(pkt []byte) error {
	if len(pkt) < MinAudioRTP || len(pkt) > MaxAudioRTP {
		return fmt.Errorf("quicaudio: RTP packet length %d out of range [%d, %d]", len(pkt), MinAudioRTP, MaxAudioRTP)
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return errors.New("quicaudio: local track closed")
	}
	preface := StreamPreface{
		TrackID:     t.info.TrackID,
		SourceEpoch: t.info.SourceEpoch,
		SpeechEpoch: 0,
	}
	t.mu.Unlock()

	return t.client.writeTrackRTP(preface, pkt)
}

// WriteOpus wraps an Opus payload in an RTP v2 packet using this track's SSRC and
// payload type, advancing its sequence number and timestamp.
func (t *LocalTrack) WriteOpus(payload []byte, samples uint32, marker bool) error {
	if len(payload) == 0 {
		return errors.New("quicaudio: empty Opus payload")
	}
	if 12+len(payload) > MaxAudioRTP {
		return fmt.Errorf("quicaudio: Opus payload too large (%d bytes)", len(payload))
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return errors.New("quicaudio: local track closed")
	}
	pt := t.info.PayloadType
	if pt == 0 {
		pt = DefaultPayloadType
	}
	pkt := make([]byte, 12+len(payload))
	pkt[0] = 0x80 // V=2, P=0, X=0, CC=0
	pkt[1] = pt & 0x7f
	if marker {
		pkt[1] |= 0x80
	}
	binary.BigEndian.PutUint16(pkt[2:4], t.seq)
	binary.BigEndian.PutUint32(pkt[4:8], t.ts)
	binary.BigEndian.PutUint32(pkt[8:12], t.info.SSRC)
	copy(pkt[12:], payload)
	t.seq++
	t.ts += samples
	preface := StreamPreface{
		TrackID:     t.info.TrackID,
		SourceEpoch: t.info.SourceEpoch,
		SpeechEpoch: 0,
	}
	t.mu.Unlock()

	return t.client.writeTrackRTP(preface, pkt)
}

// Close retires this local track and closes its active outbound unidirectional stream (FIN).
func (t *LocalTrack) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	preface := StreamPreface{
		TrackID:     t.info.TrackID,
		SourceEpoch: t.info.SourceEpoch,
		SpeechEpoch: 0,
	}
	t.mu.Unlock()

	t.client.mu.Lock()
	att := t.client.att
	t.client.mu.Unlock()
	if att != nil {
		att.closePubStream(preface)
	}
	return nil
}

// Client is a QuicAudio QUIC media client supporting both stream-v1 and datagram-v1 modes.
type Client struct {
	cfg         Config
	tlsCfg      *tls.Config
	reqUplink   string
	reqDownlink string
	propSSRC    uint32

	reconnectMu sync.Mutex

	doneOnce sync.Once
	doneCh   chan struct{}

	mu                 sync.Mutex
	closed             bool
	att                *attachment
	grant              string
	mediaSessionID     string
	endpointGeneration string
	attachmentGen      uint64
	effUplink          string
	effDownlink        string
	own                *TrackInfo
	primaryLocal       *LocalTrack
	tracks             map[uint32]*RemoteTrack
	bySSRC             map[uint32]*RemoteTrack
}

// Dial connects to a QuicAudio server over QUIC, sends MEDIA_JOIN, negotiates the RTP
// transport mode, and starts background control and media loops.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Addr == "" {
		return nil, errors.New("quicaudio: Addr is required")
	}
	if cfg.Token == "" {
		return nil, errors.New("quicaudio: Token is required")
	}
	reqUp, reqDown, err := resolveRequestedModes(cfg)
	if err != nil {
		return nil, err
	}

	ssrc := cfg.SSRC
	if cfg.Publish && ssrc == 0 {
		ssrc = randomNonZeroUint32()
	}

	tlsCfg := cloneTLSConfig(cfg.TLSConfig)

	conn, ctl, err := dialQUIC(ctx, cfg.Addr, tlsCfg)
	if err != nil {
		return nil, err
	}

	reqID := randomHex(8)
	joinBody := Join{
		Token:        cfg.Token,
		Room:         cfg.Room,
		Nonce:        randomHex(16),
		Transport:    "quic",
		Capabilities: clientCapabilities(),
		Publish:      cfg.Publish,
		SSRC:         ssrc,
	}
	if reqUp == reqDown {
		joinBody.RTPMode = reqUp
	} else {
		joinBody.UplinkRTPMode = reqUp
		joinBody.DownlinkRTPMode = reqDown
	}
	if err := writeControl(ctl, "MEDIA_JOIN", reqID, joinBody); err != nil {
		_ = conn.CloseWithError(1, "join write failed")
		return nil, fmt.Errorf("quicaudio: send MEDIA_JOIN: %w", err)
	}

	env, err := readControlWithContext(ctx, ctl)
	if err != nil {
		_ = conn.CloseWithError(1, "join read failed")
		return nil, fmt.Errorf("quicaudio: read MEDIA_JOINED: %w", err)
	}
	if env.Type == "ERROR" {
		var se Error
		_ = json.Unmarshal(env.Body, &se)
		_ = conn.CloseWithError(1, "join rejected")
		return nil, &ServerError{Code: se.Code, Message: se.Message, Retryable: se.Retryable}
	}
	if env.Type != "MEDIA_JOINED" {
		_ = conn.CloseWithError(1, "unexpected join reply")
		return nil, fmt.Errorf("quicaudio: expected MEDIA_JOINED, got %q", env.Type)
	}

	var joined Joined
	if err := json.Unmarshal(env.Body, &joined); err != nil {
		_ = conn.CloseWithError(1, "malformed MEDIA_JOINED")
		return nil, fmt.Errorf("quicaudio: decode MEDIA_JOINED: %w", err)
	}

	effUp, effDown, err := negotiateDirections(reqUp, reqDown, joined.RTPMode, joined.UplinkRTPMode, joined.DownlinkRTPMode)
	if err != nil {
		_ = conn.CloseWithError(1, "invalid rtp_mode")
		return nil, err
	}

	attGen := uint64(1)
	if joined.AttachmentGeneration != "" {
		if parsed, parseErr := strconv.ParseUint(joined.AttachmentGeneration, 10, 64); parseErr == nil && parsed > 0 {
			attGen = parsed
		}
	}
	endpointGen := joined.EndpointGeneration
	if endpointGen == "" {
		endpointGen = "1"
	}

	att := newAttachment(conn, ctl, effUp, effDown, joined.Flows, joined.LivenessIntervalMs)

	c := &Client{
		cfg:                cfg,
		tlsCfg:             tlsCfg,
		reqUplink:          reqUp,
		reqDownlink:        reqDown,
		propSSRC:           ssrc,
		doneCh:             make(chan struct{}),
		att:                att,
		grant:              joined.Grant,
		mediaSessionID:     joined.MediaSessionID,
		endpointGeneration: endpointGen,
		attachmentGen:      attGen,
		effUplink:          effUp,
		effDownlink:        effDown,
		own:                cloneTrackInfo(joined.Track),
		tracks:             make(map[uint32]*RemoteTrack),
		bySSRC:             make(map[uint32]*RemoteTrack),
	}
	if c.own != nil {
		c.primaryLocal = newLocalTrack(c, *c.own)
	}

	c.startAttachmentLoops(att)
	return c, nil
}

// Done returns a channel that is closed when Close() finishes or when the
// active connection terminates without being replaced by Reconnect().
func (c *Client) Done() <-chan struct{} {
	return c.doneCh
}

func (c *Client) markDone() {
	c.doneOnce.Do(func() {
		close(c.doneCh)
	})
}

// EffectiveMode returns the negotiated RTP transport mode ("stream-v1" or "datagram-v1")
// when both directions use the same mode, or "hybrid" when uplink and downlink differ.
func (c *Client) EffectiveMode() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.effUplink == c.effDownlink {
		return c.effUplink
	}
	return "hybrid"
}

// EffectiveUplinkMode returns the negotiated client->server RTP transport mode.
func (c *Client) EffectiveUplinkMode() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.effUplink
}

// EffectiveDownlinkMode returns the negotiated server->client RTP transport mode.
func (c *Client) EffectiveDownlinkMode() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.effDownlink
}

// MediaSessionID returns the media session ID assigned by the server.
func (c *Client) MediaSessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mediaSessionID
}

// OwnTrack returns a copy of the client's assigned publication track info, or nil if not publishing.
func (c *Client) OwnTrack() *TrackInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneTrackInfo(c.own)
}

// Track returns the active RemoteTrack for trackID, if present.
func (c *Client) Track(trackID uint32) (*RemoteTrack, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rt, ok := c.tracks[trackID]
	return rt, ok
}

// LocalTrack returns the primary published LocalTrack assigned by MEDIA_JOINED,
// or nil if the client is not publishing.
func (c *Client) LocalTrack() *LocalTrack {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.primaryLocal
}

// PublishTrack creates a LocalTrack for publishing RTP on this QUIC connection
// with the given TrackInfo (track_id, source_epoch, ssrc, payload_type).
func (c *Client) PublishTrack(info TrackInfo) *LocalTrack {
	return newLocalTrack(c, info)
}

// WriteRTP sends a complete RTP packet on the client's primary published track.
// In stream-v1 mode, it lazily opens a unidirectional QUIC stream with the 16-byte QAS1
// preface and writes the packet with RFC 4571 framing. In datagram-v1 mode, it sends
// a QUIC datagram prefixed with the RTP flow ID varint.
func (c *Client) WriteRTP(pkt []byte) error {
	lt := c.LocalTrack()
	if lt == nil {
		return errors.New("quicaudio: client is not publishing")
	}
	return lt.WriteRTP(pkt)
}

// WriteOpus wraps an Opus payload in an RTP v2 packet on the client's primary published
// track, advancing its sequence number and timestamp.
func (c *Client) WriteOpus(payload []byte, samples uint32, marker bool) error {
	lt := c.LocalTrack()
	if lt == nil {
		return errors.New("quicaudio: client is not publishing")
	}
	return lt.WriteOpus(payload, samples, marker)
}

func (c *Client) writeTrackRTP(preface StreamPreface, pkt []byte) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("quicaudio: client closed")
	}
	att := c.att
	c.mu.Unlock()

	if att == nil {
		return errors.New("quicaudio: no active attachment")
	}
	if att.uplinkMode == RTPModeDatagram {
		dgram := AppendFlowDatagram(make([]byte, 0, len(pkt)+2), att.flowRTP, pkt)
		return att.conn.SendDatagram(dgram)
	}
	return att.writeStreamRTP(preface, pkt)
}

// CancelSpeech invalidates obsolete downlink speech on a subscribed remote track.
// It immediately flushes the local track queue, sends STOP_SENDING(0x5101) on the old
// unidirectional stream, and sends MEDIA_CANCEL on the control stream.
func (c *Client) CancelSpeech(ctx context.Context, trackID uint32) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("quicaudio: client closed")
	}
	att := c.att
	rt, ok := c.tracks[trackID]
	c.mu.Unlock()

	if !ok {
		return fmt.Errorf("quicaudio: unknown track %d", trackID)
	}
	if att == nil {
		return errors.New("quicaudio: no active attachment")
	}
	if att.downlinkMode != RTPModeStream {
		return errors.New("quicaudio: CancelSpeech requires stream-v1 downlink")
	}

	sourceEpoch, nextEpoch, ok := rt.bumpSpeechEpoch()
	if !ok {
		return fmt.Errorf("quicaudio: track %d closed", trackID)
	}

	att.cancelStreamsForTrack(trackID, sourceEpoch, nextEpoch, quic.StreamErrorCode(StreamObsolete), false)
	att.wakeParked()

	return att.sendControl(TypeMediaCancel, "", MediaCancel{
		TrackID:     trackID,
		SourceEpoch: sourceEpoch,
		SpeechEpoch: nextEpoch,
	})
}

// Reconnect establishes a new QUIC connection and performs a one-step MEDIA_HELLO
// re-attachment using the saved grant and an incremented attachment_generation.
func (c *Client) Reconnect(ctx context.Context) error {
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("quicaudio: client closed")
	}
	grant := c.grant
	mediaSessionID := c.mediaSessionID
	endpointGen := c.endpointGeneration
	c.attachmentGen++
	nextGen := c.attachmentGen
	ssrc := c.propSSRC
	if c.own != nil && c.own.SSRC != 0 {
		ssrc = c.own.SSRC
	}
	c.mu.Unlock()

	if grant == "" || mediaSessionID == "" {
		return errors.New("quicaudio: no grant available for reconnect")
	}

	conn, ctl, err := dialQUIC(ctx, c.cfg.Addr, c.tlsCfg)
	if err != nil {
		return err
	}

	reqID := randomHex(8)
	helloBody := Hello{
		MediaSessionID:       mediaSessionID,
		Grant:                grant,
		AttemptID:            randomHex(16),
		EndpointGeneration:   endpointGen,
		Transport:            "quic",
		Capabilities:         clientCapabilities(),
		Publish:              c.cfg.Publish,
		AttachmentGeneration: strconv.FormatUint(nextGen, 10),
		SSRC:                 ssrc,
	}
	if c.reqUplink == c.reqDownlink {
		helloBody.RTPMode = c.reqUplink
	} else {
		helloBody.UplinkRTPMode = c.reqUplink
		helloBody.DownlinkRTPMode = c.reqDownlink
	}
	if err := writeControl(ctl, "MEDIA_HELLO", reqID, helloBody); err != nil {
		_ = conn.CloseWithError(1, "hello write failed")
		return fmt.Errorf("quicaudio: send MEDIA_HELLO: %w", err)
	}

	env, err := readControlWithContext(ctx, ctl)
	if err != nil {
		_ = conn.CloseWithError(1, "hello read failed")
		return fmt.Errorf("quicaudio: read MEDIA_READY: %w", err)
	}
	if env.Type == "ERROR" {
		var se Error
		_ = json.Unmarshal(env.Body, &se)
		_ = conn.CloseWithError(1, "hello rejected")
		return &ServerError{Code: se.Code, Message: se.Message, Retryable: se.Retryable}
	}
	if env.Type != "MEDIA_READY" {
		_ = conn.CloseWithError(1, "unexpected hello reply")
		return fmt.Errorf("quicaudio: expected MEDIA_READY, got %q", env.Type)
	}

	var ready Ready
	if err := json.Unmarshal(env.Body, &ready); err != nil {
		_ = conn.CloseWithError(1, "malformed MEDIA_READY")
		return fmt.Errorf("quicaudio: decode MEDIA_READY: %w", err)
	}

	effUp, effDown, err := negotiateDirections(c.reqUplink, c.reqDownlink, ready.RTPMode, ready.UplinkRTPMode, ready.DownlinkRTPMode)
	if err != nil {
		_ = conn.CloseWithError(1, "invalid rtp_mode")
		return err
	}

	newAtt := newAttachment(conn, ctl, effUp, effDown, ready.Flows, ready.LivenessIntervalMs)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		newAtt.shutdown(false, "client closed")
		return errors.New("quicaudio: client closed")
	}
	oldAtt := c.att
	c.att = newAtt
	c.attachmentGen = nextGen
	c.effUplink = effUp
	c.effDownlink = effDown
	if ready.Track != nil {
		c.own = cloneTrackInfo(ready.Track)
		if c.primaryLocal != nil {
			c.primaryLocal.setTrackInfo(*c.own)
		} else {
			c.primaryLocal = newLocalTrack(c, *c.own)
		}
	}
	// A fresh attachment restarts at speech_epoch 0.
	for _, rt := range c.tracks {
		rt.resetForReconnect()
	}
	c.mu.Unlock()

	if oldAtt != nil {
		oldAtt.shutdown(false, "reattached")
	}

	c.startAttachmentLoops(newAtt)
	return nil
}

// Close sends CLOSE ("leave"), shuts down the active attachment and all background
// goroutines, and closes all RemoteTrack queues.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	att := c.att
	c.att = nil
	tracks := make([]*RemoteTrack, 0, len(c.tracks))
	for _, rt := range c.tracks {
		tracks = append(tracks, rt)
	}
	c.tracks = make(map[uint32]*RemoteTrack)
	c.bySSRC = make(map[uint32]*RemoteTrack)
	c.mu.Unlock()

	for _, rt := range tracks {
		rt.close()
	}
	if att != nil {
		att.shutdown(true, "leave")
	}
	c.markDone()
	return nil
}

func (c *Client) startAttachmentLoops(att *attachment) {
	att.wg.Add(3)
	go c.controlReadLoop(att)
	go c.pingLoop(att)
	go c.datagramReadLoop(att)

	if att.downlinkMode == RTPModeStream {
		att.wg.Add(1)
		go c.acceptUniLoop(att)
	}
}

func (c *Client) controlReadLoop(att *attachment) {
	defer att.wg.Done()
	for {
		raw, err := ReadControlRecord(att.ctl)
		if err != nil {
			c.mu.Lock()
			active := c.att == att && !c.closed
			c.mu.Unlock()
			if active {
				c.markDone()
			}
			return
		}
		env, err := ParseControl(raw)
		if err != nil {
			continue
		}
		c.handleControl(att, env)
	}
}

func (c *Client) handleControl(att *attachment, env Envelope) {
	switch env.Type {
	case "PING":
		var n Nonce
		_ = json.Unmarshal(env.Body, &n)
		_ = att.sendControl("PONG", env.RequestID, n)

	case "PONG":
		// Liveness acknowledged.

	case "TRACK_CONFIG":
		var tc TrackConfig
		if err := json.Unmarshal(env.Body, &tc); err != nil {
			return
		}
		c.onTrackConfig(att, tc)

	case TypeMediaCancel:
		mc, err := parseMediaCancel(env.Body)
		if err != nil {
			return
		}
		c.onMediaCancel(att, mc)

	case "CLOSE", "REPLACED":
		att.cancel()
		_ = att.conn.CloseWithError(0, env.Type)
	}
}

func (c *Client) onTrackConfig(att *attachment, tc TrackConfig) {
	if tc.State == "removed" {
		c.mu.Lock()
		if c.att != att || c.closed {
			c.mu.Unlock()
			return
		}
		rt, ok := c.tracks[tc.TrackID]
		if ok {
			prevCfg := rt.TrackConfig()
			delete(c.tracks, tc.TrackID)
			if c.bySSRC[prevCfg.SSRC] == rt {
				delete(c.bySSRC, prevCfg.SSRC)
			}
		}
		c.mu.Unlock()

		if ok {
			att.cancelStreamsForTrack(tc.TrackID, 0, 0, quic.StreamErrorCode(StreamRetired), true)
			rt.close()
			att.wakeParked()
			if c.cfg.OnTrackRemoved != nil {
				c.cfg.OnTrackRemoved(tc.TrackID)
			}
		}
		return
	}

	var notifyNew *RemoteTrack
	var retireOld bool

	c.mu.Lock()
	if c.att != att || c.closed {
		c.mu.Unlock()
		return
	}
	rt, exists := c.tracks[tc.TrackID]
	if !exists {
		if len(c.tracks) >= maxConfigTracks {
			c.mu.Unlock()
			return
		}
		rt = newRemoteTrack(tc)
		c.tracks[tc.TrackID] = rt
		c.bySSRC[tc.SSRC] = rt
		notifyNew = rt
	} else {
		prevCfg := rt.TrackConfig()
		if prevCfg.SourceEpoch != tc.SourceEpoch || prevCfg.SSRC != tc.SSRC {
			if c.bySSRC[prevCfg.SSRC] == rt {
				delete(c.bySSRC, prevCfg.SSRC)
			}
			rt.updateConfig(tc)
			c.bySSRC[tc.SSRC] = rt
			retireOld = true
		}
	}
	c.mu.Unlock()

	if retireOld {
		att.cancelStreamsForTrack(tc.TrackID, 0, 0, quic.StreamErrorCode(StreamRetired), true)
	}
	att.wakeParked()

	if notifyNew != nil && c.cfg.OnTrack != nil {
		c.cfg.OnTrack(notifyNew)
	}
}

func (c *Client) onMediaCancel(att *attachment, mc MediaCancel) {
	c.mu.Lock()
	if c.att != att || c.closed {
		c.mu.Unlock()
		return
	}
	rt, ok := c.tracks[mc.TrackID]
	c.mu.Unlock()

	if !ok {
		return
	}
	cfg := rt.TrackConfig()
	if cfg.SourceEpoch != mc.SourceEpoch {
		return
	}
	advanced := rt.advanceSpeechEpoch(mc.SpeechEpoch)
	if !advanced {
		return
	}
	att.cancelStreamsForTrack(mc.TrackID, mc.SourceEpoch, mc.SpeechEpoch, quic.StreamErrorCode(StreamObsolete), false)
	att.wakeParked()

	if c.cfg.OnSpeechCancelled != nil {
		c.cfg.OnSpeechCancelled(mc.TrackID, mc.SourceEpoch, mc.SpeechEpoch)
	}
}

func (c *Client) pingLoop(att *attachment) {
	defer att.wg.Done()
	ticker := time.NewTicker(att.livenessInterval)
	defer ticker.Stop()
	for {
		select {
		case <-att.ctx.Done():
			return
		case <-ticker.C:
			if err := att.sendControl("PING", "", Nonce{Nonce: randomHex(8)}); err != nil {
				return
			}
		}
	}
}

func (c *Client) datagramReadLoop(att *attachment) {
	defer att.wg.Done()
	for {
		dgram, err := att.conn.ReceiveDatagram(att.ctx)
		if err != nil {
			return
		}
		flow, pkt, err := ParseFlowDatagram(dgram)
		if err != nil {
			continue
		}
		if flow != att.flowRTP {
			// RTCP datagrams (flowRTCP) are tolerated; nothing to forward to RTP tracks.
			continue
		}
		// Reject flow-RTP datagrams when stream-v1 is selected for downlink.
		if att.downlinkMode == RTPModeStream {
			continue
		}
		if len(pkt) < MinAudioRTP || len(pkt) > MaxAudioRTP || IsRTCP(pkt) || pkt[0]>>6 != 2 {
			continue
		}
		ssrc := binary.BigEndian.Uint32(pkt[8:12])
		c.mu.Lock()
		rt := c.bySSRC[ssrc]
		c.mu.Unlock()
		if rt == nil {
			continue
		}
		owned := make([]byte, len(pkt))
		copy(owned, pkt)
		rt.pushDatagram(owned)
	}
}

func (c *Client) acceptUniLoop(att *attachment) {
	defer att.wg.Done()
	for {
		rs, err := att.conn.AcceptUniStream(att.ctx)
		if err != nil {
			return
		}
		att.wg.Add(1)
		go func(rs *quic.ReceiveStream) {
			defer att.wg.Done()
			c.serveUniStream(att, rs)
		}(rs)
	}
}

func (c *Client) serveUniStream(att *attachment, rs *quic.ReceiveStream) {
	if err := rs.SetReadDeadline(time.Now().Add(streamPrefaceTimeout)); err != nil {
		rs.CancelRead(quic.StreamErrorCode(StreamInvalid))
		return
	}
	preface, err := ReadStreamPreface(rs)
	if err != nil {
		var se *quic.StreamError
		if !errors.As(err, &se) {
			rs.CancelRead(quic.StreamErrorCode(StreamInvalid))
		}
		return
	}
	// Clear the preface deadline so silence does not tear down the live downlink stream.
	_ = rs.SetReadDeadline(time.Time{})

	rt, cfg, rejectCode := c.matchOrParkUniStream(att, preface, rs)
	if rejectCode != 0 {
		rs.CancelRead(rejectCode)
		return
	}
	if rt == nil {
		return
	}

	defer func() {
		att.streamMu.Lock()
		if att.inUni[preface] == rs {
			delete(att.inUni, preface)
		}
		att.streamMu.Unlock()
	}()

	for {
		pkt, err := ReadStreamRecord(rs)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			var se *quic.StreamError
			if errors.As(err, &se) {
				return
			}
			rs.CancelRead(quic.StreamErrorCode(StreamInvalid))
			return
		}
		if !ValidStreamRTP(pkt) || binary.BigEndian.Uint32(pkt[8:12]) != cfg.SSRC || (pkt[1]&0x7f) != cfg.PayloadType {
			rs.CancelRead(quic.StreamErrorCode(StreamInvalid))
			return
		}
		if !rt.pushStream(att.ctx, preface.SourceEpoch, preface.SpeechEpoch, pkt) {
			rs.CancelRead(quic.StreamErrorCode(StreamObsolete))
			return
		}
	}
}

func (c *Client) matchOrParkUniStream(att *attachment, p StreamPreface, rs *quic.ReceiveStream) (*RemoteTrack, TrackConfig, quic.StreamErrorCode) {
	deadline := time.NewTimer(streamPrefaceTimeout)
	defer deadline.Stop()

	parked := false
	defer func() {
		if parked {
			att.streamMu.Lock()
			if att.parked[p] == rs {
				delete(att.parked, p)
			}
			att.streamMu.Unlock()
		}
	}()

	for {
		c.mu.Lock()
		att.streamMu.Lock()

		if att.closed.Load() || c.closed || c.att != att {
			att.streamMu.Unlock()
			c.mu.Unlock()
			return nil, TrackConfig{}, quic.StreamErrorCode(StreamRetired)
		}

		if _, dup := att.inUni[p]; dup {
			att.streamMu.Unlock()
			c.mu.Unlock()
			return nil, TrackConfig{}, quic.StreamErrorCode(StreamInvalid)
		}
		if !parked {
			if _, dup := att.parked[p]; dup {
				att.streamMu.Unlock()
				c.mu.Unlock()
				return nil, TrackConfig{}, quic.StreamErrorCode(StreamInvalid)
			}
		}

		rt, ok := c.tracks[p.TrackID]
		if ok {
			cfg, curEpoch := rt.state()
			if p.SourceEpoch < cfg.SourceEpoch {
				att.streamMu.Unlock()
				c.mu.Unlock()
				return nil, TrackConfig{}, quic.StreamErrorCode(StreamRetired)
			}
			if p.SourceEpoch == cfg.SourceEpoch && p.SpeechEpoch < curEpoch {
				att.streamMu.Unlock()
				c.mu.Unlock()
				return nil, TrackConfig{}, quic.StreamErrorCode(StreamObsolete)
			}
			if p.SourceEpoch == cfg.SourceEpoch && p.SpeechEpoch == curEpoch {
				if parked {
					delete(att.parked, p)
					parked = false
				}
				att.inUni[p] = rs
				att.streamMu.Unlock()
				c.mu.Unlock()
				return rt, cfg, 0
			}
		}

		// Preface arrived ahead of TRACK_CONFIG or MEDIA_CANCEL: park without reading more bytes.
		if !parked {
			if len(att.parked) >= maxConfigTracks {
				att.streamMu.Unlock()
				c.mu.Unlock()
				return nil, TrackConfig{}, quic.StreamErrorCode(StreamOverload)
			}
			att.parked[p] = rs
			parked = true
		}
		wake := att.ctrlWake
		att.streamMu.Unlock()
		c.mu.Unlock()

		select {
		case <-wake:
		case <-deadline.C:
			return nil, TrackConfig{}, quic.StreamErrorCode(StreamInvalid)
		case <-att.ctx.Done():
			return nil, TrackConfig{}, quic.StreamErrorCode(StreamRetired)
		}
	}
}

func dialQUIC(ctx context.Context, addr string, tlsCfg *tls.Config) (*quic.Conn, *quic.Stream, error) {
	quicCfg := &quic.Config{
		EnableDatagrams:                true,
		MaxIncomingUniStreams:          128,
		InitialStreamReceiveWindow:     128 * 1024,
		MaxStreamReceiveWindow:         512 * 1024,
		InitialConnectionReceiveWindow: 1024 * 1024,
		MaxConnectionReceiveWindow:     4 * 1024 * 1024,
		MaxIdleTimeout:                 15 * time.Second,
		KeepAlivePeriod:                5 * time.Second,
	}
	conn, err := quic.DialAddr(ctx, addr, tlsCfg, quicCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("quicaudio: dial QUIC %s: %w", addr, err)
	}
	ctl, err := conn.OpenStreamSync(ctx)
	if err != nil {
		_ = conn.CloseWithError(1, "control stream open failed")
		return nil, nil, fmt.Errorf("quicaudio: open control stream: %w", err)
	}
	return conn, ctl, nil
}

func cloneTLSConfig(in *tls.Config) *tls.Config {
	var out *tls.Config
	if in != nil {
		out = in.Clone()
	} else {
		out = &tls.Config{}
	}
	if out.MinVersion == 0 {
		out.MinVersion = tls.VersionTLS13
	}
	out.NextProtos = []string{ALPN}
	return out
}

func clientCapabilities() Capabilities {
	return Capabilities{
		Codecs:       []string{"opus"},
		DredProfiles: []string{},
		E2EEProfiles: []string{},
	}
}

func resolveRequestedModes(cfg Config) (uplink, downlink string, err error) {
	base := cfg.RTPMode
	if base == "" {
		base = RTPModeStream
	}
	if base != RTPModeStream && base != RTPModeDatagram {
		return "", "", fmt.Errorf("quicaudio: unsupported RTPMode %q", base)
	}
	uplink = cfg.UplinkRTPMode
	if uplink == "" {
		uplink = base
	}
	if uplink != RTPModeStream && uplink != RTPModeDatagram {
		return "", "", fmt.Errorf("quicaudio: unsupported UplinkRTPMode %q", uplink)
	}
	downlink = cfg.DownlinkRTPMode
	if downlink == "" {
		downlink = base
	}
	if downlink != RTPModeStream && downlink != RTPModeDatagram {
		return "", "", fmt.Errorf("quicaudio: unsupported DownlinkRTPMode %q", downlink)
	}
	return uplink, downlink, nil
}

func negotiateDirections(reqUp, reqDown, repMode, repUp, repDown string) (effUp, effDown string, err error) {
	if repMode != "" && repMode != RTPModeStream && repMode != RTPModeDatagram {
		return "", "", fmt.Errorf("quicaudio: unknown rtp_mode %q", repMode)
	}
	up := repUp
	if up == "" {
		up = repMode
	}
	down := repDown
	if down == "" {
		down = repMode
	}
	effUp, err = negotiateMode(reqUp, up)
	if err != nil {
		return "", "", err
	}
	effDown, err = negotiateMode(reqDown, down)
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
	stop := context.AfterFunc(ctx, func() {
		_ = ctl.SetReadDeadline(time.Now())
	})
	defer func() {
		stop()
		_ = ctl.SetReadDeadline(time.Time{})
	}()

	raw, err := ReadControlRecord(ctl)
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
