package quicaudio

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
)

const (
	maxConfigTracks       = 64
	maxTrackQueuePackets  = 64
	callbackQueueSize     = 256
	streamPrefaceTimeout  = time.Second
	streamProgressTimeout = time.Second
	defaultHandshakeWait  = 10 * time.Second
	defaultPingInterval   = 5 * time.Second
	controlWriteTimeout   = 2 * time.Second
)

var (
	ErrMultiplePublications   = errors.New("quicaudio: server authorizes at most one publication per attachment")
	ErrSpeechEpochExhausted   = errors.New("quicaudio: speech epoch exhausted; reconnect required")
	ErrAttachmentGenExhausted = errors.New("quicaudio: attachment generation exhausted")
)

// Config configures a QuicAudio client connection.
type Config struct {
	Addr              string
	Token             string
	Room              string
	TLSConfig         *tls.Config // Explicit RootCAs/ServerName; never defaults to InsecureSkipVerify.
	Publish           bool
	SSRC              uint32 // Auto-generated non-zero when Publish is true and SSRC is 0.
	RTPMode           string // Defaults to RTPModeStream ("stream-v1").
	UplinkRTPMode     string // Optional per-direction override; falls back to RTPMode.
	DownlinkRTPMode   string // Optional per-direction override; falls back to RTPMode.
	E2EEProfiles      []string
	AllowPlaintextDev bool // Explicit opt-in for dev-only plaintext ("qa-plain-dev/0").

	OnTrack           func(*RemoteTrack)
	OnTrackRemoved    func(trackID uint32)
	OnSpeechCancelled func(trackID, sourceEpoch, speechEpoch uint32)
}

// ServerError represents a control-plane ERROR returned by the server.
type ServerError struct {
	Code      string
	Message   string
	Retryable bool
}

func (e *ServerError) Error() string {
	return fmt.Sprintf("quicaudio server error %s: %s", e.Code, e.Message)
}

// Client is a QuicAudio QUIC media client supporting stream-v1, datagram-v1, and hybrid modes.
type Client struct {
	cfg               Config
	tlsCfg            *tls.Config
	reqUplink         string
	reqDownlink       string
	e2eeProfiles      []string
	allowPlaintextDev bool
	propSSRC          uint32

	reconnectMu sync.Mutex
	cancelSlot  chan struct{}
	attemptSeq  atomic.Uint64

	doneOnce   sync.Once
	doneCh     chan struct{}
	cbCh       chan func()
	cbStopOnce sync.Once
	cbStop     chan struct{}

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

// Dial connects over QUIC, sends MEDIA_JOIN, negotiates RTP modes, and starts background loops.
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
	e2eeProfiles := resolveE2EEProfiles(cfg)
	ssrc := cfg.SSRC
	if cfg.Publish && ssrc == 0 {
		ssrc = randomNonZeroUint32()
	}
	tlsCfg := cloneTLSConfig(cfg.TLSConfig)
	rtpMode, upMode, downMode := wireModeFields(reqUp, reqDown)

	var joined Joined
	conn, ctl, err := doHandshake(ctx, cfg.Addr, tlsCfg, "MEDIA_JOIN", Join{
		Token: cfg.Token, Room: cfg.Room, Nonce: randomHex(16), Transport: "quic",
		Capabilities: clientCapabilities(e2eeProfiles), Publish: cfg.Publish, SSRC: ssrc,
		RTPMode: rtpMode, UplinkRTPMode: upMode, DownlinkRTPMode: downMode,
	}, "MEDIA_JOINED", &joined)
	if err != nil {
		return nil, err
	}

	if joined.AttachmentID == "" || joined.MediaSessionID == "" || joined.SessionID == "" {
		_ = conn.CloseWithError(1, "missing session identity")
		return nil, errors.New("quicaudio: incomplete MEDIA_JOINED")
	}
	attGen := uint64(1)
	if joined.AttachmentGeneration != "" {
		parsed, parseErr := strconv.ParseUint(joined.AttachmentGeneration, 10, 64)
		if parseErr != nil || parsed == 0 {
			_ = conn.CloseWithError(1, "invalid attachment_generation")
			return nil, fmt.Errorf("quicaudio: invalid attachment_generation %q", joined.AttachmentGeneration)
		}
		attGen = parsed
	}
	att, err := buildAttachment(attGen, conn, ctl, reqUp, reqDown, joined.RTPMode, joined.UplinkRTPMode, joined.DownlinkRTPMode, joined.Flows, joined.MaxAudioMessage, joined.LivenessIntervalMs)
	if err != nil {
		return nil, err
	}
	endpointGen := joined.EndpointGeneration
	if endpointGen == "" {
		endpointGen = "1"
	}

	c := &Client{
		cfg: cfg, tlsCfg: tlsCfg, reqUplink: reqUp, reqDownlink: reqDown,
		e2eeProfiles: e2eeProfiles, allowPlaintextDev: cfg.AllowPlaintextDev, propSSRC: ssrc,
		cancelSlot: make(chan struct{}, 1),
		doneCh:     make(chan struct{}), cbCh: make(chan func(), callbackQueueSize), cbStop: make(chan struct{}),
		att: att, grant: joined.Grant, mediaSessionID: joined.MediaSessionID,
		endpointGeneration: endpointGen, attachmentGen: attGen,
		effUplink: att.uplinkMode, effDownlink: att.downlinkMode,
		own: cloneTrackInfo(joined.Track), tracks: make(map[uint32]*RemoteTrack), bySSRC: make(map[uint32]*RemoteTrack),
	}
	if c.own != nil {
		c.primaryLocal = newLocalTrack(att, *c.own)
	}

	go c.callbackLoop()
	c.startAttachmentLoops(att)
	return c, nil
}

// Done closes when Client.Close() finishes; it stays open across drops and Reconnect().
func (c *Client) Done() <-chan struct{} { return c.doneCh }

// AttachmentDone closes when the current attachment terminates; Reconnect() installs a new one.
func (c *Client) AttachmentDone() <-chan struct{} {
	c.mu.Lock()
	att := c.att
	c.mu.Unlock()
	if att == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return att.doneCh
}

func (c *Client) EffectiveMode() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.effUplink == c.effDownlink {
		return c.effUplink
	}
	return "hybrid"
}

func (c *Client) EffectiveUplinkMode() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.effUplink
}

func (c *Client) EffectiveDownlinkMode() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.effDownlink
}

func (c *Client) MediaSessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mediaSessionID
}

func (c *Client) OwnTrack() *TrackInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneTrackInfo(c.own)
}

func (c *Client) Track(trackID uint32) (*RemoteTrack, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rt, ok := c.tracks[trackID]
	return rt, ok
}

func (c *Client) LocalTrack() *LocalTrack {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.primaryLocal
}

// PublishTrack rejects additional publications since QuicAudio authorizes one per attachment.
func (c *Client) PublishTrack(_ TrackInfo) (*LocalTrack, error) {
	if c.isClosed() {
		return nil, errors.New("quicaudio: client closed")
	}
	return nil, ErrMultiplePublications
}

func (c *Client) WriteRTP(pkt []byte) error {
	lt := c.LocalTrack()
	if lt == nil {
		return errors.New("quicaudio: client is not publishing")
	}
	return lt.WriteRTP(pkt)
}

func (c *Client) WriteOpus(payload []byte, samples uint32, marker bool) error {
	lt := c.LocalTrack()
	if lt == nil {
		return errors.New("quicaudio: client is not publishing")
	}
	return lt.WriteOpus(payload, samples, marker)
}

// CancelSpeech serializes speech-epoch advancement with MEDIA_CANCEL transmission,
// flushes the local track queue, and sends STOP_SENDING(0x5101) on the old uni stream.
func (c *Client) CancelSpeech(ctx context.Context, trackID uint32) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.cancelSlot <- struct{}{}:
		defer func() { <-c.cancelSlot }()
	}
	c.mu.Lock()
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		return err
	}
	if c.closed {
		c.mu.Unlock()
		return errors.New("quicaudio: client closed")
	}
	att, rt := c.att, c.tracks[trackID]
	c.mu.Unlock()

	if rt == nil {
		return fmt.Errorf("quicaudio: unknown track %d", trackID)
	}
	if att == nil || att.closed.Load() {
		return errors.New("quicaudio: no active attachment")
	}
	if att.downlinkMode != RTPModeStream {
		return errors.New("quicaudio: CancelSpeech requires stream-v1 downlink")
	}

	sourceEpoch, nextEpoch, err := rt.bumpSpeechEpoch(att.gen)
	if err != nil {
		return err
	}
	att.cancelStreamsForTrack(trackID, sourceEpoch, nextEpoch, quic.StreamErrorCode(StreamObsolete), false)
	att.wakeParked()

	if err := att.sendControl(TypeMediaCancel, "", MediaCancel{
		TrackID: trackID, SourceEpoch: sourceEpoch, SpeechEpoch: nextEpoch,
	}); err != nil {
		c.failAttachment(att, "cancel control write failed")
		return fmt.Errorf("quicaudio: send MEDIA_CANCEL: %w", err)
	}
	return nil
}

// Reconnect dials a fresh QUIC connection, performs one-step MEDIA_HELLO re-attachment,
// and atomically resets track authorizations for the new attachment generation.
func (c *Client) Reconnect(ctx context.Context) error {
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("quicaudio: client closed")
	}
	if c.attachmentGen == math.MaxUint64 {
		c.mu.Unlock()
		return ErrAttachmentGenExhausted
	}
	grant, mediaSessionID, endpointGen := c.grant, c.mediaSessionID, c.endpointGeneration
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

	nextGenStr := strconv.FormatUint(nextGen, 10)
	rtpMode, upMode, downMode := wireModeFields(c.reqUplink, c.reqDownlink)

	var ready Ready
	conn, ctl, err := doHandshake(ctx, c.cfg.Addr, c.tlsCfg, "MEDIA_HELLO", Hello{
		MediaSessionID: mediaSessionID, Grant: grant,
		AttemptID: strconv.FormatUint(c.attemptSeq.Add(1), 10), EndpointGeneration: endpointGen,
		Transport: "quic", Capabilities: clientCapabilities(c.e2eeProfiles), Publish: c.cfg.Publish,
		AttachmentGeneration: nextGenStr, SSRC: ssrc,
		RTPMode: rtpMode, UplinkRTPMode: upMode, DownlinkRTPMode: downMode,
	}, "MEDIA_READY", &ready)
	if err != nil {
		return err
	}
	if ready.AttachmentGeneration != nextGenStr {
		_ = conn.CloseWithError(1, "mismatched attachment_generation")
		return fmt.Errorf("quicaudio: MEDIA_READY attachment_generation %q != expected %q", ready.AttachmentGeneration, nextGenStr)
	}
	newAtt, err := buildAttachment(nextGen, conn, ctl, c.reqUplink, c.reqDownlink, ready.RTPMode, ready.UplinkRTPMode, ready.DownlinkRTPMode, ready.Flows, ready.MaxAudioMessage, ready.LivenessIntervalMs)
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		// The server already made this attachment current, so Close's CLOSE on the old one
		// was ignored; leave here or the session lingers for the reattach grace.
		newAtt.shutdown(true, "leave")
		return errors.New("quicaudio: client closed")
	}
	oldAtt, oldTracks := c.att, c.drainTracksLocked()

	var retiredPrimary *LocalTrack
	if ready.Track != nil {
		c.own = cloneTrackInfo(ready.Track)
		if c.primaryLocal != nil {
			c.primaryLocal.rebind(newAtt, *c.own)
		} else {
			c.primaryLocal = newLocalTrack(newAtt, *c.own)
		}
	} else {
		c.own = nil
		retiredPrimary, c.primaryLocal = c.primaryLocal, nil
	}
	c.att, c.effUplink, c.effDownlink = newAtt, newAtt.uplinkMode, newAtt.downlinkMode
	// Register all readers before Close can observe the replacement and wait on it.
	c.startAttachmentLoops(newAtt)
	c.mu.Unlock()

	if retiredPrimary != nil {
		_ = retiredPrimary.Close()
	}
	for _, rt := range oldTracks {
		rt.close()
	}
	if oldAtt != nil {
		oldAtt.shutdown(false, "reattached")
	}

	return nil
}

// Close sends CLOSE ("leave"), shuts down transport goroutines, closes tracks, and closes Done().
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	att, primary := c.att, c.primaryLocal
	c.att, c.primaryLocal, c.own = nil, nil, nil
	tracks := c.drainTracksLocked()
	c.mu.Unlock()

	if primary != nil {
		_ = primary.Close()
	}
	for _, rt := range tracks {
		rt.close()
	}
	if att != nil {
		att.shutdown(true, "leave")
	}
	c.cbStopOnce.Do(func() { close(c.cbStop) })
	c.doneOnce.Do(func() { close(c.doneCh) })
	return nil
}

func (c *Client) drainTracksLocked() []*RemoteTrack {
	tracks := make([]*RemoteTrack, 0, len(c.tracks))
	for _, rt := range c.tracks {
		tracks = append(tracks, rt)
	}
	c.tracks = make(map[uint32]*RemoteTrack)
	c.bySSRC = make(map[uint32]*RemoteTrack)
	return tracks
}

func (c *Client) failAttachment(att *attachment, reason string) {
	att.failOnce.Do(func() {
		att.closed.Store(true)
		c.mu.Lock()
		var tracks []*RemoteTrack
		if c.att == att && !c.closed {
			tracks = c.drainTracksLocked()
		}
		c.mu.Unlock()
		for _, rt := range tracks {
			rt.close()
		}
		// AttachmentDone must not wake readers with stale speech still queued.
		att.stopTransport(reason)
	})
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *Client) callbackLoop() {
	for {
		select {
		case <-c.cbStop:
			return
		case fn := <-c.cbCh:
			if fn != nil {
				fn()
			}
		}
	}
}

func (c *Client) enqueueCallback(att *attachment, fn func()) {
	wrapped := func() {
		c.mu.Lock()
		current := c.att == att && !c.closed && !att.closed.Load()
		c.mu.Unlock()
		if current {
			fn()
		}
	}
	select {
	case c.cbCh <- wrapped:
	case <-att.ctx.Done():
	case <-c.cbStop:
	}
}

func (c *Client) startAttachmentLoops(att *attachment) {
	att.wg.Add(3)
	if att.downlinkMode == RTPModeStream {
		att.wg.Add(1)
		go c.acceptUniLoop(att)
	}
	go c.pingLoop(att)
	go c.datagramReadLoop(att)
	go c.controlReadLoop(att)
}

func (c *Client) controlReadLoop(att *attachment) {
	defer att.wg.Done()
	for {
		raw, err := ReadControlRecord(att.ctl)
		if err != nil {
			c.failAttachment(att, "control stream ended")
			return
		}
		env, err := ParseControl(raw)
		if err != nil {
			continue
		}
		switch env.Type {
		case "PING":
			var n Nonce
			_ = json.Unmarshal(env.Body, &n)
			if err := att.sendControl("PONG", env.RequestID, n); err != nil {
				c.failAttachment(att, "pong write failed")
			}
		case "TRACK_CONFIG":
			var tc TrackConfig
			if json.Unmarshal(env.Body, &tc) == nil {
				c.onTrackConfig(att, tc)
			}
		case TypeMediaCancel:
			if mc, err := parseMediaCancel(env.Body); err == nil {
				c.onMediaCancel(att, mc)
			}
		case "CLOSE", "REPLACED":
			c.failAttachment(att, env.Type)
		}
	}
}

func (c *Client) profileAccepted(profile string) bool {
	if profile == "" {
		return c.allowPlaintextDev
	}
	return slices.Contains(c.e2eeProfiles, profile)
}

func (c *Client) onTrackConfig(att *attachment, tc TrackConfig) {
	if tc.State == "removed" {
		var prevEpoch uint32
		var removed *RemoteTrack

		c.mu.Lock()
		if c.att == att && !c.closed && !att.closed.Load() {
			if rt, ok := c.tracks[tc.TrackID]; ok {
				prevCfg := rt.TrackConfig()
				if tc.SourceEpoch == 0 || tc.SourceEpoch >= prevCfg.SourceEpoch {
					prevEpoch, removed = prevCfg.SourceEpoch, rt
					delete(c.tracks, tc.TrackID)
					if c.bySSRC[prevCfg.SSRC] == rt {
						delete(c.bySSRC, prevCfg.SSRC)
					}
				}
			}
		}
		c.mu.Unlock()

		if removed != nil {
			att.cancelStreamsForTrack(tc.TrackID, prevEpoch, 0, quic.StreamErrorCode(StreamRetired), true)
			removed.close()
			att.wakeParked()
			if c.cfg.OnTrackRemoved != nil {
				id := tc.TrackID
				c.enqueueCallback(att, func() { c.cfg.OnTrackRemoved(id) })
			}
		}
		return
	}

	if tc.State != "active" || !c.profileAccepted(tc.E2EEProfile) ||
		(tc.Codec != "" && tc.Codec != "opus") ||
		tc.PayloadType == 0 || (att.downlinkMode == RTPModeStream && tc.PayloadType == REDPayloadType) {
		return
	}

	var notifyNew *RemoteTrack
	c.mu.Lock()
	if c.att != att || c.closed || att.closed.Load() {
		c.mu.Unlock()
		return
	}
	if rt, exists := c.tracks[tc.TrackID]; !exists {
		if len(c.tracks) >= maxConfigTracks || c.bySSRC[tc.SSRC] != nil {
			c.mu.Unlock()
			return
		}
		rt = newRemoteTrack(att.gen, tc)
		c.tracks[tc.TrackID], c.bySSRC[tc.SSRC] = rt, rt
		notifyNew = rt
	} else {
		prevCfg := rt.TrackConfig()
		if tc.SourceEpoch < prevCfg.SourceEpoch || (c.bySSRC[tc.SSRC] != nil && c.bySSRC[tc.SSRC] != rt) {
			c.mu.Unlock()
			return
		}
		if prevCfg.SourceEpoch == tc.SourceEpoch && prevCfg.SSRC == tc.SSRC && prevCfg.PayloadType == tc.PayloadType {
			c.mu.Unlock()
			att.wakeParked()
			return
		}
		att.cancelStreamsForTrack(tc.TrackID, prevCfg.SourceEpoch, 0, quic.StreamErrorCode(StreamRetired), true)
		if c.bySSRC[prevCfg.SSRC] == rt {
			delete(c.bySSRC, prevCfg.SSRC)
		}
		if !rt.replaceConfig(att.gen, tc) {
			c.mu.Unlock()
			return
		}
		c.bySSRC[tc.SSRC] = rt
	}
	c.mu.Unlock()

	att.wakeParked()
	if notifyNew != nil && c.cfg.OnTrack != nil {
		track := notifyNew
		c.enqueueCallback(att, func() { c.cfg.OnTrack(track) })
	}
}

func (c *Client) onMediaCancel(att *attachment, mc MediaCancel) {
	c.mu.Lock()
	var rt *RemoteTrack
	if c.att == att && !c.closed && !att.closed.Load() {
		rt = c.tracks[mc.TrackID]
	}
	c.mu.Unlock()

	if rt == nil || !rt.advanceSpeechEpoch(att.gen, mc.SourceEpoch, mc.SpeechEpoch) {
		return
	}
	att.cancelStreamsForTrack(mc.TrackID, mc.SourceEpoch, mc.SpeechEpoch, quic.StreamErrorCode(StreamObsolete), false)
	att.wakeParked()
	if c.cfg.OnSpeechCancelled != nil {
		c.enqueueCallback(att, func() { c.cfg.OnSpeechCancelled(mc.TrackID, mc.SourceEpoch, mc.SpeechEpoch) })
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
				c.failAttachment(att, "ping write failed")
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
		if err != nil || flow != att.flowRTP || att.downlinkMode == RTPModeStream || !ValidAudioRTP(pkt, att.maxAudioRTP) {
			continue
		}
		pt := pkt[1] & 0x7f
		if pt == REDPayloadType {
			continue
		}
		ssrc := binary.BigEndian.Uint32(pkt[8:12])
		c.mu.Lock()
		var rt *RemoteTrack
		if c.att == att && !c.closed {
			rt = c.bySSRC[ssrc]
		}
		c.mu.Unlock()
		if rt == nil {
			continue
		}
		rt.pushDatagram(att.gen, ssrc, pt, pkt)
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
		go func() {
			defer att.wg.Done()
			c.serveUniStream(att, rs)
		}()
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
		pkt, err := readRFC4571Range(rs, MinAudioRTP, att.maxAudioRTP, ErrInvalidRecord)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			var se *quic.StreamError
			if errors.As(err, &se) {
				c.handleStreamReset(att, rt, preface, se.ErrorCode)
				return
			}
			rs.CancelRead(quic.StreamErrorCode(StreamInvalid))
			return
		}
		pt := pkt[1] & 0x7f
		if !ValidAudioRTP(pkt, att.maxAudioRTP) || pt == REDPayloadType ||
			binary.BigEndian.Uint32(pkt[8:12]) != cfg.SSRC || pt != cfg.PayloadType {
			rs.CancelRead(quic.StreamErrorCode(StreamInvalid))
			return
		}
		switch rt.pushStream(att.ctx, att.gen, cfg, preface.SpeechEpoch, pkt) {
		case pushOK:
		case pushObsolete:
			rs.CancelRead(quic.StreamErrorCode(StreamObsolete))
			return
		case pushOverload:
			rs.CancelRead(quic.StreamErrorCode(StreamOverload))
			c.failAttachment(att, "downlink queue overload")
			return
		}
	}
}

func (c *Client) handleStreamReset(att *attachment, rt *RemoteTrack, p StreamPreface, code quic.StreamErrorCode) {
	switch code {
	case quic.StreamErrorCode(StreamObsolete):
		if rt.quarantineSpeechEpoch(att.gen, p.SourceEpoch, p.SpeechEpoch) {
			att.wg.Add(1)
			go func() {
				defer att.wg.Done()
				timer := time.NewTimer(streamPrefaceTimeout)
				defer timer.Stop()
				select {
				case <-att.ctx.Done():
				case <-timer.C:
					if rt.isStillQuarantined(att.gen, p.SourceEpoch, p.SpeechEpoch) {
						c.failAttachment(att, "missing MEDIA_CANCEL after obsolete stream reset")
					}
				}
			}()
		}
	case quic.StreamErrorCode(StreamRetired):
	case quic.StreamErrorCode(StreamInvalid), quic.StreamErrorCode(StreamOverload):
		c.failAttachment(att, fmt.Sprintf("peer stream error 0x%x", uint64(code)))
	}
}

func (c *Client) classifyUniStream(att *attachment, p StreamPreface, rs *quic.ReceiveStream, parked *bool) (rt *RemoteTrack, cfg TrackConfig, code quic.StreamErrorCode, wake chan struct{}) {
	c.mu.Lock()
	att.streamMu.Lock()
	defer func() {
		att.streamMu.Unlock()
		c.mu.Unlock()
	}()

	if att.closed.Load() || c.closed || c.att != att {
		return nil, TrackConfig{}, quic.StreamErrorCode(StreamRetired), nil
	}
	if !*parked && att.parked[p] != nil {
		return nil, TrackConfig{}, quic.StreamErrorCode(StreamInvalid), nil
	}
	if track, ok := c.tracks[p.TrackID]; ok {
		attGen, tcfg, curEpoch, quarantined, quarantinedEpoch, rtClosed := track.state()
		if !rtClosed && attGen == att.gen {
			if p.SourceEpoch < tcfg.SourceEpoch {
				return nil, TrackConfig{}, quic.StreamErrorCode(StreamRetired), nil
			}
			if p.SourceEpoch == tcfg.SourceEpoch {
				if p.SpeechEpoch < curEpoch || (quarantined && p.SpeechEpoch <= quarantinedEpoch) {
					return nil, TrackConfig{}, quic.StreamErrorCode(StreamObsolete), nil
				}
				if p.SpeechEpoch == curEpoch {
					// A reset quarantines the epoch before its reader unregisters.
					if att.inUni[p] != nil {
						return nil, TrackConfig{}, quic.StreamErrorCode(StreamInvalid), nil
					}
					if *parked {
						delete(att.parked, p)
						*parked = false
					}
					att.inUni[p] = rs
					return track, tcfg, 0, nil
				}
			}
		}
	}
	if !*parked {
		if len(att.parked) >= maxConfigTracks {
			return nil, TrackConfig{}, quic.StreamErrorCode(StreamOverload), nil
		}
		att.parked[p] = rs
		*parked = true
	}
	return nil, TrackConfig{}, 0, att.ctrlWake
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
		rt, cfg, code, wake := c.classifyUniStream(att, p, rs, &parked)
		if rt != nil || code != 0 {
			return rt, cfg, code
		}
		select {
		case <-wake:
		case <-deadline.C:
			return nil, TrackConfig{}, quic.StreamErrorCode(StreamInvalid)
		case <-att.ctx.Done():
			return nil, TrackConfig{}, quic.StreamErrorCode(StreamRetired)
		}
	}
}
