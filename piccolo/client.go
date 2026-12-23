// Lock ordering invariants (never acquire an earlier lock while holding a later one,
// and never invoke user Listener or MediaSink callbacks while holding mu or store.mu):
//
//	liveMu -> mu
//	lnk.pubSubMu -> mu
//	lnk.fragMu -> mu (held across a whole FrameFragment sequence on TCP/WSS)
//	mu is never held across store.mu, fc.WriteFrame/ReadFrame, or user callbacks.
//
// Reliable callbacks (OnAttached, OnSessionUpdate, OnStateChanged/OnStateDelta, OnClosed)
// are serialized by inDispatch/dispatchCond. OnConnectionStateChanged is drained outside
// mu by flushTransitions (serialized by connFlushing) and always precedes OnClosed.
package piccolo

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

// ClientState is the explicit Piccolo client finite state machine.
type ClientState uint8

const (
	StateIdle ClientState = iota
	StateConnecting
	StateAttached
	StateHandover
	StateReconnecting
	StateClosed
)

// String returns a human-readable state name.
func (s ClientState) String() string {
	switch s {
	case StateIdle:
		return "idle"
	case StateConnecting:
		return "connecting"
	case StateAttached:
		return "attached"
	case StateHandover:
		return "handover"
	case StateReconnecting:
		return "reconnecting"
	case StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

func validClientTransition(from, to ClientState) bool {
	if from == StateClosed {
		return false
	}
	if to == StateClosed {
		return true
	}
	switch from {
	case StateIdle:
		return to == StateConnecting
	case StateConnecting:
		return to == StateAttached
	case StateAttached:
		return to == StateHandover || to == StateReconnecting
	case StateHandover:
		return to == StateAttached || to == StateReconnecting
	case StateReconnecting:
		return to == StateAttached || to == StateConnecting
	default:
		return false
	}
}

// AttachedInfo describes the committed attachment returned to Listener.OnAttached.
type AttachedInfo struct {
	SessionID         string
	SelfParticipantID uint32
	Epoch             uint32
	StartedAtUnix     uint32
	E2EEEnabled       bool
	Generation        uint32
	URL               string
	MediaCapable      bool
	SessionUpdate     *piccolopb.SessionUpdate
}

// Connector dials a mandatory ReliableConn (all call state and control) and an
// optional QUIC media multiplexer carrying FlowEphemeral datagrams.
// Returning a nil *quicmedia.Conn is valid for TCP/WSS fallback transports.
type Connector interface {
	Connect(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error)
}

// TokenProvider supplies fresh join JWTs for initial Join and token-refresh retries.
type TokenProvider interface {
	Token(ctx context.Context) ([]byte, error)
}

// Listener receives Piccolo events. OnAttached, OnStateChanged, OnSessionUpdate,
// and OnClosed are delivered reliably in order. Embed NopListener to
// implement only the callbacks you need.
type Listener interface {
	OnAttached(info AttachedInfo)
	OnStateChanged(snap CallSnapshot)
	OnSessionUpdate(update *piccolopb.SessionUpdate)
	OnClosed(code piccolopb.CloseCode)
}

// DeltaListener is an optional Listener capability receiving O(Δ) CallStateDelta
// updates instead of full CallSnapshot copies. When implemented, OnStateChanged
// is skipped so delta-native consumers avoid full 10k-participant snapshot copies.
type DeltaListener interface {
	OnStateDelta(delta CallStateDelta)
}

// ConnectionStateListener is an optional Listener capability notified on every
// ClientState FSM transition outside internal mutexes, always before OnClosed.
type ConnectionStateListener interface {
	OnConnectionStateChanged(from, to ClientState)
}

// CustomEventListener is an optional Listener capability receiving app-defined
// CustomEvent messages. Reliable events are reassembled transparently (via QUIC
// uni-streams or TCP/WSS 0x30 wire fragments) and serialized with other reliable
// callbacks; unreliable events arrive over FlowEphemeral without blocking them.
type CustomEventListener interface {
	OnCustomEvent(ev CustomEvent)
}

// NopListener is an embeddable no-op Listener implementation.
type NopListener struct{}

func (NopListener) OnAttached(AttachedInfo)                  {}
func (NopListener) OnStateChanged(CallSnapshot)              {}
func (NopListener) OnSessionUpdate(*piccolopb.SessionUpdate) {}
func (NopListener) OnClosed(piccolopb.CloseCode)             {}

type stateTransition struct {
	from, to ClientState
}

func cloneCallState(cs *piccolopb.CallState) *piccolopb.CallState {
	return proto.Clone(cs).(*piccolopb.CallState)
}

// ClientConfig configures a high-level Piccolo Client.
type ClientConfig struct {
	URL              string
	CallCID          string
	UnifiedSessionID string
	ClientDetails    *piccolopb.ClientDetails
	Codecs           []piccolopb.CodecId
	IncludeMetadata  bool
	E2EE             bool
	Connector        Connector
	Tokens           TokenProvider
	Listener         Listener
	// AllowMigrate optionally authorizes migration targets before dialing or
	// forwarding fresh credentials on UNAUTHORIZED/RESUME_EXPIRED.
	AllowMigrate     func(targetURL string) bool
	ReconnectBackoff time.Duration // initial backoff; default 100ms
	MaxBackoff       time.Duration // default 5s
	MaxRetries       int           // 0 means unlimited until Leave/context cancel
	// HandoverOverlap keeps the previous media-capable link open briefly on
	// same-session Resume handover so downlink/uplink RTP overlaps hitlessly.
	// Zero defaults to 200ms; negative disables overlap; values > 500ms clamp to 500ms.
	HandoverOverlap time.Duration
}

const (
	defaultHandoverOverlap  = 200 * time.Millisecond
	maxHandoverOverlap      = 500 * time.Millisecond
	minHandoverOverlapGrace = 40 * time.Millisecond
	handoverOverlapNewRTP   = 3
	handoverUplinkBicast    = 8
)

func effectiveHandoverOverlap(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	if d == 0 {
		return defaultHandoverOverlap
	}
	if d > maxHandoverOverlap {
		return maxHandoverOverlap
	}
	return d
}

type desiredSub struct {
	sessionID   string
	trackType   piccolopb.TrackType
	originEpoch uint32 // originating epoch for numeric-only intents (0 when session_id-backed or pre-epoch)
	sub         *piccolopb.TrackSubscription
}

func (d desiredSub) unresolved() desiredSub {
	var sc *piccolopb.TrackSubscription
	if d.sub != nil {
		sc = proto.Clone(d.sub).(*piccolopb.TrackSubscription)
		sc.ParticipantId = 0
		sc.SessionId = ""
		sc.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
	}
	return desiredSub{
		sessionID:   d.sessionID,
		trackType:   d.trackType,
		originEpoch: 0,
		sub:         sc,
	}
}

func wireSubsEqual(a, b []*piccolopb.TrackSubscription) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func resolveTrackOnParticipant(p ParticipantView, desiredTrackID uint32, desiredTrackType piccolopb.TrackType) (uint32, piccolopb.TrackType) {
	if p.hasTrackList || len(p.Tracks) > 0 {
		if desiredTrackID != 0 {
			for _, tr := range p.Tracks {
				if tr != nil && tr.TrackId == desiredTrackID {
					tt := desiredTrackType
					if tt == piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
						tt = tr.TrackType
					}
					return tr.TrackId, tt
				}
			}
		}
		if desiredTrackType != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
			for _, tr := range p.Tracks {
				if tr != nil && tr.TrackType == desiredTrackType && tr.TrackId != 0 {
					return tr.TrackId, desiredTrackType
				}
			}
		}
		return 0, desiredTrackType
	}
	return desiredTrackID, desiredTrackType
}

const (
	maxSubscriptions     = 256
	maxSubSessionIDBytes = 256
	maxSubRidBytes       = 16
)

func findTrackType(tracks []*piccolopb.Track, trackID uint32) piccolopb.TrackType {
	if trackID == 0 {
		return piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
	}
	for _, tr := range tracks {
		if tr != nil && tr.TrackId == trackID {
			return tr.TrackType
		}
	}
	return piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
}

type clientLink struct {
	fc               ReliableConn
	qc               *quic.Conn
	media            *quicmedia.Conn
	gen              uint32 // generation actually transmitted on this link's Attach frame
	allowUnauthFresh bool   // credential policy granted for this link's target
	attachedSubsRev  uint64 // userSubsRev included in Attach.subscribe
	attachSentSubs   bool   // true when Attach.subscribe was actually transmitted
	pubSubMu         sync.Mutex
	fragMu           sync.Mutex // serializes FrameFragment sequences on TCP/WSS
	customMsgID      atomic.Uint32
	readDone         chan struct{}
	readStarted      atomic.Bool
}

func (l *clientLink) detachMedia() {
	if l == nil || l.media == nil {
		return
	}
	l.media.SetSink(nil, 0)
}

func (l *clientLink) stopMedia() {
	if l == nil || l.media == nil {
		return
	}
	l.media.SetSink(nil, 0)
	l.media.Stop()
}

func (l *clientLink) closeNonBlocking() {
	if l == nil {
		return
	}
	l.stopMedia()
	if l.fc != nil {
		_ = l.fc.Close()
	}
}

func (l *clientLink) closeAll() {
	if l == nil {
		return
	}
	l.stopMedia()
	if l.fc != nil {
		_ = l.fc.Close()
	}
	if l.media != nil {
		l.media.Wait()
	}
}

type clientMediaBridge struct {
	c   *Client
	lnk *clientLink
	gen uint32
}

func (b clientMediaBridge) currentSink() (quicmedia.Sink, bool) {
	b.c.mu.Lock()
	var active bool
	switch {
	case b.c.state == StateClosed:
		b.c.mu.Unlock()
		return nil, false
	case b.c.lnk == b.lnk && b.c.attachGen == b.gen:
		active = true
	case b.c.drainingLnk == b.lnk && b.c.drainingGen == b.gen:
		active = false
	default:
		b.c.mu.Unlock()
		return nil, false
	}
	s := b.c.mediaSink
	b.c.mu.Unlock()
	return s, active
}

func (b clientMediaBridge) OnRTP(pkt []byte) {
	s, active := b.currentSink()
	if s == nil {
		return
	}
	if active && b.c.drainingActive.Load() {
		if b.c.overlapNewRTP.Add(1) >= handoverOverlapNewRTP {
			b.c.maybeRetireDrainingOnRTP(b.lnk)
		}
	}
	s.OnRTP(pkt)
}

func (b clientMediaBridge) OnRTCP(pkts []rtcp.Packet) {
	if s, active := b.currentSink(); s != nil && active {
		s.OnRTCP(pkts)
	}
}

func (b clientMediaBridge) OnStats(snap quicmedia.StatsSnapshot) {
	if s, active := b.currentSink(); s != nil && active {
		s.OnStats(snap)
	}
}

func (b clientMediaBridge) OnEphemeral(frame []byte) {
	b.c.mu.Lock()
	active := b.c.lnk == b.lnk && b.c.state != StateClosed && b.c.attachGen == b.gen
	b.c.mu.Unlock()
	if !active || b.c.customLis == nil {
		return
	}
	ce, err := DecodeCustomEvent(frame, false)
	if err != nil {
		return
	}
	b.c.mu.Lock()
	stillActive := b.c.lnk == b.lnk && b.c.state != StateClosed
	b.c.mu.Unlock()
	if !stillActive {
		return
	}
	b.c.customLis.OnCustomEvent(ce)
}

func currentGID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) {
		return 0
	}
	for i := range len(prefix) {
		if buf[i] != prefix[i] {
			return 0
		}
	}
	var id uint64
	parsed := false
	for i := len(prefix); i < n; i++ {
		b := buf[i]
		if b == ' ' {
			if parsed {
				return id
			}
			return 0
		}
		if b < '0' || b > '9' {
			return 0
		}
		id = id*10 + uint64(b-'0')
		parsed = true
	}
	return 0
}

func (c *Client) isCallbackGoroutineLocked(gid uint64) bool {
	return gid != 0 && ((c.inDispatch && c.dispatchGID == gid) || (c.connFlushing && c.flushGID == gid))
}

// Client manages the full Piccolo client lifecycle behind one handle:
// connect/fallback, materialized CallState, declarative Publish/Subscribe,
// QUIC Flow 0–3 media forwarding, automatic reconnect/token refresh, and
// make-before-break Migrate handover with rollback on target failure.
type Client struct {
	cfg       ClientConfig
	store     *CallStateStore
	listener  Listener
	deltaLis  DeltaListener
	connLis   ConnectionStateListener
	customLis CustomEventListener
	wantSnap  bool

	mu                 sync.Mutex
	dispatchCond       *sync.Cond
	inDispatch         bool
	dispatchGID        uint64
	closedNotified     bool
	closePending       bool
	winCloseCode       piccolopb.CloseCode
	closedDone         chan struct{}
	connFlushing       bool
	flushGID           uint64
	transitionHead     int
	pendingTransitions []stateTransition

	state             ClientState
	gen               uint32
	attachGen         uint32
	attempt           uint64
	activeURL         string
	sessionID         string
	resume            []byte
	lnk               *clientLink
	drainingLnk       *clientLink
	drainingGen       uint32
	drainingStart     time.Time
	drainingTimer     *time.Timer
	drainingRoutes    routeSnapshot
	drainingActive    atomic.Bool
	overlapNewRTP     atomic.Uint32
	overlapBicastLeft int
	migCancel         context.CancelFunc
	handoverID        uint64
	handoverTarget    string
	sourceDead        bool
	attachedAt        time.Time
	backoff           time.Duration
	mediaSink         quicmedia.Sink
	tracks            []*piccolopb.Track
	tracksSet         bool
	tracksRev         uint64
	subs              []desiredSub
	subsRev           uint64
	userSubsRev       uint64
	subsEpoch         uint32
	subsSet           bool
	subsNeedRemap     bool
	lastSentWireSubs  []*piccolopb.TrackSubscription
	lastSentValid     bool
	reconnectWake     chan struct{}
	ctx               context.Context
	cancel            context.CancelFunc
	wg                sync.WaitGroup
}

// NewClient constructs a Client in StateIdle. Call Join to connect.
func NewClient(cfg ClientConfig) *Client {
	if cfg.Connector == nil {
		cfg.Connector = DefaultConnector{}
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	l := cfg.Listener
	if l == nil {
		l = NopListener{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	deltaLis, hasDelta := l.(DeltaListener)
	connLis, _ := l.(ConnectionStateListener)
	customLis, _ := l.(CustomEventListener)
	c := &Client{
		cfg:           cfg,
		store:         NewCallStateStore(),
		listener:      l,
		deltaLis:      deltaLis,
		connLis:       connLis,
		customLis:     customLis,
		wantSnap:      hasStateSnapshotConsumer(l, hasDelta),
		closedDone:    make(chan struct{}),
		reconnectWake: make(chan struct{}, 1),
		state:         StateIdle,
		activeURL:     cfg.URL,
		backoff:       cfg.ReconnectBackoff,
		ctx:           ctx,
		cancel:        cancel,
	}
	c.dispatchCond = sync.NewCond(&c.mu)
	return c
}

func hasStateSnapshotConsumer(l Listener, isDelta bool) bool {
	if isDelta {
		return false
	}
	switch l.(type) {
	case nil, NopListener, *NopListener:
		return false
	default:
		return true
	}
}

func (c *Client) closeStateLocked(code piccolopb.CloseCode) bool {
	if c.state == StateClosed {
		return false
	}
	c.winCloseCode = code
	c.transitionLocked(StateClosed)
	return true
}

func (c *Client) flushTransitions() {
	if c.connLis == nil {
		return
	}
	c.mu.Lock()
	if c.connFlushing || c.closedNotified {
		c.mu.Unlock()
		return
	}
	if c.transitionHead >= len(c.pendingTransitions) && !c.closePending {
		c.mu.Unlock()
		return
	}
	c.connFlushing = true
	c.flushGID = currentGID()
	for c.transitionHead < len(c.pendingTransitions) && !c.closedNotified {
		t := c.pendingTransitions[c.transitionHead]
		c.transitionHead++
		if c.transitionHead >= len(c.pendingTransitions) {
			c.transitionHead = 0
			c.pendingTransitions = c.pendingTransitions[:0]
		}
		c.mu.Unlock()
		c.connLis.OnConnectionStateChanged(t.from, t.to)
		c.mu.Lock()
	}
	c.connFlushing = false
	c.flushGID = 0
	if c.closePending && !c.closedNotified && !c.inDispatch {
		c.closePending = false
		c.inDispatch = true
		c.dispatchGID = currentGID()
		c.closedNotified = true
		code := c.winCloseCode
		c.transitionHead = 0
		c.pendingTransitions = nil
		c.mu.Unlock()
		c.listener.OnClosed(code)
		c.mu.Lock()
		close(c.closedDone)
		c.inDispatch = false
		c.dispatchGID = 0
		c.dispatchCond.Broadcast()
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
}

func (c *Client) dispatchCallState(lnk *clientLink, cs *piccolopb.CallState) (committed, epochChanged bool) {
	if !c.beginDispatch(lnk) {
		return false, false
	}
	if c.deltaLis != nil {
		var res ApplyResult
		var delta CallStateDelta
		res, epochChanged, delta = c.store.ApplyWithDelta(cs)
		committed = res == ApplyCommitted
		if committed {
			c.deltaLis.OnStateDelta(delta)
		}
	} else {
		committed, epochChanged = c.store.Apply(cs)
		if committed {
			if c.wantSnap {
				c.listener.OnStateChanged(c.store.Snapshot())
			}
		}
	}
	c.endDispatch()
	return committed, epochChanged
}

func (c *Client) beginDispatch(lnk *clientLink) bool {
	c.mu.Lock()
	for c.inDispatch {
		c.dispatchCond.Wait()
	}
	if c.state == StateClosed || c.closedNotified || (lnk != nil && c.lnk != lnk) {
		c.mu.Unlock()
		return false
	}
	c.inDispatch = true
	c.dispatchGID = currentGID()
	c.mu.Unlock()
	return true
}

func (c *Client) finishCloseNotifyLocked() {
	c.closedNotified = true
	code := c.winCloseCode
	c.transitionHead = 0
	c.pendingTransitions = nil
	c.mu.Unlock()
	c.listener.OnClosed(code)
	c.mu.Lock()
	close(c.closedDone)
}

func (c *Client) endDispatch() {
	c.mu.Lock()
	if c.closePending && !c.closedNotified {
		if c.connFlushing {
			// Active transition drainer will flush remaining transitions and emit OnClosed.
			c.inDispatch = false
			c.dispatchGID = 0
			c.dispatchCond.Broadcast()
			c.mu.Unlock()
			return
		}
		c.closePending = false
		c.mu.Unlock()
		c.flushTransitions()
		c.mu.Lock()
		if !c.closedNotified {
			if c.connFlushing {
				c.closePending = true
			} else {
				c.finishCloseNotifyLocked()
			}
		}
		c.inDispatch = false
		c.dispatchGID = 0
		c.dispatchCond.Broadcast()
		c.mu.Unlock()
		return
	}
	c.inDispatch = false
	c.dispatchGID = 0
	c.dispatchCond.Broadcast()
	c.mu.Unlock()
}

func (c *Client) emitClose() {
	c.mu.Lock()
	if c.closedNotified {
		c.mu.Unlock()
		return
	}
	if c.inDispatch || c.connFlushing {
		c.closePending = true
		done := c.closedDone
		self := c.isCallbackGoroutineLocked(currentGID())
		c.mu.Unlock()
		if self {
			return
		}
		// Wait for the active callback goroutine to finish and invoke OnClosed.
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-done:
			timer.Stop()
		case <-timer.C:
		}
		return
	}
	c.inDispatch = true
	c.dispatchGID = currentGID()
	c.mu.Unlock()
	c.flushTransitions()
	c.mu.Lock()
	if !c.closedNotified {
		if c.connFlushing {
			c.closePending = true
		} else {
			c.finishCloseNotifyLocked()
		}
	}
	c.inDispatch = false
	c.dispatchGID = 0
	c.dispatchCond.Broadcast()
	c.mu.Unlock()
}

// State returns the current ClientState.
func (c *Client) State() ClientState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// MediaCapable reports whether the active link supports QUIC media datagrams.
func (c *Client) MediaCapable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lnk != nil && c.lnk.media != nil && c.state != StateClosed
}

// Generation returns the committed attachment generation of the active link
// (0 before attach). Failed handover attempts never advance it.
func (c *Client) Generation() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attachGen
}

// MaxDatagramSize returns the maximum QUIC datagram payload size currently
// permitted by the active QUIC link, or 0 when not connected over QUIC.
func (c *Client) MaxDatagramSize() int {
	c.mu.Lock()
	lnk := c.lnk
	closed := c.state == StateClosed
	c.mu.Unlock()
	if closed || lnk == nil || lnk.media == nil {
		return 0
	}
	return lnk.media.MaxDatagramSize()
}

// Snapshot returns the latest committed materialized CallSnapshot.
func (c *Client) Snapshot() CallSnapshot { return c.store.Snapshot() }

// ResolveSSRC maps an inbound RTP or RTX SSRC to its materialized track route.
func (c *Client) ResolveSSRC(ssrc uint32) (TrackRoute, bool) {
	if r, ok := c.store.ResolveSSRC(ssrc); ok {
		return r, true
	}
	if !c.drainingActive.Load() {
		return TrackRoute{}, false
	}
	c.mu.Lock()
	rs := c.drainingRoutes
	has := c.drainingLnk != nil
	c.mu.Unlock()
	if !has {
		return TrackRoute{}, false
	}
	return rs.resolveSSRC(ssrc)
}

// ResolveSSRCMedia maps an inbound (ssrc, payloadType) pair to its full media
// route classification with zero heap allocations.
func (c *Client) ResolveSSRCMedia(ssrc uint32, payloadType uint8) (ResolvedMediaRoute, bool) {
	if r, ok := c.store.ResolveSSRCMedia(ssrc, payloadType); ok {
		return r, true
	}
	if !c.drainingActive.Load() {
		return ResolvedMediaRoute{}, false
	}
	c.mu.Lock()
	rs := c.drainingRoutes
	has := c.drainingLnk != nil
	c.mu.Unlock()
	if !has {
		return ResolvedMediaRoute{}, false
	}
	return rs.resolveMedia(ssrc, payloadType)
}

// InboundTrack looks up a downlink receiver slot binding by receiver_id.
func (c *Client) InboundTrack(receiverID uint32) (InboundTrackView, bool) {
	return c.store.InboundTrack(receiverID)
}

// InboundTracks returns all active downlink receiver bindings sorted by receiver_id.
func (c *Client) InboundTracks() []InboundTrackView { return c.store.InboundTracks() }

// SetMediaSink attaches or replaces the consumer for inbound RTP/RTCP datagrams.
func (c *Client) SetMediaSink(s quicmedia.Sink) {
	c.mu.Lock()
	c.mediaSink = s
	c.mu.Unlock()
}

// SendRTP sends one outbound RTP packet on FlowRTP when connected over QUIC.
// During a brief same-session hitless handover overlap it also bicasts the first
// few packets on the draining link so remote listeners see zero gap.
func (c *Client) SendRTP(pkt []byte) bool {
	c.mu.Lock()
	lnk := c.lnk
	var drain *clientLink
	if c.drainingLnk != nil && c.overlapBicastLeft > 0 {
		c.overlapBicastLeft--
		drain = c.drainingLnk
	}
	c.mu.Unlock()
	ok := lnk != nil && lnk.media != nil && lnk.media.SendRTP(pkt)
	if drain != nil && drain.media != nil {
		if drain.media.SendRTP(pkt) {
			ok = true
		}
	}
	return ok
}

func (c *Client) detachDrainingLocked() (*clientLink, *time.Timer) {
	old := c.drainingLnk
	t := c.drainingTimer
	c.drainingLnk = nil
	c.drainingGen = 0
	c.drainingStart = time.Time{}
	c.drainingTimer = nil
	c.drainingRoutes = routeSnapshot{}
	c.drainingActive.Store(false)
	c.overlapNewRTP.Store(0)
	c.overlapBicastLeft = 0
	return old, t
}

func (c *Client) retireDrainingIfCurrent(expected *clientLink) {
	c.mu.Lock()
	if expected != nil && c.drainingLnk != expected {
		c.mu.Unlock()
		return
	}
	old, t := c.detachDrainingLocked()
	c.mu.Unlock()
	if t != nil {
		t.Stop()
	}
	if old != nil {
		old.stopMedia()
		c.retireLink(old, piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	}
}

func (c *Client) maybeRetireDrainingOnRTP(activeLnk *clientLink) {
	c.mu.Lock()
	if c.lnk != activeLnk || c.drainingLnk == nil {
		c.mu.Unlock()
		return
	}
	elapsed := time.Since(c.drainingStart)
	if elapsed < minHandoverOverlapGrace {
		c.mu.Unlock()
		return
	}
	old, t := c.detachDrainingLocked()
	c.mu.Unlock()
	if t != nil {
		t.Stop()
	}
	if old != nil {
		old.stopMedia()
		c.retireLink(old, piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	}
}

// SendRTCP sends one outbound compound RTCP packet on FlowRTCP when connected over QUIC.
func (c *Client) SendRTCP(pkt []byte) bool {
	c.mu.Lock()
	lnk := c.lnk
	c.mu.Unlock()
	return lnk != nil && lnk.media != nil && lnk.media.SendRTCP(pkt)
}

// SendStats encodes and sends a QST1 report on FlowStats when connected over QUIC.
func (c *Client) SendStats(r quicmedia.StatsReport) error {
	c.mu.Lock()
	lnk := c.lnk
	c.mu.Unlock()
	if lnk == nil || lnk.media == nil {
		return ErrUnavailable
	}
	return lnk.media.SendStats(r)
}

// SendEvent sends a reliable CustomEvent ([FrameClientEvent][u8 name_len][name][data]).
// Payloads <= MaxCustomEventSingleData (4 KiB) travel on Stream 0. Larger payloads up to
// MaxCustomEventData (256 KiB) travel on a dedicated QUIC uni-stream when available, or as
// <= 4 KiB FrameFragment (0x30) wire chunks over TCP/WSS.
func (c *Client) SendEvent(ctx context.Context, name string, data []byte) error {
	if err := ValidateCustomEvent(name, data, true); err != nil {
		return err
	}
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return ErrClosed
	}
	lnk := c.lnk
	c.mu.Unlock()
	if lnk == nil {
		return ErrUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := EncodeCustomEventInto(nil, FrameClientEvent, name, data)
	if err != nil {
		return err
	}
	if len(data) <= MaxCustomEventSingleData {
		err := lnk.fc.WriteFrame(ctx, raw)
		if err != nil && !errors.Is(err, ErrInvalid) {
			c.retireAndReconnect(lnk)
		}
		return err
	}
	if lnk.qc != nil {
		if err := WriteUniFrame(ctx, lnk.qc, raw); err != nil {
			if !errors.Is(err, ErrInvalid) && ctx.Err() == nil && lnk.qc.Context().Err() != nil {
				c.retireAndReconnect(lnk)
			}
			return err
		}
		return nil
	}
	// One fragment sequence at a time per link: interleaved sequences from concurrent
	// senders would exceed the peer's MaxInflightFragments/MaxInflightFragmentBytes bounds.
	lnk.fragMu.Lock()
	defer lnk.fragMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	frags, err := SplitWireFragments(raw, MaxTunnelFragmentPayload, func() uint32 {
		return lnk.customMsgID.Add(1)
	})
	if err != nil {
		return err
	}
	// Once chunk 0 is on the wire the peer holds a partial reassembly that only the
	// final chunk or a link reset releases, so the remaining chunks ignore caller
	// cancellation (bounded by UniStreamReadTimeout overall) and any failure
	// retires the link instead of leaking a reassembly slot on the peer.
	if err := lnk.fc.WriteFrame(ctx, frags[0]); err != nil {
		if !errors.Is(err, ErrInvalid) {
			c.retireAndReconnect(lnk)
		}
		return err
	}
	wctx, wcancel := context.WithTimeout(context.WithoutCancel(ctx), UniStreamReadTimeout)
	defer wcancel()
	for _, fr := range frags[1:] {
		if err := lnk.fc.WriteFrame(wctx, fr); err != nil {
			c.retireAndReconnect(lnk)
			return err
		}
	}
	return nil
}

// SendUnreliableEvent sends a best-effort CustomEvent over FlowEphemeral as raw
// [u8 name_len][name][data] (no proto wrapper, no chunking).
func (c *Client) SendUnreliableEvent(name string, data []byte) bool {
	if ValidateCustomEvent(name, data, false) != nil {
		return false
	}
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return false
	}
	lnk := c.lnk
	c.mu.Unlock()
	if lnk == nil || lnk.media == nil {
		return false
	}
	var stackBuf [1 + MaxCustomEventName + MaxUnreliableCustomEventData]byte
	raw, err := EncodeCustomEventPayloadInto(stackBuf[:0], name, data, false)
	if err != nil {
		return false
	}
	return lnk.media.SendEphemeral(raw)
}

func (c *Client) transitionLocked(to ClientState) bool {
	if !validClientTransition(c.state, to) {
		return false
	}
	from := c.state
	c.state = to
	if c.connLis != nil && from != to && !c.closedNotified {
		c.pendingTransitions = append(c.pendingTransitions, stateTransition{from: from, to: to})
	}
	return true
}

// Join performs the initial cold Attach(Join) and starts the event loop.
// Only valid from StateIdle.
func (c *Client) Join(ctx context.Context) error {
	c.mu.Lock()
	if c.state != StateIdle {
		c.mu.Unlock()
		return ErrInvalid
	}
	c.transitionLocked(StateConnecting)
	c.attempt++
	ownerAttempt := c.attempt
	c.mu.Unlock()
	c.flushTransitions()
	if c.isClosedOrLostOwnership(ownerAttempt) {
		return ErrClosed
	}

	joinCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer func() {
		stop()
		cancel()
	}()

	err := c.attachWithRetry(joinCtx, c.cfg.URL, nil, true, 0, true, true, ownerAttempt)
	if err != nil {
		if c.State() == StateClosed {
			return ErrClosed
		}
		code, _ := closeCodeAndAction(err)
		c.finishClose(code)
		return err
	}
	return nil
}

func cloneTracks(tracks []*piccolopb.Track) []*piccolopb.Track {
	if len(tracks) == 0 {
		return nil
	}
	out := make([]*piccolopb.Track, len(tracks))
	for i, tr := range tracks {
		if tr != nil {
			out[i] = proto.Clone(tr).(*piccolopb.Track)
		}
	}
	return out
}

func cloneSubs(subs []*piccolopb.TrackSubscription) []*piccolopb.TrackSubscription {
	if len(subs) == 0 {
		return nil
	}
	out := make([]*piccolopb.TrackSubscription, len(subs))
	for i, s := range subs {
		if s != nil {
			out[i] = proto.Clone(s).(*piccolopb.TrackSubscription)
		}
	}
	return out
}

var dummyAttachToken [2048]byte

func (c *Client) installLink(
	lnk *clientLink,
	att *piccolopb.Attached,
	staged []*piccolopb.CallState,
	stagedOverflow bool,
	attachedTracksRev uint64,
	activeURL string,
	expectedLnk *clientLink,
	expectedHandoverID uint64,
	ownerAttempt uint64,
) (*clientLink, string, bool) {
	c.mu.Lock()
	if c.state == StateClosed || c.attempt != ownerAttempt {
		c.mu.Unlock()
		lnk.closeNonBlocking()
		return nil, "", false
	}
	if expectedHandoverID != 0 {
		if c.state != StateHandover || c.handoverID != expectedHandoverID || (!c.sourceDead && c.lnk != expectedLnk) {
			c.mu.Unlock()
			lnk.closeNonBlocking()
			return nil, "", false
		}
	} else if c.state != StateConnecting && c.state != StateReconnecting {
		c.mu.Unlock()
		lnk.closeNonBlocking()
		return nil, "", false
	}
	old := c.lnk
	oldSessionID := c.sessionID
	oldGen := c.attachGen
	sameSession := oldSessionID != "" && att.SessionId != "" && att.SessionId == oldSessionID
	overlapDur := effectiveHandoverOverlap(c.cfg.HandoverOverlap)
	useOverlap := expectedHandoverID != 0 && sameSession && overlapDur > 0 && old != nil && old.media != nil && lnk.media != nil
	prevDrain, prevDrainTimer := c.detachDrainingLocked()
	if old != nil && !useOverlap {
		old.stopMedia()
	}
	c.lnk = lnk
	c.sourceDead = false
	c.handoverTarget = ""
	c.migCancel = nil
	if activeURL != "" {
		c.activeURL = activeURL
	}
	effectiveURL := c.activeURL
	c.sessionID = att.SessionId
	if tok := att.SessionUpdate.GetResumeToken(); len(tok) > 0 {
		c.resume = append([]byte(nil), tok...)
	} else {
		c.resume = append([]byte(nil), att.ResumeToken...)
	}
	c.lastSentValid = false
	c.lastSentWireSubs = nil
	gen := lnk.gen
	c.attachGen = gen
	c.attachedAt = time.Now()
	c.transitionLocked(StateAttached)
	prevEpoch := c.store.Epoch()
	epochChanged := prevEpoch != 0 && att.Epoch != 0 && att.Epoch != prevEpoch
	sessionChanged := oldSessionID != "" && att.SessionId != "" && att.SessionId != oldSessionID
	if c.subsSet && c.subsEpoch != 0 && att.Epoch != 0 && c.subsEpoch != att.Epoch {
		epochChanged = true
	}
	if (epochChanged || sessionChanged) && c.subsSet {
		c.subsNeedRemap = true
	}
	var oldRoutes routeSnapshot
	if useOverlap {
		oldRoutes = c.store.snapshotRoutes()
		c.drainingLnk = old
		c.drainingGen = oldGen
		c.drainingStart = time.Now()
		c.drainingRoutes = oldRoutes
		c.overlapNewRTP.Store(0)
		c.overlapBicastLeft = handoverUplinkBicast
		c.drainingActive.Store(true)
		drainingRef := old
		c.drainingTimer = time.AfterFunc(overlapDur, func() {
			c.retireDrainingIfCurrent(drainingRef)
		})
	}
	c.mu.Unlock()
	if prevDrainTimer != nil {
		prevDrainTimer.Stop()
	}
	if prevDrain != nil {
		prevDrain.stopMedia()
		c.retireLink(prevDrain, piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	}
	c.flushTransitions()

	cleanupAborted := func() {
		lnk.closeNonBlocking()
		if useOverlap && old != nil {
			c.mu.Lock()
			var dOld *clientLink
			var dTimer *time.Timer
			if c.drainingLnk == old {
				dOld, dTimer = c.detachDrainingLocked()
			}
			c.mu.Unlock()
			if dTimer != nil {
				dTimer.Stop()
			}
			if dOld != nil {
				dOld.closeNonBlocking()
			}
		} else if old != nil {
			old.closeNonBlocking()
		}
	}

	// Commit routing state and emit OnAttached/OnSessionUpdate/staged CallState
	// serialized with OnClosed and BEFORE enabling the new media sink.
	if !c.beginDispatch(lnk) {
		cleanupAborted()
		return nil, "", false
	}
	c.store.ApplyAttachedSession(att.Epoch, att.SessionId, att.SessionUpdate.GetInboundTracks())
	if stagedOverflow {
		c.store.MarkResyncNeeded()
	}
	c.listener.OnAttached(AttachedInfo{
		SessionID:         att.SessionId,
		SelfParticipantID: att.SelfParticipantId,
		Epoch:             att.Epoch,
		StartedAtUnix:     att.StartedAtUnix,
		E2EEEnabled:       att.E2EeEnabled,
		Generation:        gen,
		URL:               effectiveURL,
		MediaCapable:      lnk.media != nil,
		SessionUpdate:     att.SessionUpdate,
	})
	c.endDispatch()

	if att.SessionUpdate != nil {
		if !c.beginDispatch(lnk) {
			cleanupAborted()
			return nil, "", false
		}
		c.listener.OnSessionUpdate(att.SessionUpdate)
		c.endDispatch()
	}

	var stagedRemap bool
	for _, cs := range staged {
		committed, csEpochChanged := c.dispatchCallState(lnk, cs)
		if committed {
			if c.remapSubsOnCommit(lnk, csEpochChanged, c.store.Epoch()) {
				stagedRemap = true
			}
		}
	}

	c.mu.Lock()
	if c.state == StateClosed || c.lnk != lnk {
		c.mu.Unlock()
		cleanupAborted()
		return nil, "", false
	}
	// Enable inbound media only after routing state and staged snapshots are committed.
	if lnk.media != nil {
		lnk.media.SetSink(clientMediaBridge{c: c, lnk: lnk, gen: gen}, gen)
	}
	lnk.readStarted.Store(true)
	c.wg.Add(1)
	if lnk.qc != nil {
		c.wg.Add(1)
	}
	c.mu.Unlock()

	go c.readLoop(lnk)
	if lnk.qc != nil {
		go c.acceptUniStreams(lnk)
	}
	c.reconcileDesired(c.ctx, lnk, attachedTracksRev, stagedRemap)
	if useOverlap {
		return nil, oldSessionID, true
	}
	return old, oldSessionID, true
}

// remapSubsOnCommit reconciles declarative subscription intents against a freshly
// committed CallState snapshot or delta. It:
//   - preserves unresolved session_id intents across snapshots and epoch changes,
//   - retries unresolved intents and auto-rebinds same-epoch track replacements on deltas,
//   - preserves numeric-only intents only when their originEpoch matches newEpoch,
//   - keeps the existing desired slice untouched if the remapped Subscribe frame
//     would exceed MaxMessageBytes.
//
// Returns true when resolved wire subscriptions may need transmission.
func (c *Client) remapSubsOnCommit(lnk *clientLink, epochChanged bool, newEpoch uint32) bool {
	if newEpoch == 0 {
		return false
	}
	storeEpoch, hasSnap, resync := c.store.stateMeta()
	if storeEpoch != newEpoch {
		return false
	}
	c.mu.Lock()
	if !c.subsSet || c.state == StateClosed || (lnk != nil && c.lnk != lnk) {
		c.mu.Unlock()
		return false
	}
	fullRemap := epochChanged || c.subsNeedRemap
	rev := c.subsRev
	intents := append([]desiredSub(nil), c.subs...)
	if !fullRemap {
		needsWork := false
		for _, d := range intents {
			if d.sub == nil {
				continue
			}
			if d.sessionID == "" ||
				(d.trackType == piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED && d.sub.TrackId != 0) ||
				(d.sessionID != "" && (d.sub.ParticipantId == 0 || d.sub.TrackId == 0 || d.trackType != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED)) {
				needsWork = true
				break
			}
		}
		if !needsWork {
			c.mu.Unlock()
			return false
		}
	}
	c.mu.Unlock()

	if !fullRemap {
		canResolve := hasSnap && !resync
		changed := false
		resolvedChanged := false
		next := make([]desiredSub, len(intents))
		wire := make([]*piccolopb.TrackSubscription, 0, len(intents))
		for i, d := range intents {
			if d.sub == nil {
				next[i] = d
				continue
			}
			sid := d.sessionID
			tt := d.trackType
			origEp := d.originEpoch
			sub := proto.Clone(d.sub).(*piccolopb.TrackSubscription)

			if sid == "" && sub.ParticipantId != 0 {
				if p, ok := c.store.Participant(sub.ParticipantId); ok && p.SessionID != "" {
					sid = p.SessionID
					origEp = 0
					changed = true
				}
			}
			if tt == piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED && sub.TrackId != 0 && sub.ParticipantId != 0 {
				if p, ok := c.store.Participant(sub.ParticipantId); ok {
					if ftt := findTrackType(p.Tracks, sub.TrackId); ftt != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
						tt = ftt
						changed = true
					}
				}
			}
			if canResolve && sid != "" {
				if sub.ParticipantId == 0 || sub.TrackId == 0 {
					if p, ok := c.store.ParticipantBySession(sid); ok {
						rtid, rtt := resolveTrackOnParticipant(p, sub.TrackId, tt)
						if rtid != 0 {
							sub.ParticipantId = p.ParticipantID
							sub.TrackId = rtid
							sub.SessionId = ""
							sub.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
							tt = rtt
							origEp = 0
							changed = true
							resolvedChanged = true
						}
					}
				} else if tt != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
					// Same-epoch track replacement: if the bound track_id disappeared from
					// the publisher's TrackList, rebind to the replacement of the same
					// track_type (or park track_id = 0 until republished).
					if p, ok := c.store.ParticipantBySession(sid); ok && (p.hasTrackList || len(p.Tracks) > 0) {
						found := false
						for _, tr := range p.Tracks {
							if tr != nil && tr.TrackId == sub.TrackId {
								found = true
								break
							}
						}
						if !found {
							newTID, newTT := resolveTrackOnParticipant(p, 0, tt)
							if newTID != 0 {
								sub.ParticipantId = p.ParticipantID
								sub.TrackId = newTID
								tt = newTT
							} else {
								sub.TrackId = 0
							}
							changed = true
							resolvedChanged = true
						}
					}
				}
			}
			next[i] = desiredSub{sessionID: sid, trackType: tt, originEpoch: origEp, sub: sub}
			if sub.ParticipantId != 0 && sub.TrackId != 0 {
				wire = append(wire, sub)
			}
		}
		if !changed {
			return false
		}
		if resolvedChanged {
			if TypedFrameSize(&piccolopb.Subscribe{Subscriptions: wire}) > MaxMessageBytes {
				return false
			}
		}
		c.mu.Lock()
		if c.subsRev == rev && c.state != StateClosed && (lnk == nil || c.lnk == lnk) {
			c.subs = next
			c.subsRev++
			if resolvedChanged {
				c.subsEpoch = newEpoch
			}
		}
		c.mu.Unlock()
		return resolvedChanged
	}

	if !hasSnap || resync {
		return false
	}
	kept := make([]desiredSub, 0, len(intents))
	wire := make([]*piccolopb.TrackSubscription, 0, len(intents))
	for _, d := range intents {
		if d.sub == nil {
			continue
		}
		if d.sessionID == "" {
			if d.originEpoch == newEpoch && d.sub.ParticipantId != 0 && d.sub.TrackId != 0 {
				kept = append(kept, d)
				wire = append(wire, d.sub)
			}
			continue
		}
		p, ok := c.store.ParticipantBySession(d.sessionID)
		if !ok {
			kept = append(kept, d.unresolved())
			continue
		}
		rtid, rtt := resolveTrackOnParticipant(p, d.sub.TrackId, d.trackType)
		if rtid == 0 {
			kept = append(kept, d.unresolved())
			continue
		}
		sc := proto.Clone(d.sub).(*piccolopb.TrackSubscription)
		sc.ParticipantId = p.ParticipantID
		sc.TrackId = rtid
		sc.SessionId = ""
		sc.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
		kept = append(kept, desiredSub{
			sessionID:   d.sessionID,
			trackType:   rtt,
			originEpoch: 0,
			sub:         sc,
		})
		wire = append(wire, sc)
	}
	if TypedFrameSize(&piccolopb.Subscribe{Subscriptions: wire}) > MaxMessageBytes {
		return false
	}
	c.mu.Lock()
	if c.subsRev == rev && c.state != StateClosed && (lnk == nil || c.lnk == lnk) {
		if epochChanged {
			c.lastSentValid = false
			c.lastSentWireSubs = nil
		}
		c.subs = kept
		c.subsEpoch = newEpoch
		c.subsRev++
		c.subsNeedRemap = false
	}
	c.mu.Unlock()
	return true
}

func (c *Client) resolveDesiredSubs(desired []desiredSub, remapBySession bool) (wire []*piccolopb.TrackSubscription, remapped []desiredSub) {
	if len(desired) == 0 {
		return nil, nil
	}
	wire = make([]*piccolopb.TrackSubscription, 0, len(desired))
	if remapBySession {
		remapped = make([]desiredSub, 0, len(desired))
	}
	for _, d := range desired {
		if d.sub == nil {
			continue
		}
		if !remapBySession {
			if d.sub.ParticipantId != 0 && d.sub.TrackId != 0 {
				sc := proto.Clone(d.sub).(*piccolopb.TrackSubscription)
				sc.SessionId = ""
				sc.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
				wire = append(wire, sc)
				continue
			}
			if d.sessionID != "" {
				if p, ok := c.store.ParticipantBySession(d.sessionID); ok {
					resolvedTrackID, _ := resolveTrackOnParticipant(p, d.sub.TrackId, d.trackType)
					if resolvedTrackID != 0 {
						sc := proto.Clone(d.sub).(*piccolopb.TrackSubscription)
						sc.ParticipantId = p.ParticipantID
						sc.TrackId = resolvedTrackID
						sc.SessionId = ""
						sc.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
						wire = append(wire, sc)
						continue
					}
				}
			}
			continue
		}
		if d.sessionID == "" {
			if d.originEpoch != 0 && d.originEpoch == c.store.Epoch() && d.sub.ParticipantId != 0 && d.sub.TrackId != 0 {
				sc := proto.Clone(d.sub).(*piccolopb.TrackSubscription)
				sc.SessionId = ""
				sc.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
				wire = append(wire, sc)
				remapped = append(remapped, desiredSub{
					originEpoch: d.originEpoch,
					sub:         proto.Clone(sc).(*piccolopb.TrackSubscription),
				})
			}
			continue
		}
		p, ok := c.store.ParticipantBySession(d.sessionID)
		if !ok {
			// Preserve unresolved session_id intent across epoch changes.
			remapped = append(remapped, d.unresolved())
			continue
		}
		resolvedTrackID, tt := resolveTrackOnParticipant(p, d.sub.TrackId, d.trackType)
		if resolvedTrackID == 0 {
			remapped = append(remapped, d.unresolved())
			continue
		}
		sc := proto.Clone(d.sub).(*piccolopb.TrackSubscription)
		sc.ParticipantId = p.ParticipantID
		sc.TrackId = resolvedTrackID
		sc.SessionId = ""
		sc.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
		wire = append(wire, sc)
		remapped = append(remapped, desiredSub{
			sessionID:   d.sessionID,
			trackType:   tt,
			originEpoch: 0,
			sub:         proto.Clone(sc).(*piccolopb.TrackSubscription),
		})
	}
	return wire, remapped
}

func (c *Client) allInboundBound(subs []*piccolopb.TrackSubscription) bool {
	if len(subs) == 0 {
		return c.store.inboundEmpty()
	}
	for _, s := range subs {
		if s == nil || s.ParticipantId == 0 || s.TrackId == 0 {
			return false
		}
		if !c.store.HasInboundTrack(s.ParticipantId, s.TrackId) {
			return false
		}
	}
	return true
}

func (c *Client) buildAttachSubscribeLocked(resumeEpoch uint32) (*piccolopb.Subscribe, uint64) {
	if !c.subsSet {
		return nil, c.userSubsRev
	}
	if len(c.subs) == 0 {
		return &piccolopb.Subscribe{}, c.userSubsRev
	}
	out := make([]*piccolopb.TrackSubscription, 0, len(c.subs))
	for _, d := range c.subs {
		if d.sub == nil {
			continue
		}
		if d.sessionID != "" {
			sc := proto.Clone(d.sub).(*piccolopb.TrackSubscription)
			// Never send an old numeric participant_id alongside session_id on Attach.
			sc.ParticipantId = 0
			sc.SessionId = d.sessionID
			sc.TrackType = d.trackType
			out = append(out, sc)
			continue
		}
		if resumeEpoch != 0 && d.originEpoch == resumeEpoch && d.sub.ParticipantId != 0 {
			sc := proto.Clone(d.sub).(*piccolopb.TrackSubscription)
			sc.SessionId = ""
			sc.TrackType = piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED
			out = append(out, sc)
		}
	}
	if len(out) == 0 {
		return nil, 0
	}
	return &piccolopb.Subscribe{Subscriptions: out}, c.userSubsRev
}

func (c *Client) retireAndReconnect(lnk *clientLink) {
	c.mu.Lock()
	stillCurrent := c.lnk == lnk && c.state != StateClosed
	if stillCurrent {
		c.wg.Add(1)
	}
	c.mu.Unlock()
	if stillCurrent {
		go func() {
			defer c.wg.Done()
			c.reconnect(lnk, piccolopb.CloseCode_CLOSE_CODE_UNAVAILABLE)
		}()
	}
}

func (c *Client) reconcileDesired(ctx context.Context, lnk *clientLink, attachedTracksRev uint64, remapHint bool) {
	lnk.pubSubMu.Lock()
	defer lnk.pubSubMu.Unlock()
	curEpoch := c.store.Epoch()
	c.mu.Lock()
	if c.lnk != lnk || c.state == StateClosed {
		c.mu.Unlock()
		return
	}
	needPub := c.tracksRev > attachedTracksRev
	tracks := c.tracks
	needSub := c.subsSet && !c.subsNeedRemap
	remap := remapHint && c.subsEpoch != 0 && curEpoch != 0 && c.subsEpoch != curEpoch
	if attachedTracksRev == ^uint64(0) && !remap && !remapHint {
		needSub = false
	}
	var desired []desiredSub
	var subsRev uint64
	var userSubsRev uint64
	var lastSentValid bool
	var lastSentWire []*piccolopb.TrackSubscription
	if needSub {
		desired = append([]desiredSub(nil), c.subs...)
		subsRev = c.subsRev
		userSubsRev = c.userSubsRev
		lastSentValid = c.lastSentValid
		lastSentWire = c.lastSentWireSubs
	}
	c.mu.Unlock()

	if needPub {
		if err := ctx.Err(); err != nil {
			return
		}
		if err := c.sendTyped(ctx, lnk, FramePublish, &piccolopb.Publish{Tracks: tracks}); err != nil {
			if !errors.Is(err, ErrInvalid) {
				c.retireAndReconnect(lnk)
			}
			return
		}
	}
	if needSub {
		subs, remapped := c.resolveDesiredSubs(desired, remap)
		subMsg := &piccolopb.Subscribe{Subscriptions: subs}
		if TypedFrameSize(subMsg) > MaxMessageBytes {
			// Remapped varint widths can exceed MaxMessageBytes; do not persist
			// the unsendable slice or retire a healthy link.
			return
		}
		if remap {
			newEpoch := c.store.Epoch()
			c.mu.Lock()
			if c.subsRev == subsRev {
				c.subs = remapped
				c.subsEpoch = newEpoch
				c.subsRev++
				subsRev = c.subsRev
				c.lastSentValid = false
				c.lastSentWireSubs = nil
				lastSentValid = false
				lastSentWire = nil
			}
			c.mu.Unlock()
		}
		if lnk.attachSentSubs && userSubsRev == lnk.attachedSubsRev && c.allInboundBound(subs) {
			return
		}
		if len(subs) == 0 && c.store.inboundEmpty() {
			return
		}
		if lastSentValid && wireSubsEqual(lastSentWire, subs) {
			return
		}
		if err := ctx.Err(); err != nil {
			return
		}
		if err := c.sendTyped(ctx, lnk, FrameSubscribe, subMsg); err != nil {
			if !errors.Is(err, ErrInvalid) {
				c.retireAndReconnect(lnk)
			}
			return
		}
		sentCopy := cloneSubs(subs)
		c.mu.Lock()
		if c.lnk == lnk && c.subsRev == subsRev {
			c.lastSentWireSubs = sentCopy
			c.lastSentValid = true
		}
		c.mu.Unlock()
	}
}

func (c *Client) validatePublishSize(tracks []*piccolopb.Track) error {
	if sz := TypedFrameSize(&piccolopb.Publish{Tracks: tracks}); sz > MaxMessageBytes {
		return fmt.Errorf("%w: publish size %d exceeds %d", ErrInvalid, sz, MaxMessageBytes)
	}
	var activeTracks *piccolopb.TrackList
	if len(tracks) > 0 {
		activeTracks = &piccolopb.TrackList{Tracks: tracks}
	}
	attMsg := &piccolopb.Attach{
		Mode: &piccolopb.Attach_Join{Join: &piccolopb.Join{
			Token:            dummyAttachToken[:],
			CallCid:          c.cfg.CallCID,
			UnifiedSessionId: c.cfg.UnifiedSessionID,
			ClientDetails:    c.cfg.ClientDetails,
		}},
		Generation:      1<<31 - 1,
		IncludeMetadata: c.cfg.IncludeMetadata,
		E2Ee:            c.cfg.E2EE,
		Codecs:          c.cfg.Codecs,
		ActiveTracks:    activeTracks,
	}
	if sz := TypedFrameSize(attMsg); sz > MaxMessageBytes {
		return fmt.Errorf("%w: publish tracks with attach frame (%d bytes) exceed %d", ErrInvalid, sz, MaxMessageBytes)
	}
	return nil
}

// Publish declaratively replaces the client's desired uplink track set.
func (c *Client) Publish(ctx context.Context, tracks []*piccolopb.Track) error {
	cp := cloneTracks(tracks)
	if err := c.validatePublishSize(cp); err != nil {
		return err
	}
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.tracks = cp
	c.tracksSet = true
	c.tracksRev++
	lnk := c.lnk
	c.mu.Unlock()
	if lnk == nil {
		return nil
	}
	lnk.pubSubMu.Lock()
	defer lnk.pubSubMu.Unlock()
	c.mu.Lock()
	latest := c.tracks
	isCurrent := c.lnk == lnk && c.state != StateClosed
	c.mu.Unlock()
	if !isCurrent {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := c.sendTyped(ctx, lnk, FramePublish, &piccolopb.Publish{Tracks: latest})
	if err != nil && !errors.Is(err, ErrInvalid) {
		c.retireAndReconnect(lnk)
	}
	return err
}

// Subscribe declaratively replaces the desired video/screenshare subscription set.
func (c *Client) Subscribe(ctx context.Context, subs []*piccolopb.TrackSubscription) error {
	cp := cloneSubs(subs)
	if len(cp) > maxSubscriptions {
		return fmt.Errorf("%w: subscribe count %d exceeds %d", ErrInvalid, len(cp), maxSubscriptions)
	}
	for i, s := range cp {
		if s == nil {
			return fmt.Errorf("%w: subscription[%d] is nil", ErrInvalid, i)
		}
		if s.ParticipantId == 0 && s.SessionId == "" {
			return fmt.Errorf("%w: subscription[%d] requires participant_id or session_id", ErrInvalid, i)
		}
		if s.TrackId == 0 && s.TrackType == piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
			return fmt.Errorf("%w: subscription[%d] requires track_id or track_type", ErrInvalid, i)
		}
		if len(s.SessionId) > maxSubSessionIDBytes || !utf8.ValidString(s.SessionId) {
			return fmt.Errorf("%w: subscription[%d] invalid session_id", ErrInvalid, i)
		}
		if len(s.Rid) > maxSubRidBytes || !utf8.ValidString(s.Rid) {
			return fmt.Errorf("%w: subscription[%d] invalid rid", ErrInvalid, i)
		}
	}
	if sz := TypedFrameSize(&piccolopb.Subscribe{Subscriptions: cp}); sz > MaxMessageBytes {
		return fmt.Errorf("%w: subscribe size %d exceeds %d", ErrInvalid, sz, MaxMessageBytes)
	}
	curEpoch, hasSnap, resync := c.store.stateMeta()
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return ErrClosed
	}
	inCrossEpochGap := c.subsNeedRemap || (c.subsSet && c.subsEpoch != 0 && curEpoch != c.subsEpoch)
	prevIntents := c.subs
	c.mu.Unlock()

	desired := make([]desiredSub, len(cp))
	wireCount := 0
	for i, s := range cp {
		var prevMatch *desiredSub
		if inCrossEpochGap && s.ParticipantId != 0 {
			for j := range prevIntents {
				p := &prevIntents[j]
				if p.sub != nil && p.sub.ParticipantId == s.ParticipantId && p.sub.TrackId == s.TrackId && p.sessionID != "" {
					prevMatch = p
					break
				}
			}
			if prevMatch == nil {
				for j := range prevIntents {
					p := &prevIntents[j]
					if p.sub != nil && p.sub.ParticipantId == s.ParticipantId && p.sessionID != "" {
						prevMatch = p
						break
					}
				}
			}
		}
		sessID := s.SessionId
		var p ParticipantView
		var hasP bool
		if s.ParticipantId != 0 {
			p, hasP = c.store.Participant(s.ParticipantId)
		}
		if sessID == "" {
			if hasSnap && !resync {
				if hasP && p.SessionID != "" {
					sessID = p.SessionID
				} else if prevMatch != nil {
					sessID = prevMatch.sessionID
				}
			} else if prevMatch != nil {
				sessID = prevMatch.sessionID
			} else if hasP {
				sessID = p.SessionID
			}
		}
		tt := s.TrackType
		if tt == piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
			if hasSnap && !resync {
				if hasP && s.TrackId != 0 {
					tt = findTrackType(p.Tracks, s.TrackId)
				}
				if tt == piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED && prevMatch != nil {
					tt = prevMatch.trackType
				}
			} else if prevMatch != nil {
				tt = prevMatch.trackType
			} else if hasP && s.TrackId != 0 {
				tt = findTrackType(p.Tracks, s.TrackId)
			}
		}
		resolvedPID := s.ParticipantId
		resolvedTID := s.TrackId
		if hasSnap && !resync && sessID != "" && resolvedPID == 0 {
			if ps, ok := c.store.ParticipantBySession(sessID); ok {
				tid, rtt := resolveTrackOnParticipant(ps, resolvedTID, tt)
				if tid != 0 {
					resolvedPID = ps.ParticipantID
					resolvedTID = tid
					tt = rtt
				}
			}
		} else if hasSnap && !resync && resolvedPID != 0 && resolvedTID == 0 && tt != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
			if hasP {
				tid, rtt := resolveTrackOnParticipant(p, 0, tt)
				if tid != 0 {
					resolvedTID = tid
					tt = rtt
				}
			}
		} else if inCrossEpochGap && sessID != "" && hasSnap && !resync {
			if ps, ok := c.store.ParticipantBySession(sessID); ok {
				tid, rtt := resolveTrackOnParticipant(ps, resolvedTID, tt)
				if tid != 0 {
					resolvedPID = ps.ParticipantID
					resolvedTID = tid
					tt = rtt
				} else {
					resolvedPID = 0
				}
			}
		}
		compact := &piccolopb.TrackSubscription{
			ParticipantId: resolvedPID,
			TrackId:       resolvedTID,
			Rid:           s.Rid,
			Width:         s.Width,
			Height:        s.Height,
			MaxFps:        s.MaxFps,
		}
		if resolvedPID != 0 && resolvedTID != 0 {
			wireCount++
		}
		var originEpoch uint32
		if sessID == "" {
			originEpoch = curEpoch
		}
		desired[i] = desiredSub{sessionID: sessID, trackType: tt, originEpoch: originEpoch, sub: compact}
	}
	hasUnresolved := len(cp) > 0 && wireCount < len(cp)

	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.subs = desired
	c.subsRev++
	sendRev := c.subsRev
	c.userSubsRev++
	c.subsSet = true
	c.lastSentValid = false
	c.lastSentWireSubs = nil
	if hasUnresolved {
		c.subsNeedRemap = true
	} else {
		c.subsEpoch = curEpoch
		c.subsNeedRemap = false
	}
	lnk := c.lnk
	c.mu.Unlock()
	if lnk == nil || hasUnresolved {
		return nil
	}
	lnk.pubSubMu.Lock()
	defer lnk.pubSubMu.Unlock()
	c.mu.Lock()
	latest := append([]desiredSub(nil), c.subs...)
	isCurrent := c.lnk == lnk && c.state != StateClosed && !c.subsNeedRemap && c.subsRev == sendRev
	c.mu.Unlock()
	if !isCurrent {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	wire, _ := c.resolveDesiredSubs(latest, false)
	err := c.sendTyped(ctx, lnk, FrameSubscribe, &piccolopb.Subscribe{Subscriptions: wire})
	if err != nil {
		if !errors.Is(err, ErrInvalid) {
			c.retireAndReconnect(lnk)
		}
		return err
	}
	sentCopy := cloneSubs(wire)
	c.mu.Lock()
	if c.lnk == lnk && c.subsRev == sendRev {
		c.lastSentWireSubs = sentCopy
		c.lastSentValid = true
	}
	c.mu.Unlock()
	return nil
}

func (c *Client) sendTyped(ctx context.Context, lnk *clientLink, frameType byte, m vtMessage) error {
	var stackBuf [512]byte
	raw, err := MarshalTypedFrameInto(stackBuf[:0], frameType, m)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return lnk.fc.WriteFrame(ctx, raw)
}

func (c *Client) readLoop(lnk *clientLink) {
	defer c.wg.Done()
	defer close(lnk.readDone)
	assembler := NewWireFragmentAssembler(MaxCustomEventWireBytes, FrameServerEvent)
	defer assembler.Reset()
	rxBuf := make([]byte, 0, initialRxBufCap)
	for {
		b, err := lnk.fc.ReadFrame(c.ctx, trimRxBuf(rxBuf))
		if err != nil {
			c.mu.Lock()
			isCurrent := c.lnk == lnk && c.state != StateClosed
			c.mu.Unlock()
			if !isCurrent {
				return
			}
			c.reconnect(lnk, piccolopb.CloseCode_CLOSE_CODE_UNAVAILABLE)
			return
		}
		rxBuf = b
		if len(b) == 0 {
			continue
		}
		c.mu.Lock()
		isCurrent := c.lnk == lnk && c.state != StateClosed
		c.mu.Unlock()
		if !isCurrent {
			continue
		}
		switch b[0] {
		case FrameCallState:
			cs := &piccolopb.CallState{}
			if cs.UnmarshalVT(b[1:]) != nil {
				continue
			}
			committed, epochChanged := c.dispatchCallState(lnk, cs)
			if committed {
				if c.remapSubsOnCommit(lnk, epochChanged, c.store.Epoch()) {
					c.reconcileDesired(c.ctx, lnk, ^uint64(0), true)
				}
			}
		case FrameSessionUpdate:
			upd := &piccolopb.SessionUpdate{}
			if upd.UnmarshalVT(b[1:]) != nil {
				continue
			}
			if !c.beginDispatch(lnk) {
				continue
			}
			if len(upd.ResumeToken) > 0 {
				c.mu.Lock()
				if c.lnk == lnk && c.state != StateClosed {
					c.resume = append([]byte(nil), upd.ResumeToken...)
				}
				c.mu.Unlock()
			}
			if upd.InboundTracks != nil {
				c.store.ApplyInboundTracks(0, upd.InboundTracks)
			}
			c.listener.OnSessionUpdate(upd)
			c.endDispatch()
		case FrameServerEvent:
			if len(b[1:]) > 1+MaxCustomEventName+MaxCustomEventSingleData {
				continue
			}
			c.dispatchCustomEvent(lnk, b[1:], MaxCustomEventSingleData)
		case FrameFragment:
			if lnk.qc != nil {
				// 0x30 is a TCP/WSS-only envelope; QUIC carries large events on uni-streams.
				continue
			}
			full, fErr := assembler.Push(b[1:])
			if fErr != nil || len(full) == 0 || full[0] != FrameServerEvent {
				continue
			}
			c.dispatchCustomEvent(lnk, full[1:], MaxCustomEventData)
		case FrameMigrate:
			mig := &piccolopb.Migrate{}
			if mig.UnmarshalVT(b[1:]) == nil {
				c.handleMigrate(lnk, mig)
			}
		case FrameServerClose:
			cl := &piccolopb.Close{}
			if cl.UnmarshalVT(b[1:]) != nil {
				continue
			}
			code := cl.GetCode()
			switch ActionForCloseCode(code) {
			case CloseTerminal:
				if code == piccolopb.CloseCode_CLOSE_CODE_REPLACED {
					// Atomically decide handover source retirement vs terminal REPLACED under c.mu.
					c.reconnect(lnk, code)
					return
				}
				c.finishCloseIfCurrent(lnk, code)
				return
			case CloseRefreshToken, CloseRetryBackoff:
				c.reconnect(lnk, code)
				return
			}
		}
	}
}

func (c *Client) dispatchCustomEvent(lnk *clientLink, payload []byte, maxData int) {
	if c.customLis == nil {
		return
	}
	ce, err := DecodeCustomEvent(payload, true)
	if err != nil || len(ce.Data) > maxData {
		return
	}
	if !c.beginDispatch(lnk) {
		return
	}
	c.customLis.OnCustomEvent(ce)
	c.endDispatch()
}

func (c *Client) acceptUniStreams(lnk *clientLink) {
	defer c.wg.Done()
	sem := make(chan struct{}, MaxIncomingUniStreams)
	var innerWG sync.WaitGroup
	defer innerWG.Wait()
	for {
		st, err := lnk.qc.AcceptUniStream(c.ctx)
		if err != nil {
			return
		}
		c.mu.Lock()
		isCurrent := c.lnk == lnk && c.state != StateClosed
		c.mu.Unlock()
		if !isCurrent {
			st.CancelRead(0)
			return
		}
		select {
		case sem <- struct{}{}:
		default:
			st.CancelRead(0)
			continue
		}
		innerWG.Add(1)
		go func(rs *quic.ReceiveStream) {
			defer innerWG.Done()
			raw, rErr := ReadUniFrame(c.ctx, rs, MaxUniStreamMessageBytes)
			// Release stream slot before invoking user callback so QUIC stream credit
			// restored at EOF cannot starve subsequent valid uni-streams.
			<-sem
			if rErr != nil || len(raw) == 0 || raw[0] != FrameServerEvent {
				return
			}
			c.dispatchCustomEvent(lnk, raw[1:], MaxCustomEventData)
		}(st)
	}
}

// Leave detaches the inbound sink, optionally sends a FINAL QST1 report on Flow 2
// before stopping media, sends Close(LEAVE), waits briefly for the peer to close
// the stream (up to 200ms), and shuts down without calling media.Wait() so it
// never deadlocks if invoked from a Listener or MediaSink callback.
func (c *Client) Leave(ctx context.Context, finalStats *quicmedia.StatsReport) error {
	gid := currentGID()
	c.mu.Lock()
	if c.state == StateClosed {
		if c.isCallbackGoroutineLocked(gid) {
			if !c.closedNotified {
				c.closePending = true
			}
			c.mu.Unlock()
			return nil
		}
		done := c.closedDone
		c.mu.Unlock()
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-done:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		return nil
	}
	inCallback := c.isCallbackGoroutineLocked(gid)
	c.closeStateLocked(piccolopb.CloseCode_CLOSE_CODE_LEAVE)
	lnk := c.lnk
	c.lnk = nil
	draining, drainingTimer := c.detachDrainingLocked()
	c.mediaSink = nil
	migCancel := c.migCancel
	c.migCancel = nil
	c.mu.Unlock()

	if drainingTimer != nil {
		drainingTimer.Stop()
	}
	if draining != nil {
		draining.closeNonBlocking()
	}
	if migCancel != nil {
		migCancel()
	}

	var finalErr error
	if lnk != nil {
		lnk.detachMedia()
		if finalStats != nil && lnk.media != nil {
			if len(finalStats.Tracks) > quicmedia.MaxStatsTracks {
				finalErr = quicmedia.ErrInvalidStats
			} else {
				fs := *finalStats
				fs.Final = true
				if len(finalStats.Tracks) > 0 {
					tracks := make([]quicmedia.TrackRxStats, len(finalStats.Tracks))
					copy(tracks, finalStats.Tracks)
					fs.Tracks = tracks
				} else {
					fs.Tracks = nil
				}
				finalDone := make(chan error, 1)
				go func() {
					finalDone <- lnk.media.SendStats(fs)
				}()
				finalTimer := time.NewTimer(200 * time.Millisecond)
				select {
				case finalErr = <-finalDone:
					finalTimer.Stop()
				case <-ctx.Done():
					finalTimer.Stop()
					finalErr = ctx.Err()
				case <-finalTimer.C:
					finalErr = context.DeadlineExceeded
				}
			}
		}
		shutdownDeadline := time.Now().Add(200 * time.Millisecond)
		if ctx.Err() == nil {
			if rem := time.Until(shutdownDeadline); rem > 0 {
				closeCtx, closeCancel := context.WithTimeout(ctx, rem)
				_ = c.sendTyped(closeCtx, lnk, FrameClientClose, &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_LEAVE})
				closeCancel()
			}
		}
		if !inCallback && lnk.readStarted.Load() && ctx.Err() == nil {
			if rem := time.Until(shutdownDeadline); rem > 0 {
				timer := time.NewTimer(rem)
				select {
				case <-lnk.readDone:
					timer.Stop()
				case <-ctx.Done():
					timer.Stop()
				case <-timer.C:
				}
			}
		}
		lnk.closeNonBlocking()
		c.cancel()
		if !inCallback {
			if rem := time.Until(shutdownDeadline); rem > 0 && ctx.Err() == nil {
				done := make(chan struct{})
				go func() {
					c.wg.Wait()
					close(done)
				}()
				timer := time.NewTimer(rem)
				select {
				case <-done:
					timer.Stop()
				case <-ctx.Done():
					timer.Stop()
				case <-timer.C:
				}
			}
		}
	} else {
		c.cancel()
		if !inCallback {
			done := make(chan struct{})
			go func() {
				c.wg.Wait()
				close(done)
			}()
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-done:
				timer.Stop()
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}
	c.emitClose()
	return finalErr
}

func (c *Client) finishCloseIfCurrent(expectedLnk *clientLink, code piccolopb.CloseCode) {
	c.mu.Lock()
	if expectedLnk != nil && c.drainingLnk == expectedLnk {
		old, t := c.detachDrainingLocked()
		c.mu.Unlock()
		if t != nil {
			t.Stop()
		}
		if old != nil {
			old.closeNonBlocking()
		}
		return
	}
	if expectedLnk != nil && c.lnk != expectedLnk {
		c.mu.Unlock()
		return
	}
	if !c.closeStateLocked(code) {
		c.mu.Unlock()
		return
	}
	lnk := c.lnk
	c.lnk = nil
	draining, drainingTimer := c.detachDrainingLocked()
	c.mediaSink = nil
	migCancel := c.migCancel
	c.migCancel = nil
	c.mu.Unlock()

	if drainingTimer != nil {
		drainingTimer.Stop()
	}
	if draining != nil {
		draining.closeNonBlocking()
	}
	if migCancel != nil {
		migCancel()
	}
	c.cancel()
	if lnk != nil {
		lnk.closeNonBlocking()
	}
	c.emitClose()
}

func (c *Client) finishClose(code piccolopb.CloseCode) {
	c.finishCloseIfCurrent(nil, code)
}
