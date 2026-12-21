package signalv2

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

// ClientState is the explicit Signal v2 client finite state machine.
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
	StateVersion      uint32
	StartedAtUnix     uint32
	E2EEEnabled       bool
	Generation        uint32
	Directives        *signalv2pb.Directives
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

// Listener receives Signal v2 events. OnAttached, OnStateChanged, OnDirectives,
// and OnClosed are delivered reliably in order; OnLiveState is ephemeral and may
// drop stale ticks under loss (never out of order). Embed NopListener to
// implement only the callbacks you need.
type Listener interface {
	OnAttached(info AttachedInfo)
	OnStateChanged(snap CallSnapshot)
	OnDirectives(dir *signalv2pb.Directives)
	OnLiveState(act *signalv2pb.LiveState)
	OnClosed(code signalv2pb.CloseCode)
}

// NopListener is an embeddable no-op Listener implementation.
type NopListener struct{}

func (NopListener) OnAttached(AttachedInfo)             {}
func (NopListener) OnStateChanged(CallSnapshot)         {}
func (NopListener) OnDirectives(*signalv2pb.Directives) {}
func (NopListener) OnLiveState(*signalv2pb.LiveState)   {}
func (NopListener) OnClosed(signalv2pb.CloseCode)       {}

// DefaultConnector dials QUIC (ALPN "stream-sfu-v2"), then TLS/TCP (ALPN "stream-sfu-v2"),
// then binary WSS (ALPN "http/1.1" on WSPath) on the same host:port.
type DefaultConnector struct {
	TLS    *tls.Config
	WSPath string // default "/signal/v2"
}

func parseConnectorTarget(target, defaultWSPath string) (hostPort, host, wsURL string, wsOnly bool, err error) {
	if target == "" {
		return "", "", "", false, fmt.Errorf("%w: empty target", ErrInvalid)
	}
	if strings.Contains(target, "://") {
		u, parseErr := url.Parse(target)
		if parseErr != nil || u.Host == "" {
			return "", "", "", false, fmt.Errorf("%w: invalid target URL %q", ErrInvalid, target)
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "ws" && scheme != "wss" {
			return "", "", "", false, fmt.Errorf("%w: unsupported scheme %q", ErrInvalid, u.Scheme)
		}
		host = u.Hostname()
		if host == "" {
			return "", "", "", false, fmt.Errorf("%w: missing host in %q", ErrInvalid, target)
		}
		port := u.Port()
		if port == "" {
			if scheme == "ws" {
				port = "80"
			} else {
				port = "443"
			}
		}
		return net.JoinHostPort(host, port), host, target, scheme == "ws", nil
	}
	if strings.ContainsAny(target, " \t\r\n/?#\\") {
		return "", "", "", false, fmt.Errorf("%w: invalid target host:port %q", ErrInvalid, target)
	}
	h, p, splitErr := net.SplitHostPort(target)
	if splitErr != nil || h == "" || p == "" {
		return "", "", "", false, fmt.Errorf("%w: invalid target host:port %q", ErrInvalid, target)
	}
	hostPort = net.JoinHostPort(h, p)
	path := defaultWSPath
	if path == "" {
		path = "/signal/v2"
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return hostPort, h, "wss://" + hostPort + path, false, nil
}

func isValidMigrateURL(cfgURL, migURL string) bool {
	if migURL == "" || !strings.Contains(migURL, "://") {
		return true
	}
	u, err := url.Parse(migURL)
	if err != nil || u.Host == "" || u.Hostname() == "" {
		return false
	}
	switch strings.ToLower(u.Scheme) {
	case "wss":
		return true
	case "ws":
		return strings.HasPrefix(strings.ToLower(cfgURL), "ws://")
	default:
		return false
	}
}

// Connect attempts QUIC, then TLS/TCP, then WSS fallback against target (host:port or ws/wss URL).
func (d DefaultConnector) Connect(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	hostPort, host, wsURL, wsOnly, err := parseConnectorTarget(target, d.WSPath)
	if err != nil {
		return nil, nil, err
	}
	tlsCfg := CloneTLS(d.TLS)
	if tlsCfg.ServerName == "" && host != "" {
		tlsCfg.ServerName = host
	}

	attemptTimeout := 2 * time.Second
	wsTimeout := 5 * time.Second
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl) / 3; rem > 0 && rem < attemptTimeout {
			attemptTimeout = rem
		}
		wsTimeout = 0
	}

	dialWS := func() (ReliableConn, *quicmedia.Conn, error) {
		wCtx := ctx
		var cancel context.CancelFunc
		if wsTimeout > 0 {
			wCtx, cancel = context.WithTimeout(ctx, wsTimeout)
			defer cancel()
		}
		cc, wErr := DialWS(wCtx, wsURL, tlsCfg)
		if wErr != nil {
			return nil, nil, wErr
		}
		return cc.ReliableConn(), nil, nil
	}

	if wsOnly {
		return dialWS()
	}

	qCtx, qCancel := context.WithTimeout(ctx, attemptTimeout)
	cc, qc, err := DialQUIC(qCtx, hostPort, tlsCfg)
	qCancel()
	if err == nil {
		return cc.ReliableConn(), qcMediaConn(qc), nil
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}

	tCtx, tCancel := context.WithTimeout(ctx, attemptTimeout)
	cc, err = DialTCP(tCtx, hostPort, tlsCfg)
	tCancel()
	if err == nil {
		return cc.ReliableConn(), nil, nil
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}

	return dialWS()
}

func qcMediaConn(qc *quic.Conn) *quicmedia.Conn {
	if qc == nil || !qc.ConnectionState().SupportsDatagrams.Remote {
		return nil
	}
	return quicmedia.NewConn(qc)
}

// ClientConfig configures a high-level Signal v2 Client.
type ClientConfig struct {
	URL              string
	CallCID          string
	UnifiedSessionID string
	ClientDetails    *signalv2pb.ClientDetails
	Codecs           []signalv2pb.CodecId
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
}

type desiredSub struct {
	sessionID string
	sub       *signalv2pb.TrackSubscription
}

type clientLink struct {
	fc          ReliableConn
	media       *quicmedia.Conn
	pubSubMu    sync.Mutex
	readDone    chan struct{}
	readStarted atomic.Bool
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

func (b clientMediaBridge) currentSink() quicmedia.Sink {
	b.c.mu.Lock()
	if b.c.lnk != b.lnk || b.c.state == StateClosed || b.c.attachGen != b.gen {
		b.c.mu.Unlock()
		return nil
	}
	s := b.c.mediaSink
	b.c.mu.Unlock()
	return s
}

func (b clientMediaBridge) OnRTP(pkt []byte) {
	if s := b.currentSink(); s != nil {
		s.OnRTP(pkt)
	}
}

func (b clientMediaBridge) OnRTCP(pkts []rtcp.Packet) {
	if s := b.currentSink(); s != nil {
		s.OnRTCP(pkts)
	}
}

func (b clientMediaBridge) OnStats(snap quicmedia.StatsSnapshot) {
	if s := b.currentSink(); s != nil {
		s.OnStats(snap)
	}
}

func (b clientMediaBridge) OnEphemeral(frame []byte) {
	b.c.mu.Lock()
	active := b.c.lnk == b.lnk && b.c.state != StateClosed && b.c.attachGen == b.gen
	b.c.mu.Unlock()
	if !active {
		return
	}
	ev, err := UnmarshalEvent(frame)
	if err != nil {
		return
	}
	if act := ev.GetLiveState(); act != nil {
		b.c.deliverLiveState(b.lnk, act)
	}
}

// Client manages the full Signal v2 client lifecycle behind one handle:
// connect/fallback, materialized CallState, declarative Publish/Subscribe,
// QUIC Flow 0–3 media forwarding, automatic reconnect/token refresh, and
// make-before-break Migrate handover with rollback on target failure.
type Client struct {
	cfg      ClientConfig
	store    *CallStateStore
	listener Listener

	liveMu sync.Mutex // serializes LiveState seq comparison and OnLiveState delivery

	mu               sync.Mutex
	dispatchCond     *sync.Cond
	inDispatch       bool
	closedNotified   bool
	closePending     bool
	closePendingCode signalv2pb.CloseCode
	closedDone       chan struct{}

	state          ClientState
	gen            uint32
	attachGen      uint32
	attempt        uint64
	activeURL      string
	sessionID      string
	resume         []byte
	lnk            *clientLink
	migCancel      context.CancelFunc
	handoverID     uint64
	handoverTarget string
	sourceDead     bool
	attachedAt     time.Time
	backoff        time.Duration
	mediaSink      quicmedia.Sink
	tracks         []*signalv2pb.Track
	tracksRev      uint64
	subs           []desiredSub
	subsEpoch      uint32
	subsSet        bool
	subsNeedRemap  bool
	hasLiveSeq     bool
	lastLiveSeq    uint32
	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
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
	c := &Client{
		cfg:        cfg,
		store:      NewCallStateStore(),
		listener:   l,
		closedDone: make(chan struct{}),
		state:      StateIdle,
		activeURL:  cfg.URL,
		backoff:    cfg.ReconnectBackoff,
		ctx:        ctx,
		cancel:     cancel,
	}
	c.dispatchCond = sync.NewCond(&c.mu)
	return c
}

func (c *Client) hasStateListener() bool {
	switch c.listener.(type) {
	case nil, NopListener, *NopListener:
		return false
	default:
		return true
	}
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
	c.mu.Unlock()
	return true
}

func (c *Client) endDispatch() {
	c.mu.Lock()
	if c.closePending && !c.closedNotified {
		c.closedNotified = true
		code := c.closePendingCode
		c.closePending = false
		c.mu.Unlock()
		c.listener.OnClosed(code)
		c.mu.Lock()
		c.inDispatch = false
		close(c.closedDone)
		c.dispatchCond.Broadcast()
		c.mu.Unlock()
		return
	}
	c.inDispatch = false
	c.dispatchCond.Broadcast()
	c.mu.Unlock()
}

func (c *Client) emitClose(code signalv2pb.CloseCode) {
	c.mu.Lock()
	if c.closedNotified {
		c.mu.Unlock()
		return
	}
	if c.inDispatch {
		if !c.closePending {
			c.closePending = true
			c.closePendingCode = code
		}
		done := c.closedDone
		c.mu.Unlock()
		// Wait briefly for an external concurrent callback to finish and invoke OnClosed.
		// Bounded so a callback that calls Leave() on its own goroutine never deadlocks.
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-done:
			timer.Stop()
		case <-timer.C:
		}
		return
	}
	c.closedNotified = true
	c.inDispatch = true
	c.mu.Unlock()
	c.listener.OnClosed(code)
	c.mu.Lock()
	c.inDispatch = false
	close(c.closedDone)
	c.dispatchCond.Broadcast()
	c.mu.Unlock()
}

// State returns the current ClientState.
func (c *Client) State() ClientState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// Snapshot returns the latest committed materialized CallSnapshot.
func (c *Client) Snapshot() CallSnapshot { return c.store.Snapshot() }

// ResolveSSRC maps an inbound RTP or RTX SSRC to its materialized track route.
func (c *Client) ResolveSSRC(ssrc uint32) (TrackRoute, bool) { return c.store.ResolveSSRC(ssrc) }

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
func (c *Client) SendRTP(pkt []byte) bool {
	c.mu.Lock()
	lnk := c.lnk
	c.mu.Unlock()
	return lnk != nil && lnk.media != nil && lnk.media.SendRTP(pkt)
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

func (c *Client) transitionLocked(to ClientState) bool {
	if !validClientTransition(c.state, to) {
		return false
	}
	c.state = to
	return true
}

func (c *Client) deliverLiveState(lnk *clientLink, act *signalv2pb.LiveState) {
	if act == nil || act.Seq == 0 {
		return
	}
	c.liveMu.Lock()
	defer c.liveMu.Unlock()
	c.mu.Lock()
	if c.lnk != lnk || c.state == StateClosed {
		c.mu.Unlock()
		return
	}
	if c.hasLiveSeq && int32(act.Seq-c.lastLiveSeq) <= 0 {
		c.mu.Unlock()
		return
	}
	c.hasLiveSeq = true
	c.lastLiveSeq = act.Seq
	c.mu.Unlock()
	c.listener.OnLiveState(act)
}

// Join performs the initial cold Attach(Join) and starts the event loop.
// Only valid from StateIdle.
func (c *Client) Join(ctx context.Context) error {
	c.mu.Lock()
	if c.state != StateIdle {
		c.mu.Unlock()
		return ErrInvalid
	}
	c.state = StateConnecting
	c.attempt++
	ownerAttempt := c.attempt
	c.mu.Unlock()

	joinCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer func() {
		stop()
		cancel()
	}()

	err := c.attachWithRetry(joinCtx, c.cfg.URL, nil, true, true, ownerAttempt)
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

type closeErr struct{ code signalv2pb.CloseCode }

func (e closeErr) Error() string { return "signalv2: closed with " + e.code.String() }

func closeCodeAndAction(err error) (signalv2pb.CloseCode, CloseAction) {
	var ce closeErr
	if errors.As(err, &ce) {
		return ce.code, ActionForCloseCode(ce.code)
	}
	return signalv2pb.CloseCode_CLOSE_CODE_UNAVAILABLE, CloseRetryBackoff
}

func cloneTracks(tracks []*signalv2pb.Track) []*signalv2pb.Track {
	if len(tracks) == 0 {
		return nil
	}
	out := make([]*signalv2pb.Track, len(tracks))
	for i, tr := range tracks {
		if tr != nil {
			out[i] = proto.Clone(tr).(*signalv2pb.Track)
		}
	}
	return out
}

func cloneSubs(subs []*signalv2pb.TrackSubscription) []*signalv2pb.TrackSubscription {
	if len(subs) == 0 {
		return nil
	}
	out := make([]*signalv2pb.TrackSubscription, len(subs))
	for i, s := range subs {
		if s != nil {
			out[i] = proto.Clone(s).(*signalv2pb.TrackSubscription)
		}
	}
	return out
}

func (c *Client) dialAndAttach(
	ctx context.Context,
	target string,
	resumeTok []byte,
	joinTok []byte,
) (*clientLink, *signalv2pb.Attached, []*signalv2pb.CallState, bool, uint64, error) {
	fc, mc, err := c.cfg.Connector.Connect(ctx, target)
	if err != nil {
		return nil, nil, nil, false, 0, err
	}
	lnk := &clientLink{fc: fc, media: mc, readDone: make(chan struct{})}
	c.mu.Lock()
	c.gen++
	gen := c.gen
	tracks := c.tracks
	tracksRev := c.tracksRev
	c.mu.Unlock()

	var att *signalv2pb.Attach
	if len(joinTok) > 0 || len(resumeTok) == 0 {
		att = &signalv2pb.Attach{
			Mode: &signalv2pb.Attach_Join{Join: &signalv2pb.Join{
				Token:            joinTok,
				CallCid:          c.cfg.CallCID,
				UnifiedSessionId: c.cfg.UnifiedSessionID,
				ClientDetails:    c.cfg.ClientDetails,
			}},
			Generation:      gen,
			IncludeMetadata: c.cfg.IncludeMetadata,
			E2Ee:            c.cfg.E2EE,
			Codecs:          c.cfg.Codecs,
			ActiveTracks:    tracks,
		}
	} else {
		att = &signalv2pb.Attach{
			Mode: &signalv2pb.Attach_Resume{Resume: &signalv2pb.Resume{
				Token:        resumeTok,
				Epoch:        c.store.Epoch(),
				StateVersion: c.store.Version(),
			}},
			Generation:      gen,
			IncludeMetadata: c.cfg.IncludeMetadata,
			E2Ee:            c.cfg.E2EE,
			Codecs:          c.cfg.Codecs,
			ActiveTracks:    tracks,
		}
	}
	req := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Attach{Attach: att}}
	attached, staged, stagedOverflow, err := c.sendAttachAndWait(ctx, lnk, req)
	if err != nil {
		lnk.closeNonBlocking()
		return nil, nil, nil, false, 0, err
	}
	return lnk, attached, staged, stagedOverflow, tracksRev, nil
}

const (
	initialRxBufCap        = 4096
	maxRetainedRx          = 8192
	attachAttemptTimeout   = 10 * time.Second
	defaultMigrateDeadline = 10 * time.Second
	maxMigrateDeadline     = 30 * time.Second
	initialMigrateBackoff  = 150 * time.Millisecond
	maxMigrateBackoff      = 1200 * time.Millisecond
	stableAttachDuration   = 5 * time.Second
)

var dummyAttachToken [2048]byte

func trimRxBuf(b []byte) []byte {
	if cap(b) > maxRetainedRx {
		return make([]byte, 0, initialRxBufCap)
	}
	return b[:0]
}

func (c *Client) sendAttachAndWait(ctx context.Context, lnk *clientLink, req *signalv2pb.SfuRequest) (*signalv2pb.Attached, []*signalv2pb.CallState, bool, error) {
	var stackBuf [512]byte
	raw, err := MarshalFrameInto(stackBuf[:0], req)
	if err != nil {
		return nil, nil, false, err
	}
	if err := lnk.fc.WriteFrame(ctx, raw); err != nil {
		return nil, nil, false, err
	}
	rxBuf := make([]byte, 0, initialRxBufCap)
	var staged []*signalv2pb.CallState
	stagedBytes := 0
	stagedOverflow := false
	for {
		b, err := lnk.fc.ReadFrame(ctx, trimRxBuf(rxBuf))
		if err != nil {
			return nil, nil, false, err
		}
		rxBuf = b
		ev, err := UnmarshalEvent(b)
		if err != nil {
			return nil, nil, false, err
		}
		switch p := ev.Payload.(type) {
		case *signalv2pb.SfuEvent_Attached:
			return p.Attached, staged, stagedOverflow, nil
		case *signalv2pb.SfuEvent_Close:
			return nil, nil, false, closeErr{code: p.Close.GetCode()}
		case *signalv2pb.SfuEvent_CallState:
			if p.CallState == nil || stagedOverflow {
				continue
			}
			sz := p.CallState.SizeVT()
			if len(staged) >= maxPendingChunks || stagedBytes+sz > maxPendingBytes {
				staged = nil
				stagedBytes = 0
				stagedOverflow = true
				continue
			}
			staged = append(staged, proto.Clone(p.CallState).(*signalv2pb.CallState))
			stagedBytes += sz
		}
	}
}

func (c *Client) installLink(
	lnk *clientLink,
	att *signalv2pb.Attached,
	staged []*signalv2pb.CallState,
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
	if old != nil {
		old.stopMedia()
	}
	c.lnk = lnk
	c.sourceDead = false
	c.handoverTarget = ""
	c.migCancel = nil
	if activeURL != "" {
		c.activeURL = activeURL
	}
	c.sessionID = att.SessionId
	c.resume = append([]byte(nil), att.ResumeToken...)
	c.hasLiveSeq = false
	c.lastLiveSeq = 0
	gen := c.gen
	c.attachGen = gen
	c.attachedAt = time.Now()
	c.transitionLocked(StateAttached)
	prevEpoch := c.store.Epoch()
	c.mu.Unlock()

	cleanupAborted := func() {
		lnk.closeNonBlocking()
		if old != nil {
			old.closeNonBlocking()
		}
	}

	// Commit routing state and emit OnAttached/OnDirectives/staged CallState
	// serialized with OnClosed and BEFORE enabling the new media sink.
	if !c.beginDispatch(lnk) {
		cleanupAborted()
		return nil, "", false
	}
	c.store.ApplyAttachedSession(att.Epoch, att.SessionId, att.Directives.GetInboundTracks())
	if stagedOverflow {
		c.store.MarkResyncNeeded()
	}
	c.listener.OnAttached(AttachedInfo{
		SessionID:         att.SessionId,
		SelfParticipantID: att.SelfParticipantId,
		Epoch:             att.Epoch,
		StateVersion:      att.StateVersion,
		StartedAtUnix:     att.StartedAtUnix,
		E2EEEnabled:       att.E2EeEnabled,
		Generation:        gen,
		Directives:        att.Directives,
	})
	c.endDispatch()

	if att.Directives != nil {
		if !c.beginDispatch(lnk) {
			cleanupAborted()
			return nil, "", false
		}
		c.listener.OnDirectives(att.Directives)
		c.endDispatch()
	}

	for _, cs := range staged {
		if !c.beginDispatch(lnk) {
			cleanupAborted()
			return nil, "", false
		}
		if committed, _ := c.store.Apply(cs); committed {
			c.backfillSubSessions(att.Epoch)
			if c.hasStateListener() {
				c.listener.OnStateChanged(c.store.Snapshot())
			}
		}
		c.endDispatch()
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
	epochChanged := prevEpoch != 0 && att.Epoch != 0 && att.Epoch != prevEpoch
	if epochChanged && c.subsSet {
		c.subsNeedRemap = true
	}
	lnk.readStarted.Store(true)
	c.wg.Add(1)
	c.mu.Unlock()

	go c.readLoop(lnk)
	c.reconcileDesired(c.ctx, lnk, attachedTracksRev, epochChanged)
	return old, oldSessionID, true
}

func (c *Client) backfillSubSessions(epoch uint32) {
	if epoch == 0 {
		return
	}
	c.mu.Lock()
	if !c.subsSet || (c.subsEpoch != 0 && c.subsEpoch != epoch) {
		c.mu.Unlock()
		return
	}
	subs := c.subs
	c.subsEpoch = epoch
	c.mu.Unlock()
	for i := range subs {
		if subs[i].sessionID == "" && subs[i].sub != nil && subs[i].sub.ParticipantId != 0 {
			if p, ok := c.store.Participant(subs[i].sub.ParticipantId); ok && p.SessionID != "" {
				c.mu.Lock()
				if i < len(c.subs) && c.subs[i].sub == subs[i].sub && c.subs[i].sessionID == "" {
					c.subs[i].sessionID = p.SessionID
				}
				c.mu.Unlock()
			}
		}
	}
}

func (c *Client) resolveDesiredSubs(desired []desiredSub, remapBySession bool) []*signalv2pb.TrackSubscription {
	if len(desired) == 0 {
		return nil
	}
	out := make([]*signalv2pb.TrackSubscription, 0, len(desired))
	for _, d := range desired {
		if d.sub == nil {
			continue
		}
		if !remapBySession {
			out = append(out, proto.Clone(d.sub).(*signalv2pb.TrackSubscription))
			continue
		}
		if d.sessionID == "" {
			continue
		}
		p, ok := c.store.ParticipantBySession(d.sessionID)
		if !ok {
			continue
		}
		sc := proto.Clone(d.sub).(*signalv2pb.TrackSubscription)
		sc.ParticipantId = p.ParticipantID
		out = append(out, sc)
	}
	return out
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
			c.reconnect(signalv2pb.CloseCode_CLOSE_CODE_UNAVAILABLE)
		}()
	}
}

func (c *Client) reconcileDesired(ctx context.Context, lnk *clientLink, attachedTracksRev uint64, epochChanged bool) {
	lnk.pubSubMu.Lock()
	defer lnk.pubSubMu.Unlock()
	c.mu.Lock()
	if c.lnk != lnk || c.state == StateClosed {
		c.mu.Unlock()
		return
	}
	needPub := c.tracksRev > attachedTracksRev
	tracks := c.tracks
	needSub := c.subsSet && !c.subsNeedRemap
	remap := epochChanged
	var desired []desiredSub
	if needSub {
		desired = append([]desiredSub(nil), c.subs...)
		if epochChanged {
			c.subsEpoch = c.store.Epoch()
		}
	}
	c.mu.Unlock()

	if needPub {
		if err := c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
			Publish: &signalv2pb.Publish{Tracks: tracks},
		}}); err != nil {
			if ctx.Err() == nil {
				c.retireAndReconnect(lnk)
			}
			return
		}
	}
	if needSub {
		subs := c.resolveDesiredSubs(desired, remap)
		if err := c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
			Subscribe: &signalv2pb.Subscribe{Subscriptions: subs},
		}}); err != nil && ctx.Err() == nil {
			c.retireAndReconnect(lnk)
		}
	}
}

func (c *Client) validatePublishSize(tracks []*signalv2pb.Track) error {
	pubReq := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
		Publish: &signalv2pb.Publish{Tracks: tracks},
	}}
	if sz := pubReq.SizeVT(); sz > MaxMessageBytes {
		return fmt.Errorf("%w: publish size %d exceeds %d", ErrInvalid, sz, MaxMessageBytes)
	}
	attReq := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Attach{Attach: &signalv2pb.Attach{
		Mode: &signalv2pb.Attach_Join{Join: &signalv2pb.Join{
			Token:            dummyAttachToken[:],
			CallCid:          c.cfg.CallCID,
			UnifiedSessionId: c.cfg.UnifiedSessionID,
			ClientDetails:    c.cfg.ClientDetails,
		}},
		Generation:      1<<31 - 1,
		IncludeMetadata: c.cfg.IncludeMetadata,
		E2Ee:            c.cfg.E2EE,
		Codecs:          c.cfg.Codecs,
		ActiveTracks:    tracks,
	}}}
	if sz := attReq.SizeVT(); sz > MaxMessageBytes {
		return fmt.Errorf("%w: publish tracks with attach envelope (%d bytes) exceed %d", ErrInvalid, sz, MaxMessageBytes)
	}
	return nil
}

// Publish declaratively replaces the client's desired uplink track set.
func (c *Client) Publish(ctx context.Context, tracks []*signalv2pb.Track) error {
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
	err := c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
		Publish: &signalv2pb.Publish{Tracks: latest},
	}})
	if err != nil && ctx.Err() == nil {
		c.retireAndReconnect(lnk)
	}
	return err
}

// Subscribe declaratively replaces the desired video/screenshare subscription set.
func (c *Client) Subscribe(ctx context.Context, subs []*signalv2pb.TrackSubscription) error {
	cp := cloneSubs(subs)
	subReq := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
		Subscribe: &signalv2pb.Subscribe{Subscriptions: cp},
	}}
	if sz := subReq.SizeVT(); sz > MaxMessageBytes {
		return fmt.Errorf("%w: subscribe size %d exceeds %d", ErrInvalid, sz, MaxMessageBytes)
	}
	desired := make([]desiredSub, len(cp))
	for i, s := range cp {
		var sessID string
		if s != nil && s.ParticipantId != 0 {
			if p, ok := c.store.Participant(s.ParticipantId); ok {
				sessID = p.SessionID
			}
		}
		desired[i] = desiredSub{sessionID: sessID, sub: s}
	}
	curEpoch := c.store.Epoch()

	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.subs = desired
	c.subsEpoch = curEpoch
	c.subsSet = true
	c.subsNeedRemap = false
	lnk := c.lnk
	c.mu.Unlock()
	if lnk == nil {
		return nil
	}
	lnk.pubSubMu.Lock()
	defer lnk.pubSubMu.Unlock()
	c.mu.Lock()
	latest := c.subs
	isCurrent := c.lnk == lnk && c.state != StateClosed
	c.mu.Unlock()
	if !isCurrent {
		return nil
	}
	wire := c.resolveDesiredSubs(latest, false)
	err := c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
		Subscribe: &signalv2pb.Subscribe{Subscriptions: wire},
	}})
	if err != nil && ctx.Err() == nil {
		c.retireAndReconnect(lnk)
	}
	return err
}

func (c *Client) sendReq(ctx context.Context, lnk *clientLink, req *signalv2pb.SfuRequest) error {
	var stackBuf [512]byte
	raw, err := MarshalFrameInto(stackBuf[:0], req)
	if err != nil {
		return err
	}
	return lnk.fc.WriteFrame(ctx, raw)
}

func (c *Client) readLoop(lnk *clientLink) {
	defer c.wg.Done()
	defer close(lnk.readDone)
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
			c.reconnect(signalv2pb.CloseCode_CLOSE_CODE_UNAVAILABLE)
			return
		}
		rxBuf = b
		ev, err := UnmarshalEvent(b)
		if err != nil {
			continue
		}
		c.mu.Lock()
		isCurrent := c.lnk == lnk && c.state != StateClosed
		c.mu.Unlock()
		if !isCurrent {
			continue
		}
		switch p := ev.Payload.(type) {
		case *signalv2pb.SfuEvent_CallState:
			if !c.beginDispatch(lnk) {
				continue
			}
			committed, epochChanged := c.store.Apply(p.CallState)
			if committed {
				c.backfillSubSessions(c.store.Epoch())
				if c.hasStateListener() {
					c.listener.OnStateChanged(c.store.Snapshot())
				}
			}
			c.endDispatch()
			if committed && epochChanged {
				c.mu.Lock()
				c.subsNeedRemap = false
				c.mu.Unlock()
				c.reconcileDesired(c.ctx, lnk, ^uint64(0), true)
			} else if committed && p.CallState.GetIsSnapshot() {
				c.mu.Lock()
				needRemap := c.subsNeedRemap
				c.subsNeedRemap = false
				c.mu.Unlock()
				if needRemap {
					c.reconcileDesired(c.ctx, lnk, ^uint64(0), true)
				}
			}
		case *signalv2pb.SfuEvent_Directives:
			if p.Directives != nil {
				if !c.beginDispatch(lnk) {
					continue
				}
				if len(p.Directives.ResumeToken) > 0 {
					c.mu.Lock()
					if c.lnk == lnk && c.state != StateClosed {
						c.resume = append([]byte(nil), p.Directives.ResumeToken...)
					}
					c.mu.Unlock()
				}
				if p.Directives.InboundTracks != nil {
					c.store.ApplyInboundTracks(0, p.Directives.InboundTracks)
				}
				c.listener.OnDirectives(p.Directives)
				c.endDispatch()
			}
		case *signalv2pb.SfuEvent_LiveState:
			if p.LiveState != nil {
				c.deliverLiveState(lnk, p.LiveState)
			}
		case *signalv2pb.SfuEvent_Migrate:
			if p.Migrate != nil {
				c.handleMigrate(lnk, p.Migrate)
			}
		case *signalv2pb.SfuEvent_Close:
			code := p.Close.GetCode()
			switch ActionForCloseCode(code) {
			case CloseTerminal:
				c.finishClose(code)
				return
			case CloseRefreshToken, CloseRetryBackoff:
				c.reconnect(code)
				return
			}
		}
	}
}

func sameTargetHost(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	hpA, _, _, _, errA := parseConnectorTarget(a, "/signal/v2")
	hpB, _, _, _, errB := parseConnectorTarget(b, "/signal/v2")
	if errA != nil || errB != nil {
		return strings.EqualFold(a, b)
	}
	return strings.EqualFold(hpA, hpB)
}

// handleMigrate starts make-before-break candidate dial+attach in a background
// goroutine so the source readLoop continues processing KICKED/CALL_ENDED,
// state updates, and token rotations while the candidate connects.
// A newer valid Migrate supersedes any in-flight handover.
func (c *Client) handleMigrate(oldLnk *clientLink, mig *signalv2pb.Migrate) {
	c.mu.Lock()
	if c.lnk != oldLnk || c.state == StateClosed {
		c.mu.Unlock()
		return
	}
	activeURL := c.activeURL
	target := mig.Url
	if target == "" {
		target = activeURL
	}
	// Single upfront policy gate: reject invalid/downgraded URLs and blocked targets
	// before disturbing any active handover.
	if !isValidMigrateURL(activeURL, mig.Url) {
		c.mu.Unlock()
		return
	}
	if c.cfg.AllowMigrate != nil && !c.cfg.AllowMigrate(target) {
		c.mu.Unlock()
		return
	}
	var prevCancel context.CancelFunc
	if c.state == StateHandover {
		prevCancel = c.migCancel
	} else if !c.transitionLocked(StateHandover) {
		c.mu.Unlock()
		return
	}
	c.handoverID++
	hid := c.handoverID
	c.handoverTarget = target
	tok := mig.ResumeToken
	if len(tok) == 0 {
		tok = append([]byte(nil), c.resume...)
	}
	ownerAttempt := c.attempt
	deadline := time.Duration(mig.DeadlineMs) * time.Millisecond
	if deadline <= 0 {
		deadline = defaultMigrateDeadline
	} else if deadline > maxMigrateDeadline {
		deadline = maxMigrateDeadline
	}
	mCtx, mCancel := context.WithTimeout(c.ctx, deadline)
	c.migCancel = mCancel
	c.wg.Add(1)
	c.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}
	go c.runMigrate(mCtx, mCancel, oldLnk, hid, activeURL, target, tok, ownerAttempt)
}

func (c *Client) runMigrate(
	mCtx context.Context,
	mCancel context.CancelFunc,
	oldLnk *clientLink,
	hid uint64,
	activeURL string,
	target string,
	tok []byte,
	ownerAttempt uint64,
) {
	defer c.wg.Done()
	defer mCancel()

	backoff := initialMigrateBackoff
	needFresh := len(tok) == 0
	var lastErr error
	var terminalCode signalv2pb.CloseCode
	isTerminal := false

	for attempt := 0; mCtx.Err() == nil; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(backoff)
			select {
			case <-mCtx.Done():
				timer.Stop()
				goto failed
			case <-timer.C:
			}
			backoff = min(backoff*2, maxMigrateBackoff)
		}

		var joinTok []byte
		var resumeTok []byte
		if needFresh {
			if c.cfg.Tokens == nil {
				lastErr = ErrUnauthorized
				break
			}
			var tokErr error
			joinTok, tokErr = c.cfg.Tokens.Token(mCtx)
			if tokErr != nil {
				lastErr = tokErr
				continue
			}
		} else {
			resumeTok = tok
		}

		newLnk, att, staged, stagedOverflow, attachedRev, err := c.dialAndAttach(mCtx, target, resumeTok, joinTok)
		if err == nil {
			retired, oldSessionID, ok := c.installLink(newLnk, att, staged, stagedOverflow, attachedRev, target, oldLnk, hid, ownerAttempt)
			if !ok {
				return
			}
			if retired != nil {
				closeCode := signalv2pb.CloseCode_CLOSE_CODE_LEAVE
				if att.SessionId != "" && att.SessionId == oldSessionID {
					closeCode = signalv2pb.CloseCode_CLOSE_CODE_REPLACED
				}
				c.retireLink(retired, closeCode)
			}
			return
		}
		lastErr = err
		if mCtx.Err() != nil {
			break
		}
		code, action := closeCodeAndAction(err)
		switch action {
		case CloseTerminal:
			terminalCode = code
			isTerminal = true
			goto failed
		case CloseRefreshToken:
			// On an approved target: RESUME_EXPIRED always falls back to cold Join;
			// UNAUTHORIZED only sends a fresh JWT if same-host or AllowMigrate approved it.
			allowFresh := code == signalv2pb.CloseCode_CLOSE_CODE_RESUME_EXPIRED ||
				c.cfg.AllowMigrate != nil ||
				sameTargetHost(activeURL, target)
			if !allowFresh || c.cfg.Tokens == nil || needFresh {
				goto failed
			}
			needFresh = true
			attempt = -1 // retry immediately with fresh JWT (next iteration increments to 0)
			continue
		default:
			// Transient error (Unavailable/CallFull/Drain/transport): retry until deadline.
		}
	}

failed:
	_ = lastErr
	c.mu.Lock()
	// Ignore outcome if superseded by a newer Migrate or already closed/installed.
	if c.handoverID != hid || c.state != StateHandover {
		c.mu.Unlock()
		return
	}
	c.migCancel = nil
	c.handoverTarget = ""
	if !c.sourceDead {
		if c.lnk == oldLnk {
			c.transitionLocked(StateAttached)
		}
		c.mu.Unlock()
		return
	}
	// Source link already died while handover was in flight:
	// do not loop back to the dead source SFU; reconnect targeting `target` first.
	c.sourceDead = false
	if isTerminal {
		c.mu.Unlock()
		c.finishClose(terminalCode)
		return
	}
	c.transitionLocked(StateReconnecting)
	c.attempt++
	recAttempt := c.attempt
	resumeTok := append([]byte(nil), c.resume...)
	if len(tok) > 0 && !needFresh {
		resumeTok = append([]byte(nil), tok...)
	}
	c.mu.Unlock()

	err := c.attachWithRetry(c.ctx, target, resumeTok, needFresh || len(resumeTok) == 0, false, recAttempt)
	if err == nil || c.ctx.Err() != nil || errors.Is(err, ErrClosed) {
		return
	}
	code, _ := closeCodeAndAction(err)
	c.finishClose(code)
}

func (c *Client) retireLink(retired *clientLink, code signalv2pb.CloseCode) {
	closeCtx, cCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cCancel()
	_ = c.sendReq(closeCtx, retired, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Close{
		Close: &signalv2pb.Close{Code: code},
	}})
	// Source readLoop remains the sole reader; wait briefly for it to drain and exit.
	timer := time.NewTimer(200 * time.Millisecond)
	select {
	case <-retired.readDone:
		timer.Stop()
	case <-closeCtx.Done():
		timer.Stop()
	case <-timer.C:
	}
	retired.closeAll()
}

func (c *Client) attachWithRetry(
	ctx context.Context,
	primaryTarget string,
	resumeTok []byte,
	needFresh bool,
	immediateFirst bool,
	ownerAttempt uint64,
) error {
	c.mu.Lock()
	backoff := c.backoff
	if backoff <= 0 {
		backoff = c.cfg.ReconnectBackoff
	}
	c.mu.Unlock()

	entryURL := c.cfg.URL
	hasAlt := entryURL != "" && entryURL != primaryTarget
	primaryFailures := 0
	useEntry := false

	recordFailure := func() {
		if !hasAlt {
			return
		}
		if useEntry {
			useEntry = false
			return
		}
		primaryFailures++
		if primaryFailures >= 2 {
			useEntry = true
		}
	}

	var lastErr error
	for attempt := 0; c.cfg.MaxRetries == 0 || attempt < c.cfg.MaxRetries; attempt++ {
		if attempt > 0 || !immediateFirst {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			backoff = min(backoff*2, c.cfg.MaxBackoff)
			c.mu.Lock()
			c.backoff = backoff
			c.mu.Unlock()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		target := primaryTarget
		if hasAlt && useEntry {
			target = entryURL
		}
		aCtx, aCancel := context.WithTimeout(ctx, attachAttemptTimeout)
		if !needFresh {
			newLnk, att, staged, stagedOverflow, attachedRev, err := c.dialAndAttach(aCtx, target, resumeTok, nil)
			if err == nil {
				aCancel()
				if _, _, ok := c.installLink(newLnk, att, staged, stagedOverflow, attachedRev, target, nil, 0, ownerAttempt); !ok {
					return ErrClosed
				}
				return nil
			}
			lastErr = err
			code, action := closeCodeAndAction(err)
			switch action {
			case CloseTerminal:
				aCancel()
				return closeErr{code: code}
			case CloseRefreshToken:
				needFresh = true
			default:
				aCancel()
				recordFailure()
				continue
			}
		}
		c.mu.Lock()
		if c.state == StateReconnecting {
			c.transitionLocked(StateConnecting)
		}
		c.mu.Unlock()
		if c.cfg.Tokens == nil {
			aCancel()
			return ErrUnauthorized
		}
		tok, err := c.cfg.Tokens.Token(aCtx)
		if err != nil {
			aCancel()
			lastErr = err
			recordFailure()
			continue
		}
		newLnk, att, staged, stagedOverflow, attachedRev, err := c.dialAndAttach(aCtx, target, nil, tok)
		aCancel()
		if err == nil {
			if _, _, ok := c.installLink(newLnk, att, staged, stagedOverflow, attachedRev, target, nil, 0, ownerAttempt); !ok {
				return ErrClosed
			}
			return nil
		}
		lastErr = err
		if code, action := closeCodeAndAction(err); action == CloseTerminal {
			return closeErr{code: code}
		}
		recordFailure()
	}
	if lastErr != nil {
		return lastErr
	}
	return ErrUnavailable
}

func (c *Client) reconnect(initialCode signalv2pb.CloseCode) {
	c.mu.Lock()
	if c.state == StateClosed || c.state == StateReconnecting {
		c.mu.Unlock()
		return
	}
	// When the dying source SFU drops on a non-terminal error during an active
	// handover, keep runMigrate running so the healthy target can finish attaching.
	if c.state == StateHandover && !c.sourceDead && c.migCancel != nil {
		old := c.lnk
		c.lnk = nil
		c.sourceDead = true
		c.mu.Unlock()
		if old != nil {
			old.closeNonBlocking()
		}
		return
	}
	old := c.lnk
	c.lnk = nil
	migCancel := c.migCancel
	c.migCancel = nil
	c.handoverTarget = ""
	c.sourceDead = false
	c.transitionLocked(StateReconnecting)
	c.attempt++
	ownerAttempt := c.attempt
	resumeTok := append([]byte(nil), c.resume...)
	target := c.activeURL
	stable := !c.attachedAt.IsZero() && time.Since(c.attachedAt) >= stableAttachDuration
	if stable {
		c.backoff = c.cfg.ReconnectBackoff
	}
	c.mu.Unlock()

	if migCancel != nil {
		migCancel()
	}
	if old != nil {
		old.closeNonBlocking()
	}

	needFresh := ActionForCloseCode(initialCode) == CloseRefreshToken || len(resumeTok) == 0
	err := c.attachWithRetry(c.ctx, target, resumeTok, needFresh, stable, ownerAttempt)
	if err == nil || c.ctx.Err() != nil || errors.Is(err, ErrClosed) {
		return
	}
	code, _ := closeCodeAndAction(err)
	c.finishClose(code)
}

// Leave detaches the inbound sink, optionally sends a FINAL QST1 report on Flow 2
// before stopping media, sends Close(LEAVE), waits briefly for the peer to close
// the stream (up to 200ms), and shuts down without calling media.Wait() so it
// never deadlocks if invoked from a Listener or MediaSink callback.
func (c *Client) Leave(ctx context.Context, finalStats *quicmedia.StatsReport) error {
	c.mu.Lock()
	if c.state == StateClosed {
		done := c.closedDone
		c.mu.Unlock()
		// Wait briefly for the winning Leave/finishClose to deliver OnClosed
		// (bounded so re-entrant Leave inside a callback never deadlocks).
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-done:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		return nil
	}
	c.state = StateClosed
	lnk := c.lnk
	c.lnk = nil
	c.mediaSink = nil
	migCancel := c.migCancel
	c.migCancel = nil
	c.mu.Unlock()

	if migCancel != nil {
		migCancel()
	}

	var finalErr error
	if lnk != nil {
		lnk.detachMedia()
		if finalStats != nil && lnk.media != nil {
			fs := *finalStats
			fs.Final = true
			finalErr = lnk.media.SendStats(fs)
		}
		_ = c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_LEAVE},
		}})
		if lnk.readStarted.Load() {
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-lnk.readDone:
				timer.Stop()
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
		lnk.closeNonBlocking()
	}
	c.cancel()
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
	c.emitClose(signalv2pb.CloseCode_CLOSE_CODE_LEAVE)
	return finalErr
}

func (c *Client) finishClose(code signalv2pb.CloseCode) {
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		c.emitClose(code)
		return
	}
	c.state = StateClosed
	lnk := c.lnk
	c.lnk = nil
	c.mediaSink = nil
	migCancel := c.migCancel
	c.migCancel = nil
	c.mu.Unlock()

	if migCancel != nil {
		migCancel()
	}
	c.cancel()
	if lnk != nil {
		lnk.closeNonBlocking()
	}
	c.emitClose(code)
}
