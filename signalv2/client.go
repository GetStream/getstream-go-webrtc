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
	if qc == nil {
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
	ReconnectBackoff time.Duration // initial backoff; default 100ms
	MaxBackoff       time.Duration // default 5s
	MaxRetries       int           // 0 means unlimited until Leave/context cancel
}

type clientLink struct {
	fc       ReliableConn
	media    *quicmedia.Conn
	pubSubMu sync.Mutex
	readDone chan struct{}
}

func (l *clientLink) stopMedia() {
	if l == nil || l.media == nil {
		return
	}
	l.media.SetSink(nil, 0)
	l.media.Stop()
}

func (l *clientLink) closeAll() {
	if l == nil {
		return
	}
	if l.media != nil {
		l.media.SetSink(nil, 0)
		l.media.Stop()
	}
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
}

func (b clientMediaBridge) currentSink() quicmedia.Sink {
	b.c.mu.Lock()
	if b.c.lnk != b.lnk {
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

	mu         sync.Mutex
	state      ClientState
	gen        uint32
	activeURL  string
	resume     []byte
	lnk        *clientLink
	mediaSink  quicmedia.Sink
	tracks     []*signalv2pb.Track
	tracksRev  uint64
	subs       []*signalv2pb.TrackSubscription
	subsSet    bool
	subsRev    uint64
	lastActSeq uint32
	closedOnce sync.Once
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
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
	return &Client{
		cfg:       cfg,
		store:     NewCallStateStore(),
		listener:  l,
		state:     StateIdle,
		activeURL: cfg.URL,
		ctx:       ctx,
		cancel:    cancel,
	}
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
	c.mu.Lock()
	if c.lnk != lnk || (act.Seq != 0 && act.Seq <= c.lastActSeq) {
		c.mu.Unlock()
		return
	}
	if act.Seq != 0 {
		c.lastActSeq = act.Seq
	}
	c.mu.Unlock()
	c.listener.OnLiveState(act)
}

// Join performs the initial cold Attach(Join) and starts the event loop.
func (c *Client) Join(ctx context.Context) error {
	c.mu.Lock()
	if !c.transitionLocked(StateConnecting) {
		c.mu.Unlock()
		return ErrInvalid
	}
	c.mu.Unlock()

	joinCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer func() {
		stop()
		cancel()
	}()

	if c.cfg.Tokens == nil {
		c.finishClose(signalv2pb.CloseCode_CLOSE_CODE_UNAUTHORIZED)
		return ErrUnauthorized
	}
	tok, err := c.cfg.Tokens.Token(joinCtx)
	if err != nil {
		if c.State() == StateClosed {
			return ErrClosed
		}
		c.finishClose(signalv2pb.CloseCode_CLOSE_CODE_UNAUTHORIZED)
		return err
	}

	lnk, att, staged, attachedRev, err := c.dialAndJoin(joinCtx, c.cfg.URL, tok)
	if err != nil {
		if c.State() == StateClosed {
			return ErrClosed
		}
		code := signalv2pb.CloseCode_CLOSE_CODE_UNAVAILABLE
		var ce closeErr
		if errors.As(err, &ce) {
			code = ce.code
		}
		c.finishClose(code)
		return err
	}
	if _, ok := c.installLink(lnk, att, staged, attachedRev, c.cfg.URL); !ok {
		return ErrClosed
	}
	return nil
}

type closeErr struct{ code signalv2pb.CloseCode }

func (e closeErr) Error() string { return "signalv2: closed with " + e.code.String() }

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

func (c *Client) dialAndJoin(ctx context.Context, target string, token []byte) (*clientLink, *signalv2pb.Attached, []*signalv2pb.CallState, uint64, error) {
	fc, mc, err := c.cfg.Connector.Connect(ctx, target)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	lnk := &clientLink{fc: fc, media: mc, readDone: make(chan struct{})}
	c.mu.Lock()
	c.gen++
	gen := c.gen
	tracks := c.tracks
	tracksRev := c.tracksRev
	c.mu.Unlock()

	req := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Attach{Attach: &signalv2pb.Attach{
		Mode: &signalv2pb.Attach_Join{Join: &signalv2pb.Join{
			Token:            token,
			CallCid:          c.cfg.CallCID,
			UnifiedSessionId: c.cfg.UnifiedSessionID,
			ClientDetails:    c.cfg.ClientDetails,
		}},
		Generation:      gen,
		IncludeMetadata: c.cfg.IncludeMetadata,
		E2Ee:            c.cfg.E2EE,
		Codecs:          c.cfg.Codecs,
		ActiveTracks:    tracks,
	}}}
	att, staged, err := c.sendAttachAndWait(ctx, lnk, req)
	if err != nil {
		lnk.closeAll()
		return nil, nil, nil, 0, err
	}
	return lnk, att, staged, tracksRev, nil
}

func (c *Client) dialAndResume(ctx context.Context, target string, resumeTok []byte) (*clientLink, *signalv2pb.Attached, []*signalv2pb.CallState, uint64, error) {
	fc, mc, err := c.cfg.Connector.Connect(ctx, target)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	lnk := &clientLink{fc: fc, media: mc, readDone: make(chan struct{})}
	c.mu.Lock()
	c.gen++
	gen := c.gen
	tracks := c.tracks
	tracksRev := c.tracksRev
	c.mu.Unlock()

	req := &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Attach{Attach: &signalv2pb.Attach{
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
	}}}
	att, staged, err := c.sendAttachAndWait(ctx, lnk, req)
	if err != nil {
		lnk.closeAll()
		return nil, nil, nil, 0, err
	}
	return lnk, att, staged, tracksRev, nil
}

const (
	initialRxBufCap       = 4096
	maxRetainedRx         = 8192
	attachAttemptTimeout  = 10 * time.Second
)

func trimRxBuf(b []byte) []byte {
	if cap(b) > maxRetainedRx {
		return make([]byte, 0, initialRxBufCap)
	}
	return b[:0]
}

func (c *Client) sendAttachAndWait(ctx context.Context, lnk *clientLink, req *signalv2pb.SfuRequest) (*signalv2pb.Attached, []*signalv2pb.CallState, error) {
	var stackBuf [512]byte
	raw, err := MarshalFrameInto(stackBuf[:0], req)
	if err != nil {
		return nil, nil, err
	}
	if err := lnk.fc.WriteFrame(ctx, raw); err != nil {
		return nil, nil, err
	}
	rxBuf := make([]byte, 0, initialRxBufCap)
	var staged []*signalv2pb.CallState
	for {
		b, err := lnk.fc.ReadFrame(ctx, trimRxBuf(rxBuf))
		if err != nil {
			return nil, nil, err
		}
		rxBuf = b
		ev, err := UnmarshalEvent(b)
		if err != nil {
			return nil, nil, err
		}
		switch p := ev.Payload.(type) {
		case *signalv2pb.SfuEvent_Attached:
			return p.Attached, staged, nil
		case *signalv2pb.SfuEvent_Close:
			return nil, nil, closeErr{code: p.Close.GetCode()}
		case *signalv2pb.SfuEvent_CallState:
			if p.CallState != nil && len(staged) < maxPendingChunks {
				staged = append(staged, p.CallState)
			}
		}
	}
}

func (c *Client) installLink(
	lnk *clientLink,
	att *signalv2pb.Attached,
	staged []*signalv2pb.CallState,
	attachedTracksRev uint64,
	activeURL string,
) (*clientLink, bool) {
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		lnk.closeAll()
		return nil, false
	}
	old := c.lnk
	if old != nil {
		old.stopMedia()
	}
	c.lnk = lnk
	if activeURL != "" {
		c.activeURL = activeURL
	}
	c.resume = append([]byte(nil), att.ResumeToken...)
	c.lastActSeq = 0
	gen := c.gen
	if lnk.media != nil {
		lnk.media.SetSink(clientMediaBridge{c: c, lnk: lnk}, gen)
	}
	c.transitionLocked(StateAttached)
	c.mu.Unlock()

	c.store.ApplyAttached(att.Epoch, att.Directives.GetInboundTracks())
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
	if att.Directives != nil {
		c.listener.OnDirectives(att.Directives)
	}
	for _, cs := range staged {
		if committed, _ := c.store.Apply(cs); committed {
			c.listener.OnStateChanged(c.store.Snapshot())
		}
	}

	c.mu.Lock()
	if c.state == StateClosed || c.lnk != lnk {
		c.mu.Unlock()
		lnk.closeAll()
		if old != nil {
			old.closeAll()
		}
		return nil, false
	}
	c.wg.Add(1)
	c.mu.Unlock()

	go c.readLoop(lnk)
	c.reconcileDesired(c.ctx, lnk, attachedTracksRev)
	return old, true
}

func (c *Client) reconcileDesired(ctx context.Context, lnk *clientLink, attachedTracksRev uint64) {
	lnk.pubSubMu.Lock()
	defer lnk.pubSubMu.Unlock()
	c.mu.Lock()
	if c.lnk != lnk || c.state == StateClosed {
		c.mu.Unlock()
		return
	}
	needPub := c.tracksRev > attachedTracksRev
	tracks := c.tracks
	needSub := c.subsSet
	subs := c.subs
	c.mu.Unlock()

	if needPub {
		_ = c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
			Publish: &signalv2pb.Publish{Tracks: tracks},
		}})
	}
	if needSub {
		_ = c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
			Subscribe: &signalv2pb.Subscribe{Subscriptions: subs},
		}})
	}
}

// Publish declaratively replaces the client's desired uplink track set.
func (c *Client) Publish(ctx context.Context, tracks []*signalv2pb.Track) error {
	cp := cloneTracks(tracks)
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
	return c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Publish{
		Publish: &signalv2pb.Publish{Tracks: latest},
	}})
}

// Subscribe declaratively replaces the desired video/screenshare subscription set.
func (c *Client) Subscribe(ctx context.Context, subs []*signalv2pb.TrackSubscription) error {
	cp := cloneSubs(subs)
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.subs = cp
	c.subsSet = true
	c.subsRev++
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
	return c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
		Subscribe: &signalv2pb.Subscribe{Subscriptions: latest},
	}})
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
		switch p := ev.Payload.(type) {
		case *signalv2pb.SfuEvent_CallState:
			if committed, epochChanged := c.store.Apply(p.CallState); committed {
				c.listener.OnStateChanged(c.store.Snapshot())
				if epochChanged {
					c.resendSubscribe(lnk)
				}
			}
		case *signalv2pb.SfuEvent_Directives:
			if p.Directives != nil {
				if len(p.Directives.ResumeToken) > 0 {
					c.mu.Lock()
					c.resume = append([]byte(nil), p.Directives.ResumeToken...)
					c.mu.Unlock()
				}
				if p.Directives.InboundTracks != nil {
					c.store.ApplyInboundTracks(0, p.Directives.InboundTracks)
				}
				c.listener.OnDirectives(p.Directives)
			}
		case *signalv2pb.SfuEvent_LiveState:
			if p.LiveState != nil {
				c.deliverLiveState(lnk, p.LiveState)
			}
		case *signalv2pb.SfuEvent_Migrate:
			if p.Migrate != nil {
				if c.handleMigrate(lnk, p.Migrate) {
					return
				}
			}
		case *signalv2pb.SfuEvent_Close:
			code := p.Close.GetCode()
			c.mu.Lock()
			isCurrent := c.lnk == lnk && c.state != StateClosed
			c.mu.Unlock()
			if !isCurrent {
				return
			}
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

func (c *Client) resendSubscribe(lnk *clientLink) {
	lnk.pubSubMu.Lock()
	defer lnk.pubSubMu.Unlock()
	c.mu.Lock()
	needSub := c.subsSet
	subs := c.subs
	isCurrent := c.lnk == lnk && c.state != StateClosed
	c.mu.Unlock()
	if !needSub || !isCurrent {
		return
	}
	_ = c.sendReq(c.ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Subscribe{
		Subscribe: &signalv2pb.Subscribe{Subscriptions: subs},
	}})
}

// handleMigrate performs make-before-break handover while keeping oldLnk live.
// Returns true if this reader loop should exit (handover succeeded, link superseded, or client closed).
func (c *Client) handleMigrate(oldLnk *clientLink, mig *signalv2pb.Migrate) bool {
	if !isValidMigrateURL(c.cfg.URL, mig.Url) {
		return false
	}
	c.mu.Lock()
	if c.lnk != oldLnk || c.state == StateClosed {
		c.mu.Unlock()
		return true
	}
	if !c.transitionLocked(StateHandover) {
		c.mu.Unlock()
		return false
	}
	tok := mig.ResumeToken
	if len(tok) == 0 {
		tok = append([]byte(nil), c.resume...)
	}
	target := mig.Url
	if target == "" {
		target = c.activeURL
	}
	c.mu.Unlock()

	deadline := time.Duration(mig.DeadlineMs) * time.Millisecond
	if deadline <= 0 {
		deadline = 10 * time.Second
	}
	mCtx, cancel := context.WithTimeout(c.ctx, deadline)
	newLnk, att, staged, attachedRev, err := c.dialAndResume(mCtx, target, tok)
	if err != nil {
		var ce closeErr
		if errors.As(err, &ce) && ActionForCloseCode(ce.code) == CloseRefreshToken && c.cfg.Tokens != nil && mCtx.Err() == nil {
			if freshTok, tokErr := c.cfg.Tokens.Token(mCtx); tokErr == nil {
				newLnk, att, staged, attachedRev, err = c.dialAndJoin(mCtx, target, freshTok)
			}
		}
	}
	cancel()
	if err != nil {
		// Roll back cleanly to StateAttached while old link stays alive.
		c.mu.Lock()
		if c.lnk == oldLnk && c.state == StateHandover {
			c.transitionLocked(StateAttached)
			c.mu.Unlock()
			return false
		}
		c.mu.Unlock()
		return true
	}

	retired, ok := c.installLink(newLnk, att, staged, attachedRev, target)
	if !ok {
		return true
	}
	if retired != nil {
		closeCtx, cCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_ = c.sendReq(closeCtx, retired, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_LEAVE},
		}})
		// Drain until the SFU closes the stream after processing LEAVE (sole reader).
		var drainBuf [512]byte
		for {
			if _, err := retired.fc.ReadFrame(closeCtx, drainBuf[:0]); err != nil {
				break
			}
		}
		cCancel()
		retired.closeAll()
	}
	return true
}

func (c *Client) reconnect(initialCode signalv2pb.CloseCode) {
	c.mu.Lock()
	if c.state == StateClosed || c.state == StateReconnecting {
		c.mu.Unlock()
		return
	}
	old := c.lnk
	c.lnk = nil
	c.transitionLocked(StateReconnecting)
	resumeTok := append([]byte(nil), c.resume...)
	target := c.activeURL
	c.mu.Unlock()

	if old != nil {
		old.closeAll()
	}

	needFresh := ActionForCloseCode(initialCode) == CloseRefreshToken || len(resumeTok) == 0
	backoff := c.cfg.ReconnectBackoff
	for attempt := 0; c.cfg.MaxRetries == 0 || attempt < c.cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(backoff)
			select {
			case <-c.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			backoff = min(backoff*2, c.cfg.MaxBackoff)
		}
		if c.ctx.Err() != nil {
			return
		}
		aCtx, aCancel := context.WithTimeout(c.ctx, attachAttemptTimeout)
		if !needFresh {
			newLnk, att, staged, attachedRev, err := c.dialAndResume(aCtx, target, resumeTok)
			if err == nil {
				aCancel()
				if _, ok := c.installLink(newLnk, att, staged, attachedRev, target); !ok {
					return
				}
				return
			}
			var ce closeErr
			if errors.As(err, &ce) {
				switch ActionForCloseCode(ce.code) {
				case CloseTerminal:
					aCancel()
					c.finishClose(ce.code)
					return
				case CloseRefreshToken:
					needFresh = true
				default:
					aCancel()
					continue
				}
			} else {
				aCancel()
				continue
			}
		}
		c.mu.Lock()
		c.transitionLocked(StateConnecting)
		c.mu.Unlock()
		if c.cfg.Tokens == nil {
			aCancel()
			c.finishClose(signalv2pb.CloseCode_CLOSE_CODE_UNAUTHORIZED)
			return
		}
		tok, err := c.cfg.Tokens.Token(aCtx)
		if err != nil {
			aCancel()
			continue
		}
		newLnk, att, staged, attachedRev, err := c.dialAndJoin(aCtx, target, tok)
		aCancel()
		if err == nil {
			if _, ok := c.installLink(newLnk, att, staged, attachedRev, target); !ok {
				return
			}
			return
		}
		var ce closeErr
		if errors.As(err, &ce) && ActionForCloseCode(ce.code) == CloseTerminal {
			c.finishClose(ce.code)
			return
		}
	}
	if c.ctx.Err() != nil {
		return
	}
	c.finishClose(signalv2pb.CloseCode_CLOSE_CODE_UNAVAILABLE)
}

// Leave optionally sends a FINAL QST1 report on Flow 2, sends Close(LEAVE),
// waits briefly for the peer to close the stream (up to 200ms) so LEAVE and
// FINAL are delivered before QUIC teardown, and shuts down without deadlocking
// if invoked from a Listener or MediaSink callback.
func (c *Client) Leave(ctx context.Context, finalStats *quicmedia.StatsReport) error {
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return nil
	}
	c.state = StateClosed
	lnk := c.lnk
	c.lnk = nil
	c.mu.Unlock()

	if lnk != nil {
		lnk.stopMedia()
		if finalStats != nil && lnk.media != nil {
			fs := *finalStats
			fs.Final = true
			_ = lnk.media.SendStats(fs)
		}
		_ = c.sendReq(ctx, lnk, &signalv2pb.SfuRequest{Payload: &signalv2pb.SfuRequest_Close{
			Close: &signalv2pb.Close{Code: signalv2pb.CloseCode_CLOSE_CODE_LEAVE},
		}})
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-lnk.readDone:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		lnk.closeAll()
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
	c.closedOnce.Do(func() {
		c.listener.OnClosed(signalv2pb.CloseCode_CLOSE_CODE_LEAVE)
	})
	return nil
}

func (c *Client) finishClose(code signalv2pb.CloseCode) {
	c.closedOnce.Do(func() {
		c.mu.Lock()
		c.state = StateClosed
		lnk := c.lnk
		c.lnk = nil
		c.mu.Unlock()
		c.cancel()
		if lnk != nil {
			lnk.closeAll()
		}
		c.listener.OnClosed(code)
	})
}
