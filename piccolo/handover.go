package piccolo

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/quic-go/quic-go"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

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

// TransportMode selects which transport(s) DefaultConnector attempts.
type TransportMode uint8

const (
	TransportAuto TransportMode = iota
	TransportQUIC
	TransportTCP
	TransportWSS
)

// StaticToken is a TokenProvider that returns a defensive copy of a fixed token.
type StaticToken []byte

// Token returns a copy of t.
func (t StaticToken) Token(context.Context) ([]byte, error) {
	return append([]byte(nil), t...), nil
}

// TokenFunc adapts a function to TokenProvider (e.g. dynamic JWT refresh).
type TokenFunc func(ctx context.Context) ([]byte, error)

// Token calls f(ctx).
func (f TokenFunc) Token(ctx context.Context) ([]byte, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil TokenFunc", ErrInvalid)
	}
	return f(ctx)
}

// JSONToken marshals v (a struct or map) into a StaticToken.
func JSONToken(v any) (StaticToken, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal auth token: %v", ErrInvalid, err)
	}
	return StaticToken(b), nil
}

// DefaultConnector dials QUIC (ALPN "stream-sfu-v2"), then TLS/TCP (ALPN "stream-sfu-v2"),
// then binary WSS (ALPN "http/1.1" on WSPath) on the same host:port.
// Set Transport to pin a single transport instead of cascading.
type DefaultConnector struct {
	TLS       *tls.Config
	WSPath    string // default "/signal/v2"
	Transport TransportMode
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

func isValidMigrateURL(activeURL, migURL string) bool {
	if migURL == "" {
		return true
	}
	if !strings.Contains(migURL, "://") {
		if strings.ContainsAny(migURL, " \t\r\n/?#\\") {
			return false
		}
		if strings.Contains(migURL, ":") {
			_, _, _, _, err := parseConnectorTarget(migURL, "/signal/v2")
			return err == nil
		}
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
		return strings.HasPrefix(strings.ToLower(activeURL), "ws://")
	default:
		return false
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
		fc, mc := WrapMediaTunnel(context.Background(), cc.ReliableConn())
		return fc, mc, nil
	}

	dialTCP := func(tCtx context.Context) (ReliableConn, *quicmedia.Conn, error) {
		cc, tErr := DialTCP(tCtx, hostPort, tlsCfg)
		if tErr != nil {
			return nil, nil, tErr
		}
		fc, mc := WrapMediaTunnel(context.Background(), cc.ReliableConn())
		return fc, mc, nil
	}

	if d.Transport == TransportWSS || wsOnly {
		return dialWS()
	}
	if d.Transport == TransportTCP {
		return dialTCP(ctx)
	}
	if d.Transport == TransportQUIC {
		cc, qc, qErr := DialQUIC(ctx, hostPort, tlsCfg)
		if qErr != nil {
			return nil, nil, qErr
		}
		return cc.ReliableConn(), qcMediaConn(qc), nil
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
	fc, mc, err := dialTCP(tCtx)
	tCancel()
	if err == nil {
		return fc, mc, nil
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

type closeErr struct{ code piccolopb.CloseCode }

func (e closeErr) Error() string { return "piccolo: closed with " + e.code.String() }

func closeCodeAndAction(err error) (piccolopb.CloseCode, CloseAction) {
	var ce closeErr
	if errors.As(err, &ce) {
		return ce.code, ActionForCloseCode(ce.code)
	}
	return piccolopb.CloseCode_CLOSE_CODE_UNAVAILABLE, CloseRetryBackoff
}

func trimRxBuf(b []byte) []byte {
	if cap(b) > maxRetainedRx {
		return make([]byte, 0, initialRxBufCap)
	}
	return b[:0]
}

func (c *Client) wakeReconnect() {
	select {
	case c.reconnectWake <- struct{}{}:
	default:
	}
}

// NetworkChanged triggers an immediate make-before-break handover on the active
// SFU URL (e.g., on Wi-Fi/5G interface roaming), or wakes reconnect backoff
// immediately when in StateReconnecting. It is a no-op when StateIdle or
// already in StateHandover, and returns ErrClosed when StateClosed.
func (c *Client) NetworkChanged(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	state := c.state
	lnk := c.lnk
	activeURL := c.activeURL
	c.mu.Unlock()
	if state == StateClosed {
		return ErrClosed
	}
	if state == StateReconnecting {
		c.wakeReconnect()
		return nil
	}
	if state != StateAttached || lnk == nil || activeURL == "" {
		return nil
	}
	deadlineMs := uint32(defaultMigrateDeadline / time.Millisecond)
	if dl, ok := ctx.Deadline(); ok {
		ms := max(time.Until(dl)/time.Millisecond, time.Duration(1))
		if uint64(ms) < uint64(deadlineMs) {
			deadlineMs = uint32(ms)
		}
	}
	c.startHandover(lnk, &piccolopb.Migrate{
		Url:        activeURL,
		DeadlineMs: deadlineMs,
	}, false)
	return nil
}

// handleMigrate starts make-before-break candidate dial+attach in a background
// goroutine so the source readLoop continues processing KICKED/CALL_ENDED,
// state updates, and token rotations while the candidate connects.
// A newer valid Migrate supersedes any in-flight handover.
func (c *Client) handleMigrate(oldLnk *clientLink, mig *piccolopb.Migrate) {
	c.startHandover(oldLnk, mig, true)
}

func (c *Client) isClosedOrLostOwnership(ownerAttempt uint64) bool {
	c.mu.Lock()
	lost := c.state == StateClosed || c.attempt != ownerAttempt
	c.mu.Unlock()
	return lost
}

func (c *Client) startHandover(oldLnk *clientLink, mig *piccolopb.Migrate, supersede bool) {
	c.mu.Lock()
	if c.lnk != oldLnk || c.state == StateClosed {
		c.mu.Unlock()
		return
	}
	activeURL := c.activeURL
	seenHID := c.handoverID
	target := mig.Url
	if target == "" {
		target = activeURL
	}
	// Single upfront policy gate: reject invalid/downgraded URLs before disturbing any active handover.
	if !isValidMigrateURL(activeURL, mig.Url) {
		c.mu.Unlock()
		return
	}
	if mig.Url != "" && !strings.Contains(mig.Url, "://") {
		switch c.cfg.Connector.(type) {
		case DefaultConnector, *DefaultConnector:
			if _, _, _, _, err := parseConnectorTarget(mig.Url, "/signal/v2"); err != nil {
				c.mu.Unlock()
				return
			}
		}
	}
	allowPolicy := c.cfg.AllowMigrate
	c.mu.Unlock()

	// Evaluate AllowMigrate outside c.mu so policy callbacks can inspect Client state or call Leave.
	if allowPolicy != nil && !allowPolicy(target) {
		return
	}
	allowUnauthFresh := allowPolicy != nil || sameTargetHost(activeURL, target)

	c.mu.Lock()
	if c.lnk != oldLnk || c.state == StateClosed || c.activeURL != activeURL {
		c.mu.Unlock()
		return
	}
	if !supersede && c.handoverID != seenHID {
		c.mu.Unlock()
		return
	}
	var prevCancel context.CancelFunc
	if c.state == StateHandover {
		if !supersede {
			c.mu.Unlock()
			return
		}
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

	c.flushTransitions()
	if prevCancel != nil {
		prevCancel()
	}
	go c.runMigrate(mCtx, mCancel, oldLnk, hid, target, tok, allowUnauthFresh, ownerAttempt)
}

func (c *Client) runMigrate(
	mCtx context.Context,
	mCancel context.CancelFunc,
	oldLnk *clientLink,
	hid uint64,
	target string,
	tok []byte,
	allowUnauthFresh bool,
	ownerAttempt uint64,
) {
	defer c.wg.Done()
	defer mCancel()

	backoff := initialMigrateBackoff
	needFresh := len(tok) == 0
	var refreshCode piccolopb.CloseCode
	var terminalCode piccolopb.CloseCode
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
			// Gate initial cold Join separately from the intentional RESUME_EXPIRED exception.
			allowFresh := refreshCode == piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED || allowUnauthFresh
			if !allowFresh || c.cfg.Tokens == nil {
				goto failed
			}
			var tokErr error
			joinTok, tokErr = c.cfg.Tokens.Token(mCtx)
			if tokErr != nil {
				continue
			}
		} else {
			resumeTok = tok
		}

		newLnk, att, staged, stagedOverflow, attachedRev, err := c.dialAndAttach(mCtx, target, resumeTok, joinTok, allowUnauthFresh)
		if err == nil {
			retired, oldSessionID, ok := c.installLink(newLnk, att, staged, stagedOverflow, attachedRev, target, oldLnk, hid, ownerAttempt)
			if !ok {
				return
			}
			if retired != nil {
				closeCode := piccolopb.CloseCode_CLOSE_CODE_LEAVE
				if att.SessionId != "" && att.SessionId == oldSessionID {
					closeCode = piccolopb.CloseCode_CLOSE_CODE_REPLACED
				}
				c.retireLink(retired, closeCode)
			}
			return
		}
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
			// UNAUTHORIZED only sends a fresh JWT if allowUnauthFresh was granted upfront.
			allowFresh := code == piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED || allowUnauthFresh
			if !allowFresh || c.cfg.Tokens == nil || needFresh {
				refreshCode = code
				goto failed
			}
			refreshCode = code
			needFresh = true
			attempt = -1 // retry immediately with fresh JWT (next iteration increments to 0)
			continue
		default:
			// Transient error (Unavailable/CallFull/Drain/transport): retry until deadline.
		}
	}

failed:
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
		c.flushTransitions()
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
	c.flushTransitions()

	deniedRefresh := refreshCode == piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED && !allowUnauthFresh
	err := c.attachWithRetry(c.ctx, target, resumeTok, needFresh || deniedRefresh || len(resumeTok) == 0, refreshCode, false, allowUnauthFresh, recAttempt)
	if err == nil || c.isClosedOrLostOwnership(recAttempt) || c.ctx.Err() != nil {
		return
	}
	code, _ := closeCodeAndAction(err)
	c.finishClose(code)
}

func (c *Client) retireLink(retired *clientLink, code piccolopb.CloseCode) {
	closeCtx, cCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cCancel()
	_ = c.sendTyped(closeCtx, retired, FrameClientClose, &piccolopb.Close{Code: code})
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

func (c *Client) dialAndAttach(
	ctx context.Context,
	target string,
	resumeTok []byte,
	joinTok []byte,
	allowUnauthFresh bool,
) (*clientLink, *piccolopb.Attached, []*piccolopb.CallState, bool, uint64, error) {
	fc, mc, err := c.cfg.Connector.Connect(ctx, target)
	if err != nil {
		return nil, nil, nil, false, 0, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if mc != nil {
			mc.Stop()
		}
		if fc != nil {
			_ = fc.Close()
		}
		return nil, nil, nil, false, 0, ctxErr
	}
	lnk := &clientLink{fc: fc, media: mc, allowUnauthFresh: allowUnauthFresh, readDone: make(chan struct{})}
	if qp, ok := fc.(interface{ UnwrapQUIC() *quic.Conn }); ok {
		lnk.qc = qp.UnwrapQUIC()
	}
	isJoin := len(joinTok) > 0 || len(resumeTok) == 0
	var resumeEpoch, curVer uint32
	if !isJoin {
		resumeEpoch, curVer = c.store.Cursor()
	}
	c.mu.Lock()
	c.gen++
	gen := c.gen
	lnk.gen = gen
	tracks := c.tracks
	tracksSet := c.tracksSet
	tracksRev := c.tracksRev
	attSub, subsRev := c.buildAttachSubscribeLocked(resumeEpoch)
	lnk.attachedSubsRev = subsRev
	c.mu.Unlock()

	var activeTracks *piccolopb.TrackList
	if tracksSet || len(tracks) > 0 {
		activeTracks = &piccolopb.TrackList{Tracks: tracks}
	}

	var att *piccolopb.Attach
	if isJoin {
		att = &piccolopb.Attach{
			Mode: &piccolopb.Attach_Join{Join: &piccolopb.Join{
				Token:            joinTok,
				CallCid:          c.cfg.CallCID,
				UnifiedSessionId: c.cfg.UnifiedSessionID,
				ClientDetails:    c.cfg.ClientDetails,
			}},
			Generation:      gen,
			IncludeMetadata: c.cfg.IncludeMetadata,
			E2Ee:            c.cfg.E2EE,
			Codecs:          c.cfg.Codecs,
			ActiveTracks:    activeTracks,
			Subscribe:       attSub,
		}
	} else {
		att = &piccolopb.Attach{
			Mode: &piccolopb.Attach_Resume{Resume: &piccolopb.Resume{
				Token:        resumeTok,
				Epoch:        resumeEpoch,
				StateVersion: curVer,
			}},
			Generation:      gen,
			IncludeMetadata: c.cfg.IncludeMetadata,
			E2Ee:            c.cfg.E2EE,
			Codecs:          c.cfg.Codecs,
			ActiveTracks:    activeTracks,
			Subscribe:       attSub,
		}
	}
	if att.Subscribe != nil {
		if TypedFrameSize(att) > MaxMessageBytes {
			// Omit Attach.subscribe if it pushes Attach over MaxMessageBytes;
			// post-snapshot reconcileDesired will send Subscribe separately.
			att.Subscribe = nil
			lnk.attachSentSubs = false
		} else {
			lnk.attachSentSubs = true
		}
	}
	attached, staged, stagedOverflow, err := c.sendAttachAndWait(ctx, lnk, att)
	if err != nil {
		lnk.closeNonBlocking()
		return nil, nil, nil, false, 0, err
	}
	return lnk, attached, staged, stagedOverflow, tracksRev, nil
}

func (c *Client) sendAttachAndWait(ctx context.Context, lnk *clientLink, att *piccolopb.Attach) (*piccolopb.Attached, []*piccolopb.CallState, bool, error) {
	var stackBuf [512]byte
	raw, err := MarshalTypedFrameInto(stackBuf[:0], FrameAttach, att)
	if err != nil {
		return nil, nil, false, err
	}
	if err := lnk.fc.WriteFrame(ctx, raw); err != nil {
		return nil, nil, false, err
	}
	rxBuf := make([]byte, 0, initialRxBufCap)
	var staged []*piccolopb.CallState
	stagedBytes := 0
	stagedOverflow := false
	for {
		b, err := lnk.fc.ReadFrame(ctx, trimRxBuf(rxBuf))
		if err != nil {
			return nil, nil, false, err
		}
		rxBuf = b
		if len(b) == 0 {
			return nil, nil, false, ErrInvalid
		}
		switch b[0] {
		case FrameAttached:
			attached := &piccolopb.Attached{}
			if err := attached.UnmarshalVT(b[1:]); err != nil {
				return nil, nil, false, err
			}
			return attached, staged, stagedOverflow, nil
		case FrameServerClose:
			cl := &piccolopb.Close{}
			if err := cl.UnmarshalVT(b[1:]); err != nil {
				return nil, nil, false, err
			}
			return nil, nil, false, closeErr{code: cl.GetCode()}
		case FrameCallState:
			cs := &piccolopb.CallState{}
			if err := cs.UnmarshalVT(b[1:]); err != nil {
				return nil, nil, false, err
			}
			if stagedOverflow {
				continue
			}
			sz := cs.SizeVT()
			if len(staged) >= maxPendingChunks || stagedBytes+sz > maxPendingBytes {
				staged = nil
				stagedBytes = 0
				stagedOverflow = true
				continue
			}
			staged = append(staged, cloneCallState(cs))
			stagedBytes += sz
		}
	}
}

func (c *Client) attachWithRetry(
	ctx context.Context,
	primaryTarget string,
	resumeTok []byte,
	needFresh bool,
	refreshCode piccolopb.CloseCode,
	immediateFirst bool,
	allowUnauthFresh bool,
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
	primaryUnauthDenied := false
	skipBackoff := false

	recordFailure := func() {
		if !hasAlt {
			return
		}
		if useEntry {
			if !primaryUnauthDenied {
				useEntry = false
			}
			return
		}
		primaryFailures++
		if primaryFailures >= 2 {
			useEntry = true
		}
	}

	// Drain any stale wake signal from an earlier StateAttached/StateIdle call.
	select {
	case <-c.reconnectWake:
	default:
	}
	var lastErr error
	for attempt := 0; c.cfg.MaxRetries == 0 || attempt < c.cfg.MaxRetries; attempt++ {
		if !skipBackoff && (attempt > 0 || !immediateFirst) {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-c.reconnectWake:
				timer.Stop()
				backoff = c.cfg.ReconnectBackoff
				c.mu.Lock()
				c.backoff = backoff
				c.mu.Unlock()
			case <-timer.C:
				backoff = min(backoff*2, c.cfg.MaxBackoff)
				c.mu.Lock()
				c.backoff = backoff
				c.mu.Unlock()
			}
		}
		skipBackoff = false
		if ctx.Err() != nil {
			return ctx.Err()
		}
		target := primaryTarget
		targetAllowsUnauth := allowUnauthFresh
		if hasAlt && useEntry {
			target = entryURL
			targetAllowsUnauth = true
		}
		aCtx, aCancel := context.WithTimeout(ctx, attachAttemptTimeout)
		if !needFresh {
			newLnk, att, staged, stagedOverflow, attachedRev, err := c.dialAndAttach(aCtx, target, resumeTok, nil, targetAllowsUnauth)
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
				if code == piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED && !targetAllowsUnauth {
					aCancel()
					lastErr = closeErr{code: code}
					if hasAlt && !useEntry {
						primaryUnauthDenied = true
						useEntry = true
						needFresh = true
						refreshCode = code
						skipBackoff = true
						attempt-- // skipped fallback redirect does not consume a retry attempt
						continue
					}
					return lastErr
				}
				refreshCode = code
				needFresh = true
			default:
				aCancel()
				recordFailure()
				continue
			}
		}
		if needFresh && !targetAllowsUnauth && refreshCode != piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED {
			// Skip sending a fresh JWT to an unauthorized cross-host migration target;
			// route directly to the configured entry URL without consuming a retry attempt.
			aCancel()
			if refreshCode == piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED {
				lastErr = closeErr{code: refreshCode}
			} else {
				lastErr = ErrUnauthorized
			}
			if hasAlt && !useEntry {
				primaryUnauthDenied = true
				useEntry = true
				skipBackoff = true
				attempt--
				continue
			}
			return lastErr
		}
		c.mu.Lock()
		if c.state == StateReconnecting {
			c.transitionLocked(StateConnecting)
		}
		c.mu.Unlock()
		c.flushTransitions()
		if c.isClosedOrLostOwnership(ownerAttempt) {
			aCancel()
			return ErrClosed
		}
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
		newLnk, att, staged, stagedOverflow, attachedRev, err := c.dialAndAttach(aCtx, target, nil, tok, targetAllowsUnauth)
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
		} else if action == CloseRefreshToken {
			refreshCode = code
		}
		recordFailure()
	}
	if lastErr != nil {
		return lastErr
	}
	return ErrUnavailable
}

func (c *Client) reconnect(failedLnk *clientLink, initialCode piccolopb.CloseCode) {
	c.mu.Lock()
	if failedLnk != nil && c.drainingLnk == failedLnk {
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
	if c.state == StateClosed || c.state == StateReconnecting {
		c.mu.Unlock()
		return
	}
	if failedLnk != nil && c.lnk != failedLnk {
		c.mu.Unlock()
		return
	}
	// When the dying source SFU drops on a non-terminal error (or REPLACED) during an active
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
	// If no active handover preserved source death, REPLACED is terminal.
	if initialCode == piccolopb.CloseCode_CLOSE_CODE_REPLACED {
		if !c.closeStateLocked(initialCode) {
			c.mu.Unlock()
			return
		}
		old := c.lnk
		c.lnk = nil
		draining, drainingTimer := c.detachDrainingLocked()
		c.mediaSink = nil
		migCancel := c.migCancel
		c.migCancel = nil
		c.handoverTarget = ""
		c.sourceDead = false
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
		if old != nil {
			old.closeNonBlocking()
		}
		c.emitClose()
		return
	}
	old := c.lnk
	c.lnk = nil
	draining, drainingTimer := c.detachDrainingLocked()
	migCancel := c.migCancel
	c.migCancel = nil
	c.handoverTarget = ""
	c.sourceDead = false
	c.transitionLocked(StateReconnecting)
	c.attempt++
	ownerAttempt := c.attempt
	resumeTok := append([]byte(nil), c.resume...)
	target := c.activeURL
	allowUnauthFresh := target == c.cfg.URL || c.cfg.AllowMigrate != nil
	if old != nil {
		allowUnauthFresh = old.allowUnauthFresh
	}
	stable := !c.attachedAt.IsZero() && time.Since(c.attachedAt) >= stableAttachDuration
	if stable {
		c.backoff = c.cfg.ReconnectBackoff
	}
	c.mu.Unlock()
	if drainingTimer != nil {
		drainingTimer.Stop()
	}
	if draining != nil {
		draining.closeNonBlocking()
	}
	c.flushTransitions()

	if migCancel != nil {
		migCancel()
	}
	if old != nil {
		old.closeNonBlocking()
	}

	var refreshCode piccolopb.CloseCode
	if ActionForCloseCode(initialCode) == CloseRefreshToken {
		refreshCode = initialCode
	}
	needFresh := refreshCode != 0 || len(resumeTok) == 0
	err := c.attachWithRetry(c.ctx, target, resumeTok, needFresh, refreshCode, stable, allowUnauthFresh, ownerAttempt)
	if err == nil || c.isClosedOrLostOwnership(ownerAttempt) || c.ctx.Err() != nil {
		return
	}
	code, _ := closeCodeAndAction(err)
	c.finishClose(code)
}
