package quicmedia

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/quicvarint"
)

const (
	outQueueCap         = 64
	ephemQueueCap       = 32
	statsRefillInterval = time.Second
	statsBurst          = 4
	// RFC 9000 MinInitialPacketSize (1200) minus 1B header, 20B max CID, 16B AEAD tag.
	defaultMinDatagramSize = 1163
)

type ephemRing struct {
	slots [ephemQueueCap][]byte
	head  int
	count int
}

func (r *ephemRing) push(frame []byte) {
	var idx int
	if r.count == ephemQueueCap {
		idx = r.head
		r.head = (r.head + 1) % ephemQueueCap
	} else {
		idx = (r.head + r.count) % ephemQueueCap
		r.count++
	}
	r.slots[idx] = append(r.slots[idx][:0], frame...)
}

func (r *ephemRing) pop(dst []byte) ([]byte, bool) {
	if r.count == 0 {
		return dst[:0], false
	}
	idx := r.head
	r.head = (r.head + 1) % ephemQueueCap
	r.count--
	return append(dst[:0], r.slots[idx]...), true
}

func (r *ephemRing) reset() {
	r.head = 0
	r.count = 0
}

var dgramPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1+MaxRTPDatagram)
		return &b
	},
}

type connCtxKey struct{}

// WithConn attaches c to ctx so signaling backends can bind media to the same QUIC connection.
func WithConn(ctx context.Context, c *Conn) context.Context {
	return context.WithValue(ctx, connCtxKey{}, c)
}

// ConnFromContext extracts a *Conn attached via WithConn (nil when absent).
func ConnFromContext(ctx context.Context) *Conn {
	c, _ := ctx.Value(connCtxKey{}).(*Conn)
	return c
}

// StatsSnapshot pairs a validated QST1 report with native QUIC RTT and the
// connection's generation number.
type StatsSnapshot struct {
	Report        StatsReport
	RTT           time.Duration
	AttachmentGen uint32
}

// Sink receives validated inbound datagram RTP, RTCP, and QST1 stats from a Conn.
// Codec and SSRC routing live in the consumer (not in quicmedia).
type Sink interface {
	OnRTP(pkt []byte)
	OnRTCP(pkts []rtcp.Packet)
	OnStats(snap StatsSnapshot)
}

// EphemeralSink is an optional Sink capability for receiving unreliable,
// drop-oldest FlowEphemeral (flow 3) datagrams (e.g., unreliable CustomEvent).
type EphemeralSink interface {
	OnEphemeral(frame []byte)
}

// FlowDatagramSender sends raw payloads prefixed with a fixed flow ID on a QUIC
// connection using a bounded, non-blocking, drop-oldest ring buffer so callers
// never stall when quic-go's send queue fills while bursts of distinct events
// are preserved in FIFO order.
type FlowDatagramSender struct {
	conn *quic.Conn
	flow uint64
	ctx  context.Context

	once   sync.Once
	notify chan struct{}
	mu     sync.Mutex
	queue  ephemRing
}

// NewFlowDatagramSender creates a FlowDatagramSender bound to conn and flow.
func NewFlowDatagramSender(conn *quic.Conn, flow uint64) *FlowDatagramSender {
	return &FlowDatagramSender{conn: conn, flow: flow, ctx: conn.Context()}
}

// RemoteAddr returns the peer address of the underlying QUIC connection.
func (s *FlowDatagramSender) RemoteAddr() net.Addr { return s.conn.RemoteAddr() }

func (s *FlowDatagramSender) start() {
	s.once.Do(func() {
		s.notify = make(chan struct{}, 1)
		go s.pump()
	})
}

func (s *FlowDatagramSender) pump() {
	if s.flow > quicvarint.Max {
		return
	}
	ctx := s.ctx
	if ctx == nil {
		ctx = s.conn.Context()
	}
	var local []byte
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.notify:
		}
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			s.mu.Lock()
			var ok bool
			local, ok = s.queue.pop(local)
			s.mu.Unlock()
			if !ok {
				break
			}
			if s.flow < 64 && len(local) <= MaxRTPDatagram {
				bp := dgramPool.Get().(*[]byte)
				d := AppendFlowDatagram((*bp)[:0], s.flow, local)
				_ = s.conn.SendDatagram(d)
				*bp = d[:0]
				dgramPool.Put(bp)
			} else {
				_ = s.conn.SendDatagram(AppendFlowDatagram(make([]byte, 0, quicvarint.Len(s.flow)+len(local)), s.flow, local))
			}
		}
	}
}

// SendDatagram queues one unreliable flow-prefixed datagram without blocking,
// dropping the oldest queued frame when the bounded ring is full.
func (s *FlowDatagramSender) SendDatagram(frame []byte) error {
	if s.flow > quicvarint.Max {
		return ErrInvalidFlow
	}
	ctx := s.ctx
	if ctx == nil {
		ctx = s.conn.Context()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.start()
	s.mu.Lock()
	s.queue.push(frame)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return nil
}

// statsGate is the pure deterministic QST1 admission state machine:
// monotonic seq per attachment, burst 4 / 1/s remainder-preserving refill,
// and at most one FINAL bypass per connection.
type statsGate struct {
	lastSeq    uint64
	finalSeen  bool
	tokens     int
	lastRefill time.Time
}

func newStatsGate(now time.Time) statsGate {
	return statsGate{tokens: statsBurst, lastRefill: now}
}

func (g *statsGate) resetSeq() {
	g.lastSeq = 0
}

func (g *statsGate) allow(seq uint64, final bool, now time.Time) bool {
	if seq <= g.lastSeq {
		return false
	}
	if !final || g.finalSeen {
		if now.After(g.lastRefill) {
			elapsed := now.Sub(g.lastRefill)
			if elapsed >= statsBurst*statsRefillInterval {
				g.tokens = statsBurst
				g.lastRefill = now
			} else if add := int(elapsed / statsRefillInterval); add > 0 {
				g.tokens = min(statsBurst, g.tokens+add)
				if g.tokens == statsBurst {
					g.lastRefill = now
				} else {
					g.lastRefill = g.lastRefill.Add(time.Duration(add) * statsRefillInterval)
				}
			}
		}
		if g.tokens <= 0 {
			return false
		}
		g.tokens--
	}
	if final {
		g.finalSeen = true
	}
	g.lastSeq = seq
	return true
}

// Conn multiplexes datagram-only FlowRTP (0), FlowRTCP (1), FlowStats (2), and
// FlowEphemeral (3) over one shared *quic.Conn without touching signaling stream 0,
// or over a single reliable TCP/WSS tunnel via NewTunnelConn.
type Conn struct {
	qc          *quic.Conn
	tunnelSend  func(frame []byte) bool
	ctx         context.Context
	cancel      context.CancelFunc
	slots       [outQueueCap][1 + MaxRTPDatagram]byte
	lens        [outQueueCap]int
	free        chan uint8
	out         chan uint8
	doneCh      chan struct{}
	once        sync.Once
	wg          sync.WaitGroup
	maxDatagram atomic.Int64

	mu          sync.Mutex
	sink        Sink
	gen         uint32
	stats       statsGate
	ephemNotify chan struct{}
	ephemQueue  ephemRing
	ephemTx     *FlowDatagramSender
}

// NewTunnelConn creates a Conn operating over a reliable byte/message tunnel
// instead of a *quic.Conn. send receives a flow-prefixed frame that is reused
// after send returns, so send must copy it before returning and must not block.
// Inbound frames are fed synchronously via HandleDatagram (no background loops).
func NewTunnelConn(ctx context.Context, send func(frame []byte) bool) *Conn {
	if ctx == nil {
		ctx = context.Background()
	}
	tCtx, cancel := context.WithCancel(ctx)
	return &Conn{
		tunnelSend: send,
		ctx:        tCtx,
		cancel:     cancel,
		doneCh:     make(chan struct{}),
		stats:      newStatsGate(time.Now()),
	}
}

// NewConn starts inbound and outbound datagram loops on qc. Close stops the
// loops without closing qc.
func NewConn(qc *quic.Conn) *Conn {
	ctx, cancel := context.WithCancel(qc.Context())
	free := make(chan uint8, outQueueCap)
	for i := range uint8(outQueueCap) {
		free <- i
	}
	c := &Conn{
		qc:          qc,
		ctx:         ctx,
		cancel:      cancel,
		free:        free,
		out:         make(chan uint8, outQueueCap),
		doneCh:      make(chan struct{}),
		stats:       newStatsGate(time.Now()),
		ephemNotify: make(chan struct{}, 1),
		ephemTx:     &FlowDatagramSender{conn: qc, flow: FlowEphemeral, ctx: ctx},
	}
	c.wg.Add(3)
	go c.readLoop()
	go c.writeLoop()
	go c.ephemLoop()
	return c
}

// EphemeralSender returns a FlowEphemeral (flow 3) datagram sender suitable for
// passing to piccolo.NewQUICStreamConn.
func (c *Conn) EphemeralSender() *FlowDatagramSender {
	return c.ephemTx
}

// RemoteAddr returns the peer address of the underlying QUIC connection, or nil in tunnel mode.
func (c *Conn) RemoteAddr() net.Addr {
	if c == nil || c.qc == nil {
		return nil
	}
	return c.qc.RemoteAddr()
}

// Stats returns the underlying QUIC connection stats, or a zero value in tunnel mode.
func (c *Conn) Stats() quic.ConnectionStats {
	if c == nil || c.qc == nil {
		return quic.ConnectionStats{}
	}
	return c.qc.ConnectionStats()
}

// MaxDatagramSize returns the maximum QUIC datagram payload size currently
// permitted by the underlying connection (MaxRTPDatagram in tunnel mode),
// or 0 when datagrams are unavailable.
func (c *Conn) MaxDatagramSize() int {
	if c == nil {
		return 0
	}
	if c.tunnelSend != nil {
		return MaxRTPDatagram
	}
	if c.qc == nil || !c.qc.ConnectionState().SupportsDatagrams.Remote {
		return 0
	}
	if v := c.maxDatagram.Load(); v > 0 {
		return int(v)
	}
	return defaultMinDatagramSize
}

func (c *Conn) recordDatagramErr(err error) {
	if err == nil {
		return
	}
	var tooLarge *quic.DatagramTooLargeError
	if errors.As(err, &tooLarge) && tooLarge.MaxDatagramPayloadSize > 0 {
		c.maxDatagram.Store(tooLarge.MaxDatagramPayloadSize)
	}
}

// SetSink binds or replaces the inbound consumer and resets per-attachment stats seq
// while preserving the per-connection token bucket and single FINAL bypass budget.
func (c *Conn) SetSink(s Sink, gen uint32) {
	c.mu.Lock()
	c.sink = s
	c.gen = gen
	c.ephemQueue.reset()
	c.stats.resetSeq()
	c.mu.Unlock()
}

// SendRTP queues one outbound RTP packet on FlowRTP without blocking.
func (c *Conn) SendRTP(pkt []byte) bool {
	if len(pkt) <= MinRTP || len(pkt) > MaxRTPDatagram {
		return false
	}
	return c.enqueue(FlowRTP, pkt)
}

// SendRTCP queues one outbound compound RTCP packet on FlowRTCP without blocking.
func (c *Conn) SendRTCP(pkt []byte) bool {
	if len(pkt) == 0 || len(pkt) > MaxRTPDatagram {
		return false
	}
	return c.enqueue(FlowRTCP, pkt)
}

// SendEphemeral queues one outbound FlowEphemeral (flow 3) frame without blocking,
// dropping when the bounded queue is full. Works in both QUIC and tunnel mode.
func (c *Conn) SendEphemeral(frame []byte) bool {
	if len(frame) == 0 || len(frame) > MaxRTPDatagram {
		return false
	}
	return c.enqueue(FlowEphemeral, frame)
}

// SendDatagram sends one unreliable FlowEphemeral (flow 3) frame without blocking,
// returning ErrQueueFull when the outbound queue is full. Works in both QUIC and tunnel mode.
func (c *Conn) SendDatagram(frame []byte) error {
	select {
	case <-c.doneCh:
		return context.Canceled
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
	}
	if len(frame) == 0 {
		return ErrTruncated
	}
	if len(frame) > MaxRTPDatagram {
		return ErrTooLong
	}
	if !c.SendEphemeral(frame) {
		select {
		case <-c.doneCh:
			return context.Canceled
		case <-c.ctx.Done():
			return c.ctx.Err()
		default:
			return ErrQueueFull
		}
	}
	return nil
}

// ErrQueueFull is returned by SendStats in tunnel mode when the outbound media queue is full.
var ErrQueueFull = errors.New("quicmedia: send queue full")

// SendStats encodes r as a QST1 frame and sends it directly on FlowStats (flow 2)
// so periodic and FINAL reports stay strictly ordered and are never dropped by
// an RTP burst in the outbound media queue. In tunnel mode it routes through the
// bounded non-blocking tunnel callback.
func (c *Conn) SendStats(r StatsReport) error {
	select {
	case <-c.doneCh:
		return context.Canceled
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
	}
	var buf [1 + MaxStatsFrame]byte
	buf[0] = FlowStats
	frame, err := AppendStatsReport(buf[:1], r)
	if err != nil {
		return err
	}
	if c.tunnelSend != nil {
		if !c.tunnelSend(frame) {
			select {
			case <-c.doneCh:
				return context.Canceled
			case <-c.ctx.Done():
				return c.ctx.Err()
			default:
				return ErrQueueFull
			}
		}
		return nil
	}
	if c.qc == nil {
		return context.Canceled
	}
	err = c.qc.SendDatagram(frame)
	c.recordDatagramErr(err)
	return err
}

func (c *Conn) enqueue(flow uint64, pkt []byte) bool {
	if flow > quicvarint.Max {
		return false
	}
	select {
	case <-c.doneCh:
		return false
	case <-c.ctx.Done():
		return false
	default:
	}
	if c.tunnelSend != nil {
		bp := dgramPool.Get().(*[]byte)
		d := AppendFlowDatagram((*bp)[:0], flow, pkt)
		ok := c.tunnelSend(d)
		*bp = d[:0]
		dgramPool.Put(bp)
		return ok
	}
	if c.qc == nil {
		return false
	}
	select {
	case idx := <-c.free:
		d := AppendFlowDatagram(c.slots[idx][:0], flow, pkt)
		c.lens[idx] = len(d)
		c.out <- idx
		return true
	default:
		return false
	}
}

// Stop detaches the sink and cancels inbound/outbound/ephemeral loops without
// waiting for them to exit. Call Wait outside callback-reachable paths after
// closing the underlying *quic.Conn so blocked datagram operations unblock.
func (c *Conn) Stop() {
	c.once.Do(func() {
		c.mu.Lock()
		c.sink = nil
		c.ephemQueue.reset()
		c.mu.Unlock()
		close(c.doneCh)
		c.cancel()
	})
}

// Wait blocks until inbound and outbound loops have exited.
func (c *Conn) Wait() {
	c.wg.Wait()
}

// Close stops inbound and outbound loops and waits for them to exit.
// It does not close the underlying *quic.Conn.
func (c *Conn) Close() {
	c.Stop()
	c.Wait()
}

func (c *Conn) writeLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.doneCh:
			return
		case <-c.ctx.Done():
			return
		case idx := <-c.out:
			c.recordDatagramErr(c.qc.SendDatagram(c.slots[idx][:c.lens[idx]]))
			c.free <- idx
		}
	}
}

// HandleDatagram parses one flow-prefixed media/stats/ephemeral frame and
// dispatches it through the same validation, generation fencing, and stats gate
// as the QUIC datagram reader loop. Safe to call from a tunnel ReadFrame loop.
func (c *Conn) HandleDatagram(frame []byte) {
	var statsScratch [MaxStatsTracks]TrackRxStats
	c.handleDatagram(frame, statsScratch[:0])
}

func (c *Conn) handleDatagram(d []byte, statsScratch []TrackRxStats) {
	select {
	case <-c.doneCh:
		return
	case <-c.ctx.Done():
		return
	default:
	}
	flow, pkt, err := ParseFlowDatagram(d)
	if err != nil {
		return
	}
	switch flow {
	case FlowRTP:
		c.handleRTP(pkt)
	case FlowRTCP:
		c.handleRTCP(pkt)
	case FlowStats:
		c.handleStats(pkt, statsScratch[:0])
	case FlowEphemeral:
		c.handleEphemeral(pkt)
	}
}

func (c *Conn) readLoop() {
	defer c.wg.Done()
	var statsScratch [MaxStatsTracks]TrackRxStats
	for {
		d, err := c.qc.ReceiveDatagram(c.ctx)
		if err != nil {
			return
		}
		c.handleDatagram(d, statsScratch[:0])
	}
}

func (c *Conn) handleRTP(pkt []byte) {
	// FlowRTP (flow 0) is already demultiplexed from FlowRTCP (flow 1) by flow ID,
	// so do not apply RFC 5761 IsRTCP checks (which drop marker-set PT 64–95).
	if len(pkt) <= MinRTP || len(pkt) > MaxRTPDatagram {
		return
	}
	if _, ok := RTPPayload(pkt); !ok {
		return
	}
	c.mu.Lock()
	sink := c.sink
	c.mu.Unlock()
	if sink != nil {
		sink.OnRTP(pkt)
	}
}

func (c *Conn) handleRTCP(pkt []byte) {
	pkts, err := ParseCompound(pkt)
	if err != nil {
		return
	}
	c.mu.Lock()
	sink := c.sink
	c.mu.Unlock()
	if sink != nil {
		sink.OnRTCP(pkts)
	}
}

func (c *Conn) handleEphemeral(pkt []byte) {
	c.mu.Lock()
	es, ok := c.sink.(EphemeralSink)
	if !ok {
		c.mu.Unlock()
		return
	}
	select {
	case <-c.doneCh:
		c.mu.Unlock()
		return
	default:
	}
	if c.ephemNotify == nil {
		c.mu.Unlock()
		es.OnEphemeral(pkt)
		return
	}
	c.ephemQueue.push(pkt)
	c.mu.Unlock()
	select {
	case c.ephemNotify <- struct{}{}:
	default:
	}
}

func (c *Conn) ephemLoop() {
	defer c.wg.Done()
	var local []byte
	for {
		select {
		case <-c.doneCh:
			return
		case <-c.ctx.Done():
			return
		case <-c.ephemNotify:
		}
		for {
			select {
			case <-c.doneCh:
				return
			case <-c.ctx.Done():
				return
			default:
			}
			c.mu.Lock()
			es, ok := c.sink.(EphemeralSink)
			if !ok {
				c.ephemQueue.reset()
				c.mu.Unlock()
				break
			}
			var has bool
			local, has = c.ephemQueue.pop(local)
			c.mu.Unlock()
			if !has {
				break
			}
			es.OnEphemeral(local)
		}
	}
}

func (c *Conn) handleStats(pkt []byte, scratch []TrackRxStats) {
	if !IsStatsFrame(pkt) {
		return
	}
	report, err := ParseStatsReportInto(pkt, scratch)
	if err != nil {
		return
	}
	now := time.Now()
	c.mu.Lock()
	sink := c.sink
	gen := c.gen
	if sink == nil || !c.stats.allow(report.Seq, report.Final, now) {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()

	var rtt time.Duration
	if c.qc != nil {
		rtt = c.Stats().SmoothedRTT
	}
	if len(report.Tracks) > 0 {
		tracks := make([]TrackRxStats, len(report.Tracks))
		copy(tracks, report.Tracks)
		report.Tracks = tracks
	} else {
		report.Tracks = nil
	}
	sink.OnStats(StatsSnapshot{Report: report, RTT: rtt, AttachmentGen: gen})
}
