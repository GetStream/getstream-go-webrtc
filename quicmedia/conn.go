package quicmedia

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/quicvarint"
)

const (
	outQueueCap         = 64
	statsRefillInterval = time.Second
	statsBurst          = 4
)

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
// drop-oldest FlowEphemeral (flow 3) datagrams (e.g., LiveState).
type EphemeralSink interface {
	OnEphemeral(frame []byte)
}

// FlowDatagramSender sends raw payloads prefixed with a fixed flow ID on a QUIC
// connection (used to carry unreliable Signal v2 frames on FlowEphemeral without import coupling).
type FlowDatagramSender struct {
	conn *quic.Conn
	flow uint64
}

// RemoteAddr returns the peer address of the underlying QUIC connection.
func (s *FlowDatagramSender) RemoteAddr() net.Addr { return s.conn.RemoteAddr() }

// SendDatagram prepends the flow ID varint and sends one unreliable datagram.
func (s *FlowDatagramSender) SendDatagram(frame []byte) error {
	if s.flow < 64 && len(frame) <= MaxRTPDatagram {
		bp := dgramPool.Get().(*[]byte)
		d := AppendFlowDatagram((*bp)[:0], s.flow, frame)
		err := s.conn.SendDatagram(d)
		*bp = d[:0]
		dgramPool.Put(bp)
		return err
	}
	return s.conn.SendDatagram(AppendFlowDatagram(make([]byte, 0, quicvarint.Len(s.flow)+len(frame)), s.flow, frame))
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
// FlowEphemeral (3) over one shared *quic.Conn without touching signaling stream 0.
type Conn struct {
	qc     *quic.Conn
	ctx    context.Context
	cancel context.CancelFunc
	out    chan *[]byte
	doneCh chan struct{}
	once   sync.Once
	wg     sync.WaitGroup

	mu    sync.Mutex
	sink  Sink
	gen   uint32
	stats statsGate
}

// NewConn starts inbound and outbound datagram loops on qc. Close stops the
// loops without closing qc.
func NewConn(qc *quic.Conn) *Conn {
	ctx, cancel := context.WithCancel(qc.Context())
	c := &Conn{
		qc:     qc,
		ctx:    ctx,
		cancel: cancel,
		out:    make(chan *[]byte, outQueueCap),
		doneCh: make(chan struct{}),
		stats:  newStatsGate(time.Now()),
	}
	c.wg.Add(2)
	go c.readLoop()
	go c.writeLoop()
	return c
}

// EphemeralSender returns a FlowEphemeral (flow 3) datagram sender suitable for
// passing to signalv2.NewQUICStreamConn.
func (c *Conn) EphemeralSender() *FlowDatagramSender {
	return &FlowDatagramSender{conn: c.qc, flow: FlowEphemeral}
}

// Stats returns the underlying QUIC connection stats.
func (c *Conn) Stats() quic.ConnectionStats {
	return c.qc.ConnectionStats()
}

// SetSink binds or replaces the inbound consumer and resets per-attachment stats seq
// while preserving the per-connection token bucket and single FINAL bypass budget.
func (c *Conn) SetSink(s Sink, gen uint32) {
	c.mu.Lock()
	c.sink = s
	c.gen = gen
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

// SendStats encodes r as a QST1 frame and sends it directly on FlowStats (flow 2)
// so periodic and FINAL reports stay strictly ordered and are never dropped by
// an RTP burst in the outbound media queue.
func (c *Conn) SendStats(r StatsReport) error {
	select {
	case <-c.doneCh:
		return context.Canceled
	default:
	}
	var buf [1 + MaxStatsFrame]byte
	buf[0] = FlowStats
	frame, err := AppendStatsReport(buf[:1], r)
	if err != nil {
		return err
	}
	return c.qc.SendDatagram(frame)
}

func (c *Conn) enqueue(flow uint64, pkt []byte) bool {
	select {
	case <-c.doneCh:
		return false
	default:
	}
	bp := dgramPool.Get().(*[]byte)
	d := AppendFlowDatagram((*bp)[:0], flow, pkt)
	*bp = d
	select {
	case c.out <- bp:
		return true
	default:
		*bp = d[:0]
		dgramPool.Put(bp)
		return false
	}
}

// Stop cancels inbound and outbound loops without waiting for them to exit.
// Call Wait after closing the underlying *quic.Conn so blocked datagram sends
// unblock immediately.
func (c *Conn) Stop() {
	c.once.Do(func() {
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
		case bp := <-c.out:
			_ = c.qc.SendDatagram(*bp)
			*bp = (*bp)[:0]
			dgramPool.Put(bp)
		}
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
		flow, pkt, err := ParseFlowDatagram(d)
		if err != nil {
			continue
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
}

func (c *Conn) handleRTP(pkt []byte) {
	if len(pkt) <= MinRTP || len(pkt) > MaxRTPDatagram || IsRTCP(pkt) {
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
	sink := c.sink
	c.mu.Unlock()
	if es, ok := sink.(EphemeralSink); ok {
		es.OnEphemeral(pkt)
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

	rtt := c.Stats().SmoothedRTT
	if len(report.Tracks) > 0 {
		report.Tracks = append([]TrackRxStats(nil), report.Tracks...)
	}
	sink.OnStats(StatsSnapshot{Report: report, RTT: rtt, AttachmentGen: gen})
}
