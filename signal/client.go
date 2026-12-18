package signal

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/GetStream/getstream-go-webrtc/internal/wsdial"
	"github.com/GetStream/getstream-go-webrtc/internal/xerr"
	sfu_events "github.com/GetStream/protocol/protobuf/video/sfu/event"
	sfu_models "github.com/GetStream/protocol/protobuf/video/sfu/models"
	sfu_signal_rpc "github.com/GetStream/protocol/protobuf/video/sfu/signal_rpc"
	"github.com/twitchtv/twirp"

	"github.com/GetStream/getstream-go-webrtc/coordinator/models"
	"github.com/GetStream/getstream-go-webrtc/event"
	"github.com/GetStream/getstream-go-webrtc/internal/rtretry"
	"github.com/GetStream/getstream-go-webrtc/logger"
	"github.com/GetStream/getstream-go-webrtc/rtcstats"
	"github.com/GetStream/getstream-go-webrtc/websocket"
)

type Option func(*options)

// Health check timings. The client sends a health check every HealthCheckInterval
// and treats the connection as dead once HealthCheckTimeout has passed with no
// response. These match the Swift SDK; being roughly twice as fast as a 10s/20s
// pair to notice a dead SFU directly shortens every outage.
const (
	DefaultHealthCheckInterval = 5 * time.Second
	DefaultHealthCheckTimeout  = 15 * time.Second

	// DefaultReadTimeout is the websocket read deadline. It is the last-resort
	// backstop behind the health check, so it only needs to be comfortably
	// longer than DefaultHealthCheckTimeout.
	DefaultReadTimeout = 30 * time.Second

	// DefaultJoinTimeout bounds Dial and Join when the caller's context has no
	// deadline, so a silent or half-open SFU websocket cannot block forever.
	DefaultJoinTimeout = 10 * time.Second
)

type options struct {
	reconnect   bool
	format      websocket.Format
	logger      logger.ILogger
	withTracing bool

	healthCheckInterval time.Duration
	healthCheckTimeout  time.Duration
	readTimeout         time.Duration

	dial         func(ctx context.Context, network, addr string) (net.Conn, error)
	tlsConfig    *tls.Config
	rpcTransport http.RoundTripper
	transport    http.RoundTripper
}

// WithRPCTransport sends the RPCs through rt, which may be shared with other clients so
// a later call to the same SFU reuses an open connection. WithTLSConfig overrides it:
// the RPCs then get a transport of their own.
func WithRPCTransport(rt http.RoundTripper) Option {
	return func(o *options) {
		o.rpcTransport = rt
	}
}

// WithTLSConfig sets the TLS configuration of the websocket and the RPC connections, so a
// test can trust its own certificate.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *options) {
		o.tlsConfig = cfg
	}
}

// WithDialContext opens the websocket and the RPC connections through dial instead of a
// plain net.Dialer.
func WithDialContext(dial func(ctx context.Context, network, addr string) (net.Conn, error)) Option {
	return func(o *options) {
		o.dial = dial
	}
}

func WithLogger(l logger.ILogger) Option {
	return func(o *options) {
		o.logger = l
	}
}

func WithTracing() Option {
	return func(o *options) {
		o.withTracing = true
	}
}

// WithHealthCheck overrides how often health checks are sent and how long the
// client waits for a response before declaring the connection dead. Non-positive
// values keep the defaults.
func WithHealthCheck(interval, timeout time.Duration) Option {
	return func(o *options) {
		if interval > 0 {
			o.healthCheckInterval = interval
		}
		if timeout > 0 {
			o.healthCheckTimeout = timeout
		}
	}
}

// WithReadTimeout overrides the websocket read deadline. Non-positive values
// keep the default.
func WithReadTimeout(timeout time.Duration) Option {
	return func(o *options) {
		if timeout > 0 {
			o.readTimeout = timeout
		}
	}
}

var defaultOptions = options{
	healthCheckInterval: DefaultHealthCheckInterval,
	healthCheckTimeout:  DefaultHealthCheckTimeout,
	readTimeout:         DefaultReadTimeout,
}

var _ sfu_signal_rpc.SignalServer = (*Client)(nil)

type Client struct {
	rpc     atomic.Value
	fastRPC atomic.Value
	options

	signalEventStore *event.Store[*sfu_events.SfuEvent]
	handler          Handler

	lastHealthCheckNanos atomic.Int64
	conn                 atomic.Pointer[websocket.Connection[sfu_events.SfuEvent, sfu_events.SfuRequest]]
	cred                 atomic.Pointer[models.Credentials]
	// dialedAtNanos is when the last websocket to the SFU finished opening.
	dialedAtNanos atomic.Int64

	disconnected atomic.Bool
	// detached stops events from reaching the Handler while still recording them
	// in the event store. Used during a migration, where the old SFU keeps
	// streaming media but must no longer drive the call's state.
	detached atomic.Bool

	Tracing atomic.Pointer[rtcstats.TraceBuffer]
}

func (c *Client) getRPC() sfu_signal_rpc.SignalServer {
	return c.rpc.Load().(sfu_signal_rpc.SignalServer)
}

func (c *Client) setRPC(rpc sfu_signal_rpc.SignalServer) {
	c.rpc.Store(rpc)
}

func (c *Client) SetPublisher(ctx context.Context, request *sfu_signal_rpc.SetPublisherRequest) (*sfu_signal_rpc.SetPublisherResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCSetPublisherEvent, request)
	resp, err := c.getRPC().SetPublisher(ctx, request)
	if err != nil {
		return resp, err
	}
	c.Tracing.Load().Emit(rtcstats.SignalRPCSetPublisherResponseEvent, resp)
	return resp, nil
}

func (c *Client) SendAnswer(ctx context.Context, request *sfu_signal_rpc.SendAnswerRequest) (*sfu_signal_rpc.SendAnswerResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCSendAnswerEvent, request)
	resp, err := c.getRPC().SendAnswer(ctx, request)
	if err != nil {
		return resp, err
	}
	c.Tracing.Load().Emit(rtcstats.SignalRPCSendAnswerResponseEvent, resp)
	return resp, nil
}

func (c *Client) IceTrickle(ctx context.Context, trickle *sfu_models.ICETrickle) (*sfu_signal_rpc.ICETrickleResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCIceTrickleEvent, trickle)
	return c.getRPC().IceTrickle(ctx, trickle)
}

func (c *Client) UpdateSubscriptions(ctx context.Context, request *sfu_signal_rpc.UpdateSubscriptionsRequest) (*sfu_signal_rpc.UpdateSubscriptionsResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCUpdateSubscriptionsEvent, request)
	resp, err := c.getRPC().UpdateSubscriptions(ctx, request)
	if err != nil {
		return resp, err
	}
	c.Tracing.Load().Emit(rtcstats.SignalRPCUpdateSubscriptionsResponseEvent, resp)
	return resp, nil
}

func (c *Client) UpdateMuteStates(ctx context.Context, request *sfu_signal_rpc.UpdateMuteStatesRequest) (*sfu_signal_rpc.UpdateMuteStatesResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCUpdateMuteStatesEvent, request)
	return c.getRPC().UpdateMuteStates(ctx, request)
}

func (c *Client) IceRestart(ctx context.Context, request *sfu_signal_rpc.ICERestartRequest) (*sfu_signal_rpc.ICERestartResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCIceRestartEvent, request)
	return c.getRPC().IceRestart(ctx, request)
}

func (c *Client) SendStats(ctx context.Context, request *sfu_signal_rpc.SendStatsRequest) (*sfu_signal_rpc.SendStatsResponse, error) {
	return c.getRPC().SendStats(ctx, request)
}

func (c *Client) SendMetrics(ctx context.Context, request *sfu_signal_rpc.SendMetricsRequest) (*sfu_signal_rpc.SendMetricsResponse, error) {
	return c.getRPC().SendMetrics(ctx, request)
}

func (c *Client) StartNoiseCancellation(ctx context.Context, request *sfu_signal_rpc.StartNoiseCancellationRequest) (*sfu_signal_rpc.StartNoiseCancellationResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCStartNoiseCancellationEvent, request)
	return c.getRPC().StartNoiseCancellation(ctx, request)
}

func (c *Client) StopNoiseCancellation(ctx context.Context, request *sfu_signal_rpc.StopNoiseCancellationRequest) (*sfu_signal_rpc.StopNoiseCancellationResponse, error) {
	c.Tracing.Load().Emit(rtcstats.SignalRPCStopNoiseCancellationEvent, request)
	return c.getRPC().StopNoiseCancellation(ctx, request)
}

func NewClient(cred models.Credentials, handler Handler, opts ...Option) *Client {
	o := defaultOptions
	for _, opt := range opts {
		opt(&o)
	}
	if o.logger == nil {
		o.logger = logger.Noop{}
	}
	o.transport = http.DefaultTransport
	switch {
	case o.rpcTransport != nil && o.tlsConfig == nil:
		o.transport = o.rpcTransport
	case o.dial != nil || o.tlsConfig != nil:
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if o.dial != nil {
			tr.DialContext = o.dial
		}
		tr.TLSClientConfig = o.tlsConfig
		o.transport = tr
	}
	client := &Client{
		options: o,
		signalEventStore: event.NewStore(func(e *sfu_events.SfuEvent) any {
			return e.GetEventPayload()
		}),
		handler: handler,
	}
	if o.withTracing {
		client.Tracing.Store(rtcstats.NewClientTraceBuffer(""))
	}
	client.SetCredentials(cred)
	return client
}

func (c *Client) getSignalRPCClient(cred models.Credentials) sfu_signal_rpc.SignalServer {
	clientCreator := sfu_signal_rpc.NewSignalServerProtobufClient
	if c.format == websocket.FormatText {
		clientCreator = sfu_signal_rpc.NewSignalServerJSONClient
	}
	return clientCreator(cred.Server.URL, c.rpcHTTPClient(), c.rpcClientOptions(cred)...)
}

// getFastJoinRPCClient is the FastJoinServer twin of getSignalRPCClient: same base URL,
// HTTP client and authorization.
func (c *Client) getFastJoinRPCClient(cred models.Credentials) sfu_signal_rpc.FastJoinServer {
	clientCreator := sfu_signal_rpc.NewFastJoinServerProtobufClient
	if c.format == websocket.FormatText {
		clientCreator = sfu_signal_rpc.NewFastJoinServerJSONClient
	}
	// FastJoin gets longer than the other RPCs: it is the whole join (a ~7 KB request, the SFU
	// creating the participant and both answers) and, on a lossy link, a new TCP connection
	// whose SYN retransmits alone take 1 s, then 3 s.
	httpClient := c.rpcHTTPClient()
	httpClient.Timeout = FastJoinRPCTimeout
	return clientCreator(cred.Server.URL, httpClient, c.rpcClientOptions(cred)...)
}

// FastJoinRPCTimeout bounds the FastJoin request; other signalling RPCs get rpcTimeout.
const FastJoinRPCTimeout = 10 * time.Second

const rpcTimeout = 5 * time.Second

func (c *Client) rpcHTTPClient() *http.Client {
	return &http.Client{
		Timeout:   rpcTimeout,
		Transport: rtretry.NewRoundTripperRetryer(c.transport),
	}
}

func (c *Client) rpcClientOptions(cred models.Credentials) []twirp.ClientOption {
	return []twirp.ClientOption{
		twirp.WithClientPathPrefix(""),
		twirp.WithClientInterceptors(twirpAuthInterceptor(cred.Token)),
	}
}

func (c *Client) SetCredentials(cred models.Credentials) {
	c.cred.Store(&cred)
	c.setRPC(c.getSignalRPCClient(cred))
	c.fastRPC.Store(c.getFastJoinRPCClient(cred))
}

// FastJoin joins the SFU in one request: it loads the call from Redis bus state
// if needed, answers the publisher offer and returns the subscriber offer. The
// websocket then attaches to the participant it created: Connect with a JoinRequest
// that has AttachFastJoin set.
func (c *Client) FastJoin(ctx context.Context, request *sfu_signal_rpc.FastJoinRequest) (*sfu_signal_rpc.FastJoinResponse, error) {
	return c.fastRPC.Load().(sfu_signal_rpc.FastJoinServer).FastJoin(ctx, request)
}

// DialedAt is when the last websocket to the SFU finished opening, or the zero time if
// none has.
func (c *Client) DialedAt() time.Time {
	nanos := c.dialedAtNanos.Load()
	if nanos == 0 {
		return time.Time{}
	}
	return time.Unix(0, nanos)
}

func (c *Client) Connect(ctx context.Context, joinRequest *sfu_events.JoinRequest) (*sfu_events.JoinResponse, error) {
	dialed, err := c.Dial(ctx)
	if err != nil {
		return nil, err
	}
	return c.Join(ctx, dialed, joinRequest)
}

// Dialed is a websocket to the SFU that has not sent its JoinRequest yet.
type Dialed struct {
	conn     *websocket.Connection[sfu_events.SfuEvent, sfu_events.SfuRequest]
	endpoint string
}

// Close drops a websocket that will not be joined.
func (d *Dialed) Close() {
	_ = d.conn.Close()
}

// Dial opens the websocket to the SFU without joining: Join sends the JoinRequest. A
// fast join dials while its FastJoin is in flight, and attaches once the SFU has
// created the participant.
func (c *Client) Dial(ctx context.Context) (*Dialed, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.joinTimeout())
		defer cancel()
	}
	endpoint := c.cred.Load().Server.WsEndpoint
	wsConn, err := wsdial.Dial(ctx, endpoint, c.dial, c.tlsConfig)
	if err != nil {
		return nil, err
	}
	c.dialedAtNanos.Store(time.Now().UnixNano())
	c.Tracing.Load().Emit(rtcstats.SignalWSOpenEvent, map[string]any{
		"url": endpoint,
	})
	codec := websocket.NewCodec[sfu_events.SfuEvent, sfu_events.SfuRequest](
		// encode
		func(s *sfu_events.SfuRequest) ([]byte, error) {
			return s.MarshalVT()
		},
		// decode
		func(bytes []byte) (*sfu_events.SfuEvent, error) {
			var msg sfu_events.SfuEvent
			err := msg.UnmarshalVT(bytes)
			if err != nil {
				return nil, err
			}
			return &msg, nil
		},
	)

	conn := websocket.NewConnection[sfu_events.SfuEvent, sfu_events.SfuRequest](wsConn, true, websocket.FormatBinary, codec)
	return &Dialed{conn: conn, endpoint: endpoint}, nil
}

// joinTimeout bounds Dial and Join when the caller's context carries no deadline.
func (c *Client) joinTimeout() time.Duration {
	if c.readTimeout > 0 && c.readTimeout < DefaultJoinTimeout {
		return c.readTimeout
	}
	return DefaultJoinTimeout
}

// Join sends joinRequest on a dialed websocket and waits for the SFU's JoinResponse.
// It takes ownership of dialed: on any error the websocket is closed.
func (c *Client) Join(ctx context.Context, dialed *Dialed, joinRequest *sfu_events.JoinRequest) (*sfu_events.JoinResponse, error) {
	conn, endpoint := dialed.conn, dialed.endpoint

	// Close the socket promptly if ctx is cancelled while Write or Read is blocked,
	// even before the deadline expires.
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})

	// Every path out of here other than a JoinResponse abandons conn: without
	// this the websocket stays open with nothing reading it, and a first join
	// retrying twenty times leaks twenty of them.
	joined := false
	defer func() {
		stopCancel()
		if !joined {
			_ = conn.Close()
		}
	}()

	// Always enforce a handshake deadline even when the caller passed a context
	// without one: an SFU that accepts the websocket and then goes quiet produces
	// no transport error, so without a deadline Write/Read would block forever.
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(c.joinTimeout())
	}

	c.Tracing.Load().Emit(rtcstats.SignalWSJoinRequestEvent, joinRequest)
	msg := &sfu_events.SfuRequest{
		RequestPayload: &sfu_events.SfuRequest_JoinRequest{
			JoinRequest: joinRequest,
		},
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return nil, xerr.Wrap(err)
	}
	if err := conn.Write(msg); err != nil {
		return nil, xerr.Wrap(err)
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		return nil, xerr.Wrap(err)
	}

	if err := conn.SetReadDeadline(deadline); err != nil {
		return nil, xerr.Wrap(err)
	}
	response, err := conn.Read()
	if err != nil {
		return nil, xerr.Wrap(err)
	}
	// readLoop sets a deadline per read; clear this one so it is not what a
	// later read is measured against.
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return nil, xerr.Wrap(err)
	}

	switch response.EventPayload.(type) {
	case *sfu_events.SfuEvent_JoinResponse:
		if !stopCancel() {
			// ctx was cancelled concurrently and AfterFunc is closing conn; do not
			// install an already-closing connection.
			if ctx.Err() != nil {
				return nil, xerr.Wrap(ctx.Err())
			}
			return nil, xerr.Error("join cancelled")
		}
		joined = true
		// Install conn and seed lastHealthCheckNanos BEFORE starting
		// readLoop/pingHandler so an immediate read error's CompareAndSwap(conn, nil)
		// cannot race ahead of Store and pingHandler cannot observe a stale timestamp
		// from an earlier connection on the same signal.Client.
		c.lastHealthCheckNanos.Store(time.Now().UnixNano())
		if prev := c.conn.Swap(conn); prev != nil && prev != conn {
			_ = prev.Close()
		}
		go c.readLoop(conn)
		go c.pingHandler(conn)
		c.handle(response)
		return response.GetJoinResponse(), nil
	case *sfu_events.SfuEvent_Error:
		merr := response.GetError().GetError()
		err = NewError(merr.GetCode(), merr.GetMessage(), merr.GetShouldRetry())
		c.handle(response)
		return nil, fmt.Errorf("error response from server(%s): %w", endpoint, err)
	default:
		return nil, fmt.Errorf("unexpected response from server(%s): %v", endpoint, response)
	}
}

func (c *Client) GetConnection() *websocket.Connection[sfu_events.SfuEvent, sfu_events.SfuRequest] {
	return c.conn.Load()
}

func (c *Client) pingHandler(conn *websocket.Connection[sfu_events.SfuEvent, sfu_events.SfuRequest]) {
	defer func() {
		_ = conn.Close()
		c.conn.CompareAndSwap(conn, nil)
	}()
	ticker := time.NewTicker(c.healthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-conn.Liveness():
			return
		case <-ticker.C:
		}
		// Closing the connection is what wakes the call's health monitor, so the
		// sooner a silent SFU is detected the sooner the reconnect starts.
		if time.Since(time.Unix(0, c.lastHealthCheckNanos.Load())) > c.healthCheckTimeout {
			c.logger.Warn("sfu health check failed, closing connection")
			return
		}

		if conn.IsClosed() {
			return
		}

		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		err := conn.Write(&sfu_events.SfuRequest{
			RequestPayload: &sfu_events.SfuRequest_HealthCheckRequest{
				HealthCheckRequest: &sfu_events.HealthCheckRequest{},
			},
		})
		_ = conn.SetWriteDeadline(time.Time{})
		if err != nil {
			c.logger.Error("failed to send health check request", err)
			return
		}
	}
}

func (c *Client) readLoop(conn *websocket.Connection[sfu_events.SfuEvent, sfu_events.SfuRequest]) {
	c.lastHealthCheckNanos.Store(time.Now().UnixNano())
	defer func() {
		_ = conn.Close()
		// Only clear the pointer if it still refers to this connection. A
		// reconnect may already have installed a newer one, and blindly storing
		// nil would make the healthy connection look lost.
		c.conn.CompareAndSwap(conn, nil)
	}()
	for {
		if err := conn.SetReadDeadline(time.Now().Add(c.readTimeout)); err != nil {
			c.logger.Error("failed to set read deadline", xerr.Wrap(err))
			return
		}
		msg, err := conn.Read()
		if err != nil {
			var decError websocket.DecodeError
			if errors.As(err, &decError) {
				continue
			}
			if !c.disconnected.Load() {
				c.logger.Error("failed to read message", xerr.Wrap(err))
			}
			return
		}

		if _, ok := msg.GetEventPayload().(*sfu_events.SfuEvent_HealthCheckResponse); ok {
			c.lastHealthCheckNanos.Store(time.Now().UnixNano())
		}
		c.handle(msg)
	}
}

func (c *Client) handle(msg *sfu_events.SfuEvent) {
	// A handler panic would otherwise take down readLoop's goroutine, and with it
	// the whole process. Log which event caused it so the panic is actionable.
	defer func() {
		if r := recover(); r != nil {
			c.logger.Errorw("panic handling sfu event", fmt.Errorf("%v", r),
				"event", fmt.Sprintf("%T", msg.GetEventPayload()),
				"stack", string(debug.Stack()))
		}
	}()
	if c.signalEventStore != nil {
		c.signalEventStore.Intercept(msg)
	}
	// The store is fed first on purpose: a detached client still has to deliver
	// ParticipantMigrationComplete to whoever is awaiting it.
	if c.detached.Load() {
		return
	}
	c.handler.RawHandler(msg)
	switch m := msg.EventPayload.(type) {
	case *sfu_events.SfuEvent_HealthCheckResponse:
		c.handler.OnHealthCheckResponse(m)
	case *sfu_events.SfuEvent_JoinResponse:
		c.Tracing.Load().Emit(rtcstats.SignalWSJoinResponseEvent, m.JoinResponse)
		c.handler.OnJoinResponse(m)
	case *sfu_events.SfuEvent_Error:
		c.Tracing.Load().Emit(rtcstats.SignalWSErrorEvent, m.Error)
		c.handler.OnError(m)
	case *sfu_events.SfuEvent_CallEnded:
		c.Tracing.Load().Emit(rtcstats.SignalWSCallEndedEvent, m.CallEnded)
		c.handler.OnCallEnded(m)
	case *sfu_events.SfuEvent_CallGrantsUpdated:
		c.Tracing.Load().Emit(rtcstats.SignalWSCallGrantsUpdatedEvent, m.CallGrantsUpdated)
		c.handler.OnCallGrantsUpdated(m)
	case *sfu_events.SfuEvent_GoAway:
		c.Tracing.Load().Emit(rtcstats.SignalWSGoAwayEvent, m.GoAway)
		c.handler.OnGoAway(m)
	case *sfu_events.SfuEvent_IceRestart:
		c.Tracing.Load().Emit(rtcstats.SignalWSIceRestartEvent, m.IceRestart)
		c.handler.OnIceRestart(m)
	case *sfu_events.SfuEvent_PinsUpdated:
		c.handler.OnPinsUpdated(m)
	case *sfu_events.SfuEvent_ParticipantMigrationComplete:
		// Consumed through the event store by Call.migrate, which awaits it;
		// there is no Handler callback for it.
		c.logger.Debug("participant migration complete")
	case *sfu_events.SfuEvent_SubscriberOffer:
		c.Tracing.Load().Emit(rtcstats.SignalWSSubscriberOfferEvent, m.SubscriberOffer)
		c.handler.OnSubscriberOffer(m)
	case *sfu_events.SfuEvent_PublisherAnswer:
		c.Tracing.Load().Emit(rtcstats.SignalWSPublisherAnswerEvent, m.PublisherAnswer)
		c.handler.OnPublisherAnswer(m)
	case *sfu_events.SfuEvent_ConnectionQualityChanged:
		c.Tracing.Load().Emit(rtcstats.SignalWSConnectionQualityChangedEvent, m.ConnectionQualityChanged)
		c.handler.OnConnectionQualityChanged(m)
	case *sfu_events.SfuEvent_AudioLevelChanged:
		c.handler.OnAudioLevelChanged(m)
	case *sfu_events.SfuEvent_IceTrickle:
		c.Tracing.Load().Emit(rtcstats.SignalWSIceTrickleEvent, m.IceTrickle)
		c.handler.OnIceTrickle(m)
	case *sfu_events.SfuEvent_ChangePublishQuality:
		c.Tracing.Load().Emit(rtcstats.SignalWSChangePublishQualityEvent, m.ChangePublishQuality)
		c.handler.OnChangePublishQuality(m)
	case *sfu_events.SfuEvent_ChangePublishOptions:
		c.handler.OnChangePublishOptions(m)
	case *sfu_events.SfuEvent_InboundStateNotification:
		c.handler.OnInboundStateNotification(m)
	case *sfu_events.SfuEvent_ParticipantJoined:
		c.Tracing.Load().Emit(rtcstats.SignalWSParticipantJoinedEvent, m.ParticipantJoined)
		c.handler.OnParticipantJoined(m)
	case *sfu_events.SfuEvent_ParticipantLeft:
		c.Tracing.Load().Emit(rtcstats.SignalWSParticipantLeftEvent, m.ParticipantLeft)
		c.handler.OnParticipantLeft(m)
	case *sfu_events.SfuEvent_DominantSpeakerChanged:
		c.handler.OnDominantSpeakerChanged(m)
	case *sfu_events.SfuEvent_TrackPublished:
		c.Tracing.Load().Emit(rtcstats.SignalWSTrackPublishedEvent, m.TrackPublished)
		c.handler.OnTrackPublished(m)
	case *sfu_events.SfuEvent_TrackUnpublished:
		c.Tracing.Load().Emit(rtcstats.SignalWSTrackUnpublishedEvent, m.TrackUnpublished)
		c.handler.OnTrackUnpublished(m)
	case *sfu_events.SfuEvent_AudioReceiveSlotBound:
		c.handler.OnAudioReceiveSlotBound(m)
	default:
		c.logger.Warnf("unexpected message: %v", msg)
	}
}

// SendLeaveCallRequest tells the SFU the participant is leaving gracefully.
//
// sessionID must be the session ID of the current session, i.e. the one sent in
// JoinRequest.SessionId and in every signalling RPC. It changes on a REJOIN, so
// the caller passes it per request rather than the client caching it.
func (c *Client) SendLeaveCallRequest(sessionID, reason string) error {
	if c == nil {
		return nil
	}
	conn := c.conn.Load()
	if conn == nil {
		return nil
	}
	leaveRequest := &sfu_events.SfuRequest{
		RequestPayload: &sfu_events.SfuRequest_LeaveCallRequest{
			LeaveCallRequest: &sfu_events.LeaveCallRequest{
				SessionId: sessionID,
				Reason:    reason,
			},
		},
	}
	_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	if err := conn.Write(leaveRequest); err != nil {
		return err
	}
	return nil
}

// Detach stops delivering events to the Handler. The websocket stays open and
// the event store keeps recording, so awaiters still fire. This is what lets a
// migration keep the old SFU's media flowing while the new one takes over the
// call's state.
func (c *Client) Detach() {
	c.detached.Store(true)
}

// IsDetached reports whether Detach has been called.
func (c *Client) IsDetached() bool {
	return c.detached.Load()
}

func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	conn := c.conn.Load()
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (c *Client) Disconnect(forGood bool) error {
	if c == nil {
		return nil
	}
	if forGood {
		c.disconnected.Store(true)
	}
	// Drop the handle first so GetConnection reports the disconnect even if
	// the close frame races the read loop already tearing the socket down.
	conn := c.conn.Swap(nil)
	if conn == nil {
		return nil
	}
	err := conn.Disconnect(forGood)
	if err != nil && conn.IsClosed() {
		return nil
	}
	return err
}

func twirpAuthInterceptor(token string) twirp.Interceptor {
	return func(next twirp.Method) twirp.Method {
		return func(ctx context.Context, req any) (any, error) {
			headers := http.Header{
				"Authorization": []string{"Bearer " + token},
			}
			ctx, err := twirp.WithHTTPRequestHeaders(ctx, headers)
			if err != nil {
				return nil, err
			}
			return next(ctx, req)
		}
	}
}
