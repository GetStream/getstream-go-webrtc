// Package coordinator talks to the Stream Video coordinator: the REST call
// that joins a call and hands back SFU credentials, and the websocket that
// delivers call events.
package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/GetStream/getstream-go-webrtc/coordinator/models"
	"github.com/GetStream/getstream-go-webrtc/event"
	"github.com/GetStream/getstream-go-webrtc/internal/rtretry"
	"github.com/GetStream/getstream-go-webrtc/internal/xerr"
	"github.com/GetStream/getstream-go-webrtc/jointrace"
	"github.com/GetStream/getstream-go-webrtc/logger"
)

// TokenProvider returns a Stream JWT for the given user.
type TokenProvider func(userID string) (string, error)

// StaticTokenProvider returns a TokenProvider that always yields the same token.
func StaticTokenProvider(token string) TokenProvider {
	return func(string) (string, error) {
		return token, nil
	}
}

type Option func(*options)

type options struct {
	apiURL        string
	wsURL         string
	tokenProvider TokenProvider
	versionHeader string
	logger        logger.ILogger
	enableWs      bool
	dial          func(ctx context.Context, network, addr string) (net.Conn, error)
	transport     *http.Transport
	joinQuery     url.Values

	healthCheckInterval time.Duration
	healthCheckTimeout  time.Duration
}

var defaultOptions = options{
	apiURL:              "https://video.stream-io-api.com",
	wsURL:               "wss://video.stream-io-api.com/api/v2/connect",
	logger:              logger.Noop{},
	enableWs:            true,
	healthCheckInterval: defaultHealthCheckInterval,
	healthCheckTimeout:  defaultHealthCheckTimeout,
}

// WithoutWebsocket disables the coordinator event websocket. The join REST
// call still works; the client just receives no coordinator events.
func WithoutWebsocket() Option {
	return func(o *options) {
		o.enableWs = false
	}
}

// WithHealthCheck overrides how often the websocket sends a health check (20 s) and
// how long one may go unanswered (3 s) before the connection is closed as dead.
// Non-positive values keep the defaults.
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

// WithVersionHeader sets the SDK version reported to the coordinator.
func WithVersionHeader(v string) Option {
	return func(o *options) {
		o.versionHeader = v
	}
}

// ApiURL overrides the coordinator REST endpoint.
func ApiURL(apiURL string) Option {
	return func(o *options) {
		o.apiURL = apiURL
	}
}

// WithWsURL overrides the coordinator websocket endpoint.
func WithWsURL(wsURL string) Option {
	return func(o *options) {
		o.wsURL = wsURL
	}
}

// WithDialContext opens the REST and websocket connections through dial instead of a
// plain net.Dialer.
func WithDialContext(dial func(ctx context.Context, network, addr string) (net.Conn, error)) Option {
	return func(o *options) {
		o.dial = dial
	}
}

// WithHTTPTransport sends the REST requests through t, which may be shared with other
// clients so their connections are reused. WithDialContext then applies only to the
// websocket: t dials on its own.
func WithHTTPTransport(t *http.Transport) Option {
	return func(o *options) {
		o.transport = t
	}
}

// WithJoinQuery adds q to the query string of every join request. The coordinator
// reads SFU pinning from there: sfu_id picks one SFU, pin_to_tag one SFU tag.
func WithJoinQuery(q url.Values) Option {
	return func(o *options) {
		o.joinQuery = q
	}
}

// WithLogger sets the logger. Without it the client logs nothing.
func WithLogger(l logger.ILogger) Option {
	return func(o *options) {
		o.logger = l
	}
}

// CoordinatorClientInterface is the coordinator surface the SDK depends on.
//
//go:generate go run github.com/matryer/moq@v0.5.3 -out mocks/mock_coordinator_client.go -pkg mocks . CoordinatorClientInterface
type CoordinatorClientInterface interface {
	JoinCall(
		ctx context.Context,
		_type string,
		id string,
		joinCallRequest models.JoinCallRequest,
	) (models.JoinCallResponse, error)

	FastJoinCall(
		ctx context.Context,
		_type string,
		id string,
		joinCallRequest models.JoinCallRequest,
	) (models.FastJoinCallResponse, error)

	WatchCall(ctx context.Context, _type, id, connectionID string) error

	Connect(
		ctx context.Context,
		joinRequest *models.WSAuthMessage,
	) (*models.ConnectedEvent, error)

	// Disconnected is closed once the websocket the last successful Connect opened
	// is gone; nil before that.
	Disconnected() <-chan struct{}

	GetInterceptor() *event.Store[models.WebsocketEvent]

	Close() error
}

// SFUProbeFeedbackReporter is an optional coordinator capability for reporting
// background SFU candidate probe measurements.
type SFUProbeFeedbackReporter interface {
	ReportSFUProbeFeedback(ctx context.Context, _type, id string, req models.ReportSFUProbeFeedbackRequest) error
}

// PinnedJoinCaller is an optional coordinator capability for joining a call
// pinned to a specific target SFU (used when migrating to a probed better SFU).
type PinnedJoinCaller interface {
	JoinCallPinned(ctx context.Context, _type, id string, joinCallRequest models.JoinCallRequest, targetSFUID string) (models.JoinCallResponse, error)
}

// Client implements CoordinatorClientInterface.
type Client struct {
	options
	apiKey string
	userID string
	token  atomic.Pointer[string]

	*wsclient

	interceptor *event.Store[models.WebsocketEvent]
	handler     Handler
	httpClient  *http.Client
	transport   *http.Transport
}

var _ CoordinatorClientInterface = (*Client)(nil)

func NewClient(apiKey, userID string, tokenProvider TokenProvider, handler Handler, opts ...Option) (*Client, error) {
	o := defaultOptions
	for _, opt := range opts {
		opt(&o)
	}

	o.tokenProvider = tokenProvider
	c := &Client{
		apiKey:  apiKey,
		userID:  userID,
		options: o,
		handler: handler,
	}

	token, err := tokenProvider(userID)
	if err != nil {
		return nil, xerr.Wrapf(err, "get token for user %q", userID)
	}
	c.token.Store(&token)

	u, err := url.Parse(o.wsURL)
	if err != nil {
		return nil, xerr.Wrapf(err, "parse websocket url %q", o.wsURL)
	}
	v := u.Query()
	v.Add("api_key", apiKey)
	v.Add("user_id", userID)
	v.Add("stream-auth-type", "jwt")
	u.RawQuery = v.Encode()

	c.interceptor = event.NewStore(func(e models.WebsocketEvent) any {
		return e
	})

	if c.enableWs {
		c.wsclient = newWsClient(u.String(), c)
	}

	c.transport = o.transport
	if c.transport == nil {
		// A transport of its own: a new client starts cold, and its joins reuse only the
		// connections it opened itself.
		c.transport = http.DefaultTransport.(*http.Transport).Clone()
		if o.dial != nil {
			c.transport.DialContext = o.dial
		}
	}
	c.httpClient = &http.Client{
		Timeout:   5 * time.Second,
		Transport: rtretry.NewRoundTripperRetryer(c.transport),
	}
	return c, nil
}

// JoinCall joins a call and returns the SFU credentials for it. It carries no
// websocket connection id, so it never waits for the websocket: WatchCall
// subscribes the connection to the call's events once it is up.
func (c *Client) JoinCall(
	ctx context.Context,
	_type string,
	id string,
	joinCallRequest models.JoinCallRequest,
) (models.JoinCallResponse, error) {
	var response models.JoinCallResponse
	err := c.makeRequest(ctx, http.MethodPost, "/api/v2/video/call/{type}/{id}/join",
		map[string]any{
			"type": _type,
			"id":   id,
		},
		c.joinQueryParams(), joinCallRequest, &response)
	return response, xerr.Wrapf(err, "join call %s:%s", _type, id)
}

// FastJoinCall is JoinCall for the fast join: instead of credentials for one SFU the
// coordinator has already set the call up on, it publishes call settings and explicit
// per-SFU allow keys to the shard bus and returns candidate SFUs. A coordinator without
// the endpoint answers 404, which IsNotFound reports.
func (c *Client) FastJoinCall(
	ctx context.Context,
	_type string,
	id string,
	joinCallRequest models.JoinCallRequest,
) (models.FastJoinCallResponse, error) {
	var response models.FastJoinCallResponse
	err := c.makeRequest(ctx, http.MethodPost, "/api/v2/video/call/{type}/{id}/fast_join",
		map[string]any{
			"type": _type,
			"id":   id,
		},
		c.joinQueryParams(), joinCallRequest, &response)
	return response, xerr.Wrapf(err, "fast join call %s:%s", _type, id)
}

// JoinCallPinned joins a call pinned to targetSFUID via the coordinator's
// sfu_id query parameter (used when migrating to a substantially better SFU).
func (c *Client) JoinCallPinned(
	ctx context.Context,
	_type string,
	id string,
	joinCallRequest models.JoinCallRequest,
	targetSFUID string,
) (models.JoinCallResponse, error) {
	var response models.JoinCallResponse
	query := c.joinQueryParams()
	if targetSFUID != "" {
		query["sfu_id"] = targetSFUID
	}
	err := c.makeRequest(ctx, http.MethodPost, "/api/v2/video/call/{type}/{id}/join",
		map[string]any{
			"type": _type,
			"id":   id,
		},
		query, joinCallRequest, &response)
	return response, xerr.Wrapf(err, "join call pinned %s:%s -> %s", _type, id, targetSFUID)
}

// ReportSFUProbeFeedback submits background SFU candidate probe measurements
// to the coordinator for best-SFU selection model training.
func (c *Client) ReportSFUProbeFeedback(
	ctx context.Context,
	_type string,
	id string,
	req models.ReportSFUProbeFeedbackRequest,
) error {
	if len(req.Probes) == 0 {
		return nil
	}
	var response json.RawMessage
	err := c.makeRequest(ctx, http.MethodPost, "/api/v2/video/call/{type}/{id}/sfu_probe_feedback",
		map[string]any{
			"type": _type,
			"id":   id,
		},
		nil, req, &response)
	return xerr.Wrapf(err, "report sfu probe feedback %s:%s", _type, id)
}

func (c *Client) joinQueryParams() map[string]any {
	query := map[string]any{}
	for k := range c.joinQuery {
		query[k] = c.joinQuery.Get(k)
	}
	return query
}

// WatchCall subscribes the websocket connection connectionID to the call's
// events. The coordinator's GetCall does that for a client-side request that
// carries a connection_id; the call state it returns is discarded.
func (c *Client) WatchCall(ctx context.Context, _type, id, connectionID string) error {
	var response json.RawMessage
	err := c.makeRequest(ctx, http.MethodGet, "/api/v2/video/call/{type}/{id}",
		map[string]any{
			"type": _type,
			"id":   id,
		},
		map[string]any{"connection_id": connectionID, "members_limit": 0}, nil, &response)
	return xerr.Wrapf(err, "watch call %s:%s", _type, id)
}

// SetToken replaces the token the REST requests carry, after the old one expired.
func (c *Client) SetToken(token string) {
	c.token.Store(&token)
}

func (c *Client) Close() error {
	c.transport.CloseIdleConnections()
	if c.wsclient != nil {
		return c.wsclient.Close()
	}
	return nil
}

// Warm sends the cheapest authenticated request there is, GET /hi, which the Stream edge
// answers without the coordinator, so the client's connection to the edge is open, or
// stays open, for the next join. Any answer will do.
func (c *Client) Warm(ctx context.Context) error {
	r, err := c.newRequest(ctx, http.MethodGet, "/hi", nil, nil, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(r)
	if err != nil {
		return xerr.Wrapf(err, "GET /hi")
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.Body.Close()
}

func (c *Client) makeRequest(ctx context.Context, method, path string, pathParams, queryParams map[string]any, request, response any) error {
	r, err := c.newRequest(ctx, method, path, pathParams, queryParams, request)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(r)
	if err != nil {
		return xerr.Wrapf(err, "%s %s", method, path)
	}
	defer resp.Body.Close()
	jointrace.ServerTiming(ctx, resp.Header.Get("Server-Timing"))

	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return statusError(resp.StatusCode, body)
	}

	if err := json.NewDecoder(resp.Body).Decode(response); err != nil {
		// Classified rather than wrapped: a body the models cannot read will not read any
		// better on a second attempt, and an unclassified error counts as retryable, which
		// had connectWithRetries spinning on a join that had already succeeded.
		return NewError(0, fmt.Sprintf("decode response: %v", err), false)
	}
	return nil
}

// newRequest builds an authenticated request to the coordinator.
func (c *Client) newRequest(ctx context.Context, method, path string, pathParams, queryParams map[string]any, request any) (*http.Request, error) {
	path = replaceTemplate(path, pathParams)
	u, err := url.Parse(c.apiURL + path)
	if err != nil {
		return nil, xerr.Wrapf(err, "parse url %q", c.apiURL+path)
	}

	q := u.Query()
	for k, v := range queryParams {
		q.Add(k, toString(v))
	}

	q.Add("api_key", c.apiKey)
	q.Add("user_id", c.userID)
	q.Add("stream-auth-type", "jwt")
	u.RawQuery = q.Encode()

	var body io.Reader
	if request != nil {
		b, err := json.Marshal(request)
		if err != nil {
			return nil, xerr.Wrapf(err, "marshal request")
		}
		body = bytes.NewReader(b)
	}

	r, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, xerr.Wrapf(err, "build request")
	}

	// The coordinator expects the raw JWT, not a Bearer-prefixed one.
	if token := c.token.Load(); token != nil {
		r.Header.Set("authorization", *token)
	}
	if c.versionHeader != "" {
		r.Header.Set("X-Stream-Client", c.versionHeader)
	}
	return r, nil
}

// statusError turns a non-2xx response into an Error carrying the coordinator's own error
// code, retryable only when the server rather than the request is at fault.
func statusError(status int, body []byte) *Error {
	retry := status == http.StatusTooManyRequests || status/100 == 5

	var reported models.APIError
	var e *Error
	if err := json.Unmarshal(body, &reported); err == nil && reported.Message != "" {
		e = NewError(int(reported.Code), reported.Message, retry)
	} else {
		e = NewError(0, fmt.Sprintf("unexpected status code %d: %s", status, body), retry)
	}
	e.Status = status
	return e
}

// RawHandler forwards an event to the interceptors without going through the
// typed Handler callbacks.
func (c *Client) RawHandler(e models.WebsocketEvent) {
	if c.interceptor == nil {
		return
	}
	c.interceptor.Intercept(e)
}

// GetInterceptor returns the event store the Handle*/Await* helpers register on.
func (c *Client) GetInterceptor() *event.Store[models.WebsocketEvent] {
	return c.interceptor
}

func replaceTemplate(path string, params map[string]any) string {
	for key, value := range params {
		path = strings.ReplaceAll(path, "{"+key+"}", url.PathEscape(toString(value)))
	}
	return path
}

func toString(value any) string {
	if value == nil {
		return ""
	}

	if stringer, ok := value.(fmt.Stringer); ok {
		return stringer.String()
	}

	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Ptr:
		if v.IsNil() {
			return ""
		}
		return toString(v.Elem().Interface())

	case reflect.String:
		return v.String()

	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10)

	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10)

	case reflect.Float32, reflect.Float64:
		return strconv.FormatFloat(v.Float(), 'f', -1, 64)

	case reflect.Bool:
		return strconv.FormatBool(v.Bool())

	case reflect.Slice, reflect.Array:
		var result string
		for i := range v.Len() {
			if i > 0 {
				result += ", "
			}
			result += toString(v.Index(i).Interface())
		}
		return "[" + result + "]"

	case reflect.Map:
		var result string
		for _, key := range v.MapKeys() {
			if result != "" {
				result += ", "
			}
			result += fmt.Sprintf("%v: %v", toString(key.Interface()), toString(v.MapIndex(key).Interface()))
		}
		return "{" + result + "}"

	case reflect.Struct:
		return fmt.Sprintf("%#v", value)
	}

	return fmt.Sprintf("%v", value)
}

// RemoveHandler unregisters an event handler.
type RemoveHandler func()

// EventInterceptorProvider is implemented by anything that owns an event store,
// so the helpers below work with both the client and the SDK types embedding it.
type EventInterceptorProvider interface {
	GetInterceptor() *event.Store[models.WebsocketEvent]
}

// HandleEvent calls onEvent for every event of type T.
func HandleEvent[T Events](client EventInterceptorProvider, onEvent func(T)) RemoveHandler {
	handler := func(e models.WebsocketEvent) {
		if t, ok := e.(T); ok {
			onEvent(t)
		}
	}
	return RemoveHandler(client.GetInterceptor().AddInterceptor(handler))
}

// AnyCall matches events for every call.
const AnyCall = "*"

// HandleCallEvent calls onEvent for every event of type T belonging to cid, or
// to any call when cid is AnyCall.
func HandleCallEvent[T CallEvents](client EventInterceptorProvider, cid string, onEvent func(T)) RemoveHandler {
	handler := func(e models.WebsocketEvent) {
		if t, ok := e.(T); ok {
			switch cid {
			case AnyCall:
				onEvent(t)
			default:
				if getCallCid(t) == cid {
					onEvent(t)
				}
			}
		}
	}
	return RemoveHandler(client.GetInterceptor().AddInterceptor(handler))
}

// AwaitEvent returns an awaiter for the next matching event of type T.
func AwaitEvent[T Events](client EventInterceptorProvider, match func(T) bool) *event.EventAwaiter[T, models.WebsocketEvent] {
	return event.NewEventAwaiter(client.GetInterceptor(), match)
}

// AwaitCallEvent returns an awaiter for the next matching event of type T on
// the given call.
func AwaitCallEvent[T CallEvents](client EventInterceptorProvider, cid string, match func(T) bool) *event.EventAwaiter[T, models.WebsocketEvent] {
	wrapped := func(e T) bool {
		if getCallCid(e) == cid {
			return match(e)
		}
		return false
	}
	return event.NewEventAwaiter(client.GetInterceptor(), wrapped)
}
