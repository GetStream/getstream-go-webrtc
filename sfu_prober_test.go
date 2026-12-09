package rtc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sfu_models "github.com/GetStream/protocol/protobuf/video/sfu/models"
	"github.com/GetStream/protocol/protobuf/video/sfu/signal_rpc"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/coordinator"
	"github.com/GetStream/getstream-go-webrtc/coordinator/models"
	"github.com/GetStream/getstream-go-webrtc/logger"
	"github.com/GetStream/getstream-go-webrtc/signal"
)

func TestBuildSFUPingURL(t *testing.T) {
	t.Parallel()

	u, err := BuildSFUPingURL("wss://edge1.stream.io/ws")
	require.NoError(t, err)
	require.Equal(t, "https://edge1.stream.io/ping", u)

	u, err = BuildSFUPingURL("https://edge2.stream.io:8443/twirp")
	require.NoError(t, err)
	require.Equal(t, "https://edge2.stream.io:8443/ping", u)

	u, err = BuildSFUPingURL("ws://127.0.0.1:8080/ws?foo=bar")
	require.NoError(t, err)
	require.Equal(t, "http://127.0.0.1:8080/ping", u)

	_, err = BuildSFUPingURL("")
	require.Error(t, err)
}

func TestProbeFastJoinCandidates_WarmupDiscardedAndScoresComputed(t *testing.T) {
	t.Parallel()

	type step struct {
		ms     int
		status int
	}
	scripts := map[string][]step{
		"sfu-0": {
			{ms: 400, status: http.StatusNoContent}, // warmup (discarded)
			{ms: 110, status: http.StatusNoContent},
			{ms: 120, status: http.StatusNoContent},
			{ms: 115, status: http.StatusNoContent},
			{ms: 125, status: http.StatusNoContent},
			{ms: 120, status: http.StatusNoContent},
		},
		"sfu-1": {
			{ms: 350, status: http.StatusNoContent}, // warmup (discarded)
			{ms: 20, status: http.StatusNoContent},
			{ms: 22, status: http.StatusNoContent},
			{ms: 21, status: http.StatusNoContent},
			{ms: 23, status: http.StatusNoContent},
			{ms: 22, status: http.StatusNoContent},
		},
		"sfu-2": {
			{ms: 300, status: http.StatusNotFound}, // legacy SFU without /ping (still valid RTT!)
			{ms: 60, status: http.StatusNotFound},
			{ms: 62, status: http.StatusNotFound},
			{ms: 61, status: http.StatusNotFound},
			{ms: 63, status: http.StatusNotFound},
			{ms: 62, status: http.StatusNotFound},
		},
		"sfu-3": {
			{ms: 200, status: http.StatusNoContent},
			{ms: 50, status: http.StatusNoContent},
			{ms: 0, status: http.StatusServiceUnavailable}, // 5xx counts as probe loss
			{ms: 55, status: http.StatusNoContent},
			{ms: 0, status: http.StatusBadGateway},
			{ms: 52, status: http.StatusNoContent},
		},
	}

	var mu sync.Mutex
	counts := map[string]int{}
	clock := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		sfuID := req.URL.Hostname()
		mu.Lock()
		idx := counts[sfuID]
		counts[sfuID] = idx + 1
		st := scripts[sfuID][idx]
		clock = clock.Add(time.Duration(st.ms) * time.Millisecond)
		mu.Unlock()

		rec := httptest.NewRecorder()
		rec.WriteHeader(st.status)
		return rec.Result(), nil
	})

	candidates := []models.SFUCandidate{
		{Server: models.SFUResponse{EdgeName: "sfu-0", URL: "https://sfu-0"}, SelectionReason: "geoip_nearest"},
		{Server: models.SFUResponse{EdgeName: "sfu-1", URL: "https://sfu-1"}, SelectionReason: "diverse_provider"},
		{Server: models.SFUResponse{EdgeName: "sfu-2", URL: "https://sfu-2"}, SelectionReason: "diverse_datacenter"},
		{Server: models.SFUResponse{EdgeName: "sfu-3", URL: "https://sfu-3"}, SelectionReason: "exploration"},
	}

	probes := ProbeFastJoinCandidates(context.Background(), candidates, "sfu-0", SFUProberOptions{
		Samples:       5,
		RoundInterval: time.Nanosecond,
		HTTPClient:    &http.Client{Transport: rt},
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return clock
		},
		Sleep: func(context.Context, time.Duration) error { return nil },
	})

	require.Len(t, probes, 4)
	// Every SFU got 1 warmup + 5 measurement pings = 6 requests.
	for id := range scripts {
		require.Equal(t, 6, counts[id], "sfu=%s", id)
	}

	require.True(t, probes[0].Connected)
	require.Equal(t, "geoip_nearest", probes[0].SelectionReason)
	require.NotNil(t, probes[0].RTTMedianMs)
	require.Equal(t, 120.0, *probes[0].RTTMedianMs)

	require.False(t, probes[1].Connected)
	require.NotNil(t, probes[1].RTTMedianMs)
	require.Equal(t, 22.0, *probes[1].RTTMedianMs)

	// Legacy 404 still counted as valid RTT samples.
	require.Equal(t, 5, probes[2].SamplesSucceeded)
	require.Equal(t, 62.0, *probes[2].RTTMedianMs)

	// 2 of 5 5xx responses -> 0.4 loss rate.
	require.Equal(t, 3, probes[3].SamplesSucceeded)
	require.Equal(t, 0.4, probes[3].LossRate)

	decision := EvaluateMigrationDecision(probes, "sfu-0", DefaultSFUProbeThresholds())
	require.True(t, decision.ShouldMigrate)
	require.Equal(t, "sfu-1", decision.BestSFUID)
	require.Equal(t, "sfu-1", decision.TargetSFUID)
	require.Equal(t, MigrationReasonRTTImprovement, decision.Reason)
}

func TestEvaluateMigrationDecision_Thresholds(t *testing.T) {
	t.Parallel()

	mkProbe := func(id string, median, jitter, loss float64, ok int) models.SFUCandidateProbeFeedback {
		p95 := median + jitter
		score := ComputeProbeScore(median, p95, jitter, loss)
		return models.SFUCandidateProbeFeedback{
			SFUID:            id,
			RTTMedianMs:      &median,
			RTTP95Ms:         &p95,
			JitterMs:         &jitter,
			LossRate:         loss,
			SamplesSent:      5,
			SamplesSucceeded: ok,
			Score:            &score,
		}
	}

	th := DefaultSFUProbeThresholds()

	// Marginal improvement (60ms -> 48ms): must NOT migrate.
	d := EvaluateMigrationDecision([]models.SFUCandidateProbeFeedback{
		mkProbe("sfu-0", 60, 3, 0, 5),
		mkProbe("sfu-1", 48, 2, 0, 5),
	}, "sfu-0", th)
	require.False(t, d.ShouldMigrate)
	require.Equal(t, "sfu-1", d.BestSFUID)
	require.Equal(t, MigrationReasonBelowThreshold, d.Reason)

	// Substantial latency improvement (110ms -> 35ms): MUST migrate.
	d = EvaluateMigrationDecision([]models.SFUCandidateProbeFeedback{
		mkProbe("sfu-0", 110, 5, 0, 5),
		mkProbe("sfu-1", 35, 3, 0, 5),
	}, "sfu-0", th)
	require.True(t, d.ShouldMigrate)
	require.Equal(t, "sfu-1", d.TargetSFUID)
	require.Equal(t, MigrationReasonRTTImprovement, d.Reason)

	// Severe instability on current SFU (40% loss vs 0% loss): MUST migrate.
	d = EvaluateMigrationDecision([]models.SFUCandidateProbeFeedback{
		mkProbe("sfu-0", 40, 10, 0.40, 3),
		mkProbe("sfu-1", 42, 4, 0, 5),
	}, "sfu-0", th)
	require.True(t, d.ShouldMigrate)
	require.Equal(t, "sfu-1", d.TargetSFUID)
	require.Equal(t, MigrationReasonStabilityImprovement, d.Reason)

	// Unconnected client: reports best SFU with connection_failed reason.
	d = EvaluateMigrationDecision([]models.SFUCandidateProbeFeedback{
		mkProbe("sfu-0", 90, 5, 0, 5),
		mkProbe("sfu-1", 25, 2, 0, 5),
	}, "", th)
	require.False(t, d.ShouldMigrate)
	require.Equal(t, "sfu-1", d.BestSFUID)
	require.Equal(t, MigrationReasonConnectionFailed, d.Reason)

	// Healthy call_affinity or pinned SFU: must NOT migrate away purely for lower RTT.
	for _, reason := range []string{"call_affinity", "pinned"} {
		cur := mkProbe("sfu-0", 95, 4, 0, 5)
		cur.SelectionReason = reason
		local := mkProbe("sfu-1", 12, 2, 0, 5)
		local.SelectionReason = "geoip_nearest"
		d = EvaluateMigrationDecision([]models.SFUCandidateProbeFeedback{cur, local}, "sfu-0", th)
		require.False(t, d.ShouldMigrate, "must preserve %s when healthy", reason)
		require.Equal(t, "sfu-1", d.BestSFUID)
		require.Equal(t, MigrationReasonCallAffinity, d.Reason)
	}

	// Severely unstable call_affinity SFU: still migrates for stability.
	curBad := mkProbe("sfu-0", 95, 10, 0.40, 3)
	curBad.SelectionReason = "call_affinity"
	d = EvaluateMigrationDecision([]models.SFUCandidateProbeFeedback{
		curBad,
		mkProbe("sfu-1", 15, 2, 0, 5),
	}, "sfu-0", th)
	require.True(t, d.ShouldMigrate)
	require.Equal(t, "sfu-1", d.TargetSFUID)
	require.Equal(t, MigrationReasonStabilityImprovement, d.Reason)
}

func TestCoordinatorClient_ReportSFUProbeFeedbackAndPinnedJoin(t *testing.T) {
	t.Parallel()

	var gotFeedbackPath, gotPinnedQuery string
	var feedbackCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/video/call/default/call-1/sfu_probe_feedback":
			gotFeedbackPath = r.URL.Path
			feedbackCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		case "/api/v2/video/call/default/call-1/join":
			gotPinnedQuery = r.URL.Query().Get("sfu_id")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"credentials":{"server":{"edge_name":"sfu-1","url":"https://sfu-1"}}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cc, err := coordinator.NewClient(
		"test-key",
		"user-1",
		coordinator.StaticTokenProvider("tok"),
		nil,
		coordinator.ApiURL(srv.URL),
		coordinator.WithoutWebsocket(),
	)
	require.NoError(t, err)
	defer func() { _ = cc.Close() }()

	rtt := 22.0
	err = cc.ReportSFUProbeFeedback(context.Background(), "default", "call-1", models.ReportSFUProbeFeedbackRequest{
		ConnectedSFUID: "sfu-0",
		BestSFUID:      "sfu-1",
		Migrated:       true,
		Probes: []models.SFUCandidateProbeFeedback{
			{SFUID: "sfu-1", RTTMedianMs: &rtt, SamplesSent: 5, SamplesSucceeded: 5},
		},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), feedbackCalls.Load())
	require.Equal(t, "/api/v2/video/call/default/call-1/sfu_probe_feedback", gotFeedbackPath)

	joinResp, err := cc.JoinCallPinned(context.Background(), "default", "call-1", models.JoinCallRequest{}, "sfu-1")
	require.NoError(t, err)
	require.Equal(t, "sfu-1", gotPinnedQuery)
	require.Equal(t, "sfu-1", joinResp.Credentials.Server.EdgeName)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestFastJoinPermissionDeniedIsTerminalRefusal(t *testing.T) {
	t.Parallel()

	resp := &signal_rpc.FastJoinResponse{
		Error: &sfu_models.Error{
			Code:    sfu_models.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
			Message: "credential revoked: request a new one from the coordinator",
		},
	}
	outcome, err := fastJoinOutcome(resp, nil)
	require.Error(t, err)
	require.Equal(t, fastJoinRefused, outcome)
}

func TestRequestMigrationToTargetSFUExecutesSerializedInMonitorHealth(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gotStrategy := make(chan sfu_models.WebsocketReconnectStrategy, 1)
	gotTarget := make(chan string, 1)

	c := &Call{
		logger:           logger.Noop{},
		callCtx:          ctx,
		callCancel:       cancel,
		cc:               &Client{options: defaultClientOptions()},
		migrateRequest:   make(chan struct{}, 1),
		livenessPoll:     20 * time.Millisecond,
		reconnectBackoff: 10 * time.Millisecond,
		rejoinLimiter:    newRejoinLimiter(defaultReconnectConfig()),
	}
	p := &peer{}
	p.client.Store(signal.NewClient(models.Credentials{}, c))
	c.peer.Store(p)
	c.runReconnect = func(_ context.Context, strategy sfu_models.WebsocketReconnectStrategy) error {
		c.mu.Lock()
		target := c.pendingMigrateTargetSFU
		c.pendingMigrateTargetSFU = ""
		c.mu.Unlock()
		gotStrategy <- strategy
		gotTarget <- target
		cancel()
		return nil
	}

	c.requestMigrationToTargetSFU("sfu-better")

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.monitorHealth()
	}()

	select {
	case s := <-gotStrategy:
		require.Equal(t, sfu_models.WebsocketReconnectStrategy_WEBSOCKET_RECONNECT_STRATEGY_MIGRATE, s)
	case <-time.After(3 * time.Second):
		t.Fatal("monitorHealth did not execute requested migration")
	}
	require.Equal(t, "sfu-better", <-gotTarget)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("monitorHealth did not exit on cancel")
	}
}
