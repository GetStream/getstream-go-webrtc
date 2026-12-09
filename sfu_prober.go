package rtc

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/GetStream/getstream-go-webrtc/coordinator"
	"github.com/GetStream/getstream-go-webrtc/coordinator/models"
	"github.com/GetStream/getstream-go-webrtc/internal/xerr"
)

// MigrationDecisionReason explains why the probe engine chose to migrate or stay.
type MigrationDecisionReason string

const (
	MigrationReasonRTTImprovement       MigrationDecisionReason = "rtt_improvement"
	MigrationReasonStabilityImprovement MigrationDecisionReason = "stability_improvement"
	MigrationReasonCallAffinity         MigrationDecisionReason = "call_affinity"
	MigrationReasonBelowThreshold       MigrationDecisionReason = "below_threshold"
	MigrationReasonCurrentIsBest        MigrationDecisionReason = "current_is_best"
	MigrationReasonInsufficientSamples  MigrationDecisionReason = "insufficient_samples"
	MigrationReasonConnectionFailed     MigrationDecisionReason = "connection_failed"
	MigrationReasonAlreadyMigrated      MigrationDecisionReason = "already_migrated"
)

// MigrationDecision is the output of evaluating background SFU probe results.
type MigrationDecision struct {
	ShouldMigrate bool
	BestSFUID     string
	TargetSFUID   string
	Reason        MigrationDecisionReason
}

// SFUProbeThresholds gates proactive migration on substantial latency or
// stability gains to prevent unnecessary call disruption and flapping.
type SFUProbeThresholds struct {
	MinRTTImprovementMs       float64
	MinRelativeRTTImprovement float64
	MaxScoreRatio             float64
	MinWinnerSamples          int
	MaxWinnerLossRate         float64
	MaxWinnerJitterMs         float64
	SevereCurrentLossRate     float64
	SevereCurrentJitterMs     float64
}

// DefaultSFUProbeThresholds returns the specification defaults shared with the JS SDK.
func DefaultSFUProbeThresholds() SFUProbeThresholds {
	return SFUProbeThresholds{
		MinRTTImprovementMs:       30,
		MinRelativeRTTImprovement: 0.30,
		MaxScoreRatio:             0.75,
		MinWinnerSamples:          3,
		MaxWinnerLossRate:         0.10,
		MaxWinnerJitterMs:         60,
		SevereCurrentLossRate:     0.25,
		SevereCurrentJitterMs:     80,
	}
}

const (
	defaultProbeSamples       = 5
	defaultProbeRoundInterval = 200 * time.Millisecond
	defaultProbeTimeout       = 1500 * time.Millisecond
	defaultFeedbackTimeout    = 5 * time.Second
)

// SFUProberOptions tunes background candidate probing (zero values use spec defaults).
type SFUProberOptions struct {
	Samples       int
	RoundInterval time.Duration
	Timeout       time.Duration
	HTTPClient    *http.Client
	Now           func() time.Time
	Sleep         func(ctx context.Context, d time.Duration) error
}

// BuildSFUPingURL derives the lightweight `/ping` HTTP probe URL from an SFU
// signaling URL, converting `wss:` -> `https:` and `ws:` -> `http:`.
func BuildSFUPingURL(sfuURL string) (string, error) {
	raw := strings.TrimSpace(sfuURL)
	if raw == "" {
		return "", fmt.Errorf("empty SFU URL")
	}
	lower := strings.ToLower(raw)
	switch {
	case strings.HasPrefix(lower, "wss://"):
		raw = "https://" + raw[6:]
	case strings.HasPrefix(lower, "ws://"):
		raw = "http://" + raw[5:]
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	if u.Host == "" {
		return "", fmt.Errorf("SFU URL missing host: %q", sfuURL)
	}
	u.Path = "/ping"
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

// ComputeProbeScore computes the composite candidate quality score (lower is better).
func ComputeProbeScore(rttMedianMs, rttP95Ms, jitterMs, lossRate float64) float64 {
	tailSpread := math.Max(0, rttP95Ms-rttMedianMs)
	return round2(rttMedianMs + 1.5*jitterMs + 0.5*tailSpread + lossRate*1000)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	idx := float64(len(sorted)-1) * p
	lo := int(math.Floor(idx))
	hi := int(math.Ceil(idx))
	if lo == hi {
		return sorted[lo]
	}
	return sorted[lo] + (sorted[hi]-sorted[lo])*(idx-float64(lo))
}

// SummarizeCandidateProbe computes per-candidate latency and stability stats.
func SummarizeCandidateProbe(
	candidate models.SFUCandidate,
	rank int,
	connectedSFUID string,
	samplesSent int,
	rtts []float64,
	lastErr string,
) models.SFUCandidateProbeFeedback {
	sfuID := candidate.Server.EdgeName
	succeeded := len(rtts)
	lossRate := 1.0
	if samplesSent > 0 {
		lossRate = round2(float64(samplesSent-succeeded) / float64(samplesSent))
	}
	if len(lastErr) > 255 {
		lastErr = lastErr[:255]
	}

	fb := models.SFUCandidateProbeFeedback{
		SFUID:            sfuID,
		CandidateRank:    rank,
		SelectionReason:  candidate.SelectionReason,
		Connected:        connectedSFUID != "" && connectedSFUID == sfuID,
		LossRate:         lossRate,
		SamplesSent:      samplesSent,
		SamplesSucceeded: succeeded,
		Error:            lastErr,
	}
	if succeeded == 0 {
		return fb
	}

	sorted := append([]float64(nil), rtts...)
	sort.Float64s(sorted)

	rttMin := round2(sorted[0])
	rttMedian := round2(percentile(sorted, 0.5))
	rttP95 := round2(percentile(sorted, 0.95))

	sum := 0.0
	for _, r := range rtts {
		sum += r
	}
	rttMean := round2(sum / float64(succeeded))

	jitter := 0.0
	if len(rtts) >= 2 {
		diffSum := 0.0
		for i := 1; i < len(rtts); i++ {
			diffSum += math.Abs(rtts[i] - rtts[i-1])
		}
		jitter = round2(diffSum / float64(len(rtts)-1))
	}

	score := ComputeProbeScore(rttMedian, rttP95, jitter, lossRate)
	fb.RTTMinMs = &rttMin
	fb.RTTMedianMs = &rttMedian
	fb.RTTP95Ms = &rttP95
	fb.RTTMeanMs = &rttMean
	fb.JitterMs = &jitter
	fb.Score = &score
	return fb
}

func runSingleSFUPing(
	ctx context.Context,
	client *http.Client,
	pingURL string,
	timeout time.Duration,
	now func() time.Time,
) (float64, bool, string) {
	if ctx.Err() != nil {
		return 0, false, "aborted"
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := now()
	bustURL := fmt.Sprintf("%s?t=%d-%d", pingURL, start.UnixMilli(), rand.IntN(1_000_000))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, bustURL, nil)
	if err != nil {
		return 0, false, err.Error()
	}
	req.Header.Set("Cache-Control", "no-store")

	resp, err := client.Do(req)
	elapsedMs := float64(now().Sub(start).Microseconds()) / 1000.0
	if elapsedMs < 0 {
		elapsedMs = 0
	}
	if err != nil {
		if ctx.Err() != nil {
			return 0, false, "aborted"
		}
		return 0, false, err.Error()
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	_ = resp.Body.Close()

	// Accept any non-5xx HTTP response (204 from /ping or 404 on legacy SFUs without /ping).
	if resp.StatusCode >= 500 {
		return 0, false, fmt.Sprintf("http_%d", resp.StatusCode)
	}
	return elapsedMs, true, ""
}

// ProbeFastJoinCandidates probes all fast_join candidates in the background:
//   - 1 parallel warm-up round (discarded to remove TCP+TLS handshake bias)
//   - N interleaved steady-state rounds (sequential within each round to avoid
//     uplink self-contention while measuring all candidates over the same window)
func ProbeFastJoinCandidates(
	ctx context.Context,
	candidates []models.SFUCandidate,
	connectedSFUID string,
	opts SFUProberOptions,
) []models.SFUCandidateProbeFeedback {
	if len(candidates) == 0 {
		return nil
	}

	samples := opts.Samples
	if samples <= 0 {
		samples = defaultProbeSamples
	}
	roundInterval := opts.RoundInterval
	if roundInterval == 0 {
		roundInterval = defaultProbeRoundInterval
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	sleepFn := opts.Sleep
	if sleepFn == nil {
		sleepFn = func(ctx context.Context, d time.Duration) error {
			if d <= 0 {
				return nil
			}
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		}
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConnsPerHost = 2
		httpClient = &http.Client{Transport: tr}
		defer tr.CloseIdleConnections()
	}

	type probeState struct {
		candidate   models.SFUCandidate
		rank        int
		pingURL     string
		samplesSent int
		rtts        []float64
		lastErr     string
	}

	states := make([]*probeState, len(candidates))
	for i, cand := range candidates {
		u, err := BuildSFUPingURL(cand.Server.URL)
		st := &probeState{
			candidate: cand,
			rank:      i,
			pingURL:   u,
		}
		if err != nil {
			st.lastErr = err.Error()
		}
		states[i] = st
	}

	// Warm-up round (parallel across distinct SFU hosts) to establish TCP+TLS connections.
	if ctx.Err() == nil {
		var wg sync.WaitGroup
		for _, st := range states {
			if st.pingURL == "" {
				continue
			}
			wg.Add(1)
			go func(u string) {
				defer wg.Done()
				_, _, _ = runSingleSFUPing(ctx, httpClient, u, timeout, now)
			}(st.pingURL)
		}
		wg.Wait()
	}

	// Interleaved steady-state rounds.
	for round := 0; round < samples; round++ {
		if ctx.Err() != nil {
			break
		}
		if round > 0 && roundInterval > 0 {
			if err := sleepFn(ctx, roundInterval); err != nil {
				break
			}
		}
		for _, st := range states {
			if ctx.Err() != nil {
				break
			}
			if st.pingURL == "" {
				continue
			}
			st.samplesSent++
			rttMs, ok, errMsg := runSingleSFUPing(ctx, httpClient, st.pingURL, timeout, now)
			if ok {
				st.rtts = append(st.rtts, rttMs)
			} else if errMsg != "" {
				st.lastErr = errMsg
			}
		}
	}

	out := make([]models.SFUCandidateProbeFeedback, len(states))
	for i, st := range states {
		out[i] = SummarizeCandidateProbe(st.candidate, st.rank, connectedSFUID, st.samplesSent, st.rtts, st.lastErr)
	}
	return out
}

// SelectBestProbedCandidate returns the probe with the lowest composite score
// (requiring at least 2 successful samples and < 50% probe loss).
func SelectBestProbedCandidate(probes []models.SFUCandidateProbeFeedback) *models.SFUCandidateProbeFeedback {
	var best *models.SFUCandidateProbeFeedback
	for i := range probes {
		p := &probes[i]
		if p.Score == nil || p.SamplesSucceeded < 2 || p.LossRate >= 0.5 {
			continue
		}
		if best == nil || *p.Score < *best.Score {
			best = p
		}
	}
	return best
}

// EvaluateMigrationDecision decides whether an active call should migrate from
// connectedSFUID to a substantially better probed SFU.
func EvaluateMigrationDecision(
	probes []models.SFUCandidateProbeFeedback,
	connectedSFUID string,
	thresholds SFUProbeThresholds,
) MigrationDecision {
	best := SelectBestProbedCandidate(probes)
	bestID := ""
	if best != nil {
		bestID = best.SFUID
	}

	if connectedSFUID == "" {
		return MigrationDecision{
			ShouldMigrate: false,
			BestSFUID:     bestID,
			Reason:        MigrationReasonConnectionFailed,
		}
	}
	if best == nil {
		return MigrationDecision{
			ShouldMigrate: false,
			Reason:        MigrationReasonInsufficientSamples,
		}
	}
	if best.SFUID == connectedSFUID {
		return MigrationDecision{
			ShouldMigrate: false,
			BestSFUID:     best.SFUID,
			Reason:        MigrationReasonCurrentIsBest,
		}
	}
	if best.SamplesSucceeded < thresholds.MinWinnerSamples ||
		best.LossRate > thresholds.MaxWinnerLossRate ||
		best.RTTMedianMs == nil ||
		best.Score == nil {
		return MigrationDecision{
			ShouldMigrate: false,
			BestSFUID:     best.SFUID,
			Reason:        MigrationReasonInsufficientSamples,
		}
	}

	var current *models.SFUCandidateProbeFeedback
	for i := range probes {
		if probes[i].SFUID == connectedSFUID {
			current = &probes[i]
			break
		}
	}
	if current == nil {
		return MigrationDecision{
			ShouldMigrate: false,
			BestSFUID:     best.SFUID,
			Reason:        MigrationReasonInsufficientSamples,
		}
	}

	bestJitter := 0.0
	if best.JitterMs != nil {
		bestJitter = *best.JitterMs
	}
	currentJitter := 0.0
	if current.JitterMs != nil {
		currentJitter = *current.JitterMs
	}

	currentSeverelyUnstable := current.SamplesSucceeded == 0 ||
		current.LossRate >= thresholds.SevereCurrentLossRate ||
		currentJitter >= thresholds.SevereCurrentJitterMs

	if currentSeverelyUnstable &&
		best.LossRate == 0 &&
		bestJitter <= 25 &&
		(current.RTTMedianMs == nil || *best.RTTMedianMs <= *current.RTTMedianMs+10) {
		return MigrationDecision{
			ShouldMigrate: true,
			BestSFUID:     best.SFUID,
			TargetSFUID:   best.SFUID,
			Reason:        MigrationReasonStabilityImprovement,
		}
	}

	// Preserve same-call SFU affinity (and explicit pins) while the connected SFU is
	// healthy; only severe instability overrides coordinator-directed pinning.
	if current.SelectionReason == "call_affinity" || current.SelectionReason == "pinned" {
		return MigrationDecision{
			ShouldMigrate: false,
			BestSFUID:     best.SFUID,
			Reason:        MigrationReasonCallAffinity,
		}
	}

	if current.RTTMedianMs == nil || current.Score == nil {
		return MigrationDecision{
			ShouldMigrate: false,
			BestSFUID:     best.SFUID,
			Reason:        MigrationReasonInsufficientSamples,
		}
	}

	if bestJitter > thresholds.MaxWinnerJitterMs && bestJitter > currentJitter*0.5 {
		return MigrationDecision{
			ShouldMigrate: false,
			BestSFUID:     best.SFUID,
			Reason:        MigrationReasonBelowThreshold,
		}
	}

	rttImprovementMs := *current.RTTMedianMs - *best.RTTMedianMs
	relativeImprovement := 0.0
	if *current.RTTMedianMs > 0 {
		relativeImprovement = rttImprovementMs / *current.RTTMedianMs
	}

	if rttImprovementMs >= thresholds.MinRTTImprovementMs &&
		relativeImprovement >= thresholds.MinRelativeRTTImprovement &&
		*best.Score <= *current.Score*thresholds.MaxScoreRatio {
		return MigrationDecision{
			ShouldMigrate: true,
			BestSFUID:     best.SFUID,
			TargetSFUID:   best.SFUID,
			Reason:        MigrationReasonRTTImprovement,
		}
	}

	return MigrationDecision{
		ShouldMigrate: false,
		BestSFUID:     best.SFUID,
		Reason:        MigrationReasonBelowThreshold,
	}
}

func (c *Call) cancelBackgroundProbe() {
	c.probeCancelMu.Lock()
	cancel := c.probeCancel
	c.probeCancel = nil
	c.probeCancelMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// startBackgroundProbe registers the probe context synchronously before
// spawning the background goroutine so an immediate Leave() /
// cancelBackgroundProbe() cannot race with goroutine startup.
func (c *Call) startBackgroundProbe(candidates []models.SFUCandidate, connectedSFUID string) {
	if len(candidates) == 0 {
		return
	}
	baseCtx := c.callCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if baseCtx.Err() != nil {
		return
	}
	probeCtx, cancel := context.WithCancel(baseCtx)
	c.probeCancelMu.Lock()
	if prev := c.probeCancel; prev != nil {
		prev()
	}
	c.probeGen++
	probeGen := c.probeGen
	c.probeCancel = cancel
	c.probeCancelMu.Unlock()

	go c.runBackgroundProbe(probeCtx, cancel, probeGen, candidates, connectedSFUID)
}

// probeFastJoinCandidatesInBackground probes all fast_join candidates off the
// join critical path, always reports feedback to the coordinator, and migrates
// seamlessly if another SFU performs substantially better.
func (c *Call) probeFastJoinCandidatesInBackground(candidates []models.SFUCandidate, connectedSFUID string) {
	if len(candidates) == 0 {
		return
	}
	baseCtx := c.callCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	probeCtx, cancel := context.WithCancel(baseCtx)
	c.probeCancelMu.Lock()
	if prev := c.probeCancel; prev != nil {
		prev()
	}
	c.probeGen++
	probeGen := c.probeGen
	c.probeCancel = cancel
	c.probeCancelMu.Unlock()

	c.runBackgroundProbe(probeCtx, cancel, probeGen, candidates, connectedSFUID)
}

func (c *Call) runBackgroundProbe(
	probeCtx context.Context,
	cancel context.CancelFunc,
	probeGen uint64,
	candidates []models.SFUCandidate,
	connectedSFUID string,
) {
	defer func() {
		c.probeCancelMu.Lock()
		if c.probeGen == probeGen {
			c.probeCancel = nil
		}
		c.probeCancelMu.Unlock()
		cancel()
	}()

	// Wait for fast-join WebSocket attach to settle before issuing /ping probes
	// on the shared HTTP transport so probes neither contend with join-critical
	// RPCs nor churn warm TCP connections on short-lived calls.
	if connectedSFUID != "" {
		if attached := c.attached.Load(); attached != nil {
			select {
			case <-*attached:
			case <-probeCtx.Done():
				return
			}
		}
	}
	if probeCtx.Err() != nil {
		return
	}

	var probeHTTPClient *http.Client
	if c.cc != nil && c.cc.transport != nil {
		probeHTTPClient = &http.Client{Transport: c.cc.transport}
	}

	probes := ProbeFastJoinCandidates(probeCtx, candidates, connectedSFUID, SFUProberOptions{
		HTTPClient: probeHTTPClient,
	})
	if probeCtx.Err() != nil {
		return
	}

	decision := EvaluateMigrationDecision(probes, connectedSFUID, DefaultSFUProbeThresholds())
	canMigrate := false
	reason := decision.Reason
	if decision.ShouldMigrate && decision.TargetSFUID != "" &&
		c.connState.Load() == CallConnectionStateConnected {
		// Verify the call is still connected to the SFU this probe evaluated (not
		// already rejoined/migrated elsewhere while probing ran).
		currentSFU := c.credentials().Server.EdgeName
		if currentSFU == connectedSFUID && decision.TargetSFUID != currentSFU {
			if c.hasMigratedForBetterSFU.CompareAndSwap(false, true) {
				canMigrate = true
			} else {
				reason = MigrationReasonAlreadyMigrated
			}
		}
	}

	if canMigrate {
		if attached := c.attached.Load(); attached != nil {
			select {
			case <-*attached:
			case <-probeCtx.Done():
				return
			}
		}
		currentSFU := c.credentials().Server.EdgeName
		if probeCtx.Err() != nil || c.connState.Load() != CallConnectionStateConnected ||
			currentSFU != connectedSFUID || decision.TargetSFUID == currentSFU {
			canMigrate = false
		}
	}

	// Always report user + IP + best SFU feedback (fire-and-forget, even when
	// not migrating or when connection failed).
	if c.cc != nil {
		if reporter, ok := c.cc.CoordinatorClientInterface.(coordinator.SFUProbeFeedbackReporter); ok {
			callSessionID := ""
			if st := c.coordinatorState.Load(); st != nil {
				callSessionID = st.CallResponse.CurrentSessionID
			}
			sdkVer, _ := readBuildVersions()
			fbReq := models.ReportSFUProbeFeedbackRequest{
				CallSessionID:   callSessionID,
				ConnectedSFUID:  connectedSFUID,
				BestSFUID:       decision.BestSFUID,
				Migrated:        canMigrate,
				MigrationReason: string(reason),
				SDK:             "getstream-go-webrtc",
				SDKVersion:      sdkVer,
				Probes:          probes,
			}
			go func() {
				fbCtx, fbCancel := context.WithTimeout(context.Background(), defaultFeedbackTimeout)
				defer fbCancel()
				if err := reporter.ReportSFUProbeFeedback(fbCtx, c.Type, c.Id, fbReq); err != nil {
					c.logger.WithField("err", err).Debug("failed to report SFU probe feedback")
				}
			}()
		}
	}

	if canMigrate {
		c.logger.WithFields(map[string]any{
			"from_sfu": connectedSFUID,
			"to_sfu":   decision.TargetSFUID,
			"reason":   decision.Reason,
		}).Info("background SFU probing found substantially better SFU; requesting serialized migration")
		c.requestMigrationToTargetSFU(decision.TargetSFUID)
	}
}

// migrateToTargetSFU migrates an active call to a specific winning SFU by
// pinning coordinator /join?sfu_id=<target> and reusing Call.migrate.
func (c *Call) migrateToTargetSFU(ctx context.Context, targetSFUID string) error {
	fromSFU := c.cred.Load()
	if fromSFU == nil {
		return xerr.Error("cannot migrate without active SFU credentials")
	}
	prevSFUID := fromSFU.Server.EdgeName
	if st := c.coordinatorState.Load(); st != nil && st.EdgeName != "" {
		prevSFUID = st.EdgeName
	}

	var req models.JoinCallRequest
	if st := c.coordinatorState.Load(); st != nil && st.JoinCallRequest != nil {
		req = *st.JoinCallRequest
	}
	if req.Location == "" {
		req.Location = LocationAuto
	}
	req.MigratingFrom = &prevSFUID
	req.MigratingFromList = &[]string{prevSFUID}

	var targetCred models.Credentials
	if pinned, ok := c.cc.CoordinatorClientInterface.(coordinator.PinnedJoinCaller); ok {
		resp, err := pinned.JoinCallPinned(ctx, c.Type, c.Id, req, targetSFUID)
		if err != nil {
			return xerr.Wrap(err)
		}
		targetCred = resp.Credentials
	} else {
		cred, err := c.GetCred(true, prevSFUID)
		if err != nil {
			return xerr.Wrap(err)
		}
		targetCred = cred
	}
	if targetCred.Server.EdgeName != "" && targetCred.Server.EdgeName == prevSFUID {
		c.logger.WithField("sfu", prevSFUID).Debug("coordinator returned current SFU for target migration; staying put")
		return nil
	}
	return c.migrate(ctx, *fromSFU, targetCred)
}
