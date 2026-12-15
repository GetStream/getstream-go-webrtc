package models

// FastJoinCallRequest is JoinCallRequest plus the WS connect's user_details so a
// coordinator that has never seen the user creates it inline on fast_join.
type FastJoinCallRequest struct {
	JoinCallRequest
	UserDetails *ConnectUserDetailsRequest `json:"user_details,omitempty"`
}

// FastJoinCallResponse is the coordinator's answer to fast_join: the call state join
// returns, plus the SFUs the client may join, in the order to try them. The coordinator
// makes no call to any SFU: it publishes call settings and explicit per-SFU allow keys to
// the shard bus, and the first SFU the client reaches creates the call from bus state.
type FastJoinCallResponse struct {
	Call            CallResponse     `json:"call"`
	Created         bool             `json:"created"`
	Duration        string           `json:"duration"`
	Members         []MemberResponse `json:"members"`
	Membership      *MemberResponse  `json:"membership,omitempty"`
	OwnCapabilities []OwnCapability  `json:"own_capabilities"`
	StatsOptions    StatsOptions     `json:"stats_options"`
	Candidates      []SFUCandidate   `json:"candidates"`
}

// SFUCandidate is one SFU a fast join may go to. Its token is bound to that SFU, so a
// candidate's token and ICE servers are only ever used with its own server.
type SFUCandidate struct {
	Server     SFUResponse         `json:"server"`
	Token      string              `json:"token"`
	IceServers []ICEServerResponse `json:"ice_servers"`
	// SelectionReason records why the coordinator included this candidate
	// (e.g. geoip_nearest, model_preferred, diverse_provider, diverse_datacenter, exploration).
	SelectionReason string `json:"selection_reason,omitempty"`
}

// Credentials returns the candidate as the credentials the rest of the SDK takes.
func (c SFUCandidate) Credentials() Credentials {
	return Credentials{IceServers: c.IceServers, Server: c.Server, Token: c.Token}
}

// SFUCandidateProbeFeedback holds background RTT and network stability
// measurements for one fast_join candidate SFU.
type SFUCandidateProbeFeedback struct {
	SFUID            string   `json:"sfu_id"`
	DatacenterID     string   `json:"datacenter_id,omitempty"`
	Provider         string   `json:"provider,omitempty"`
	CandidateRank    int      `json:"candidate_rank"`
	SelectionReason  string   `json:"selection_reason,omitempty"`
	Connected        bool     `json:"connected"`
	RTTMinMs         *float64 `json:"rtt_min_ms,omitempty"`
	RTTMedianMs      *float64 `json:"rtt_median_ms,omitempty"`
	RTTP95Ms         *float64 `json:"rtt_p95_ms,omitempty"`
	RTTMeanMs        *float64 `json:"rtt_mean_ms,omitempty"`
	JitterMs         *float64 `json:"jitter_ms,omitempty"`
	LossRate         float64  `json:"loss_rate"`
	SamplesSent      int      `json:"samples_sent"`
	SamplesSucceeded int      `json:"samples_succeeded"`
	Score            *float64 `json:"score,omitempty"`
	Error            string   `json:"error,omitempty"`
}

// ReportSFUProbeFeedbackRequest reports background probe results and the best
// observed SFU to the coordinator for selection model training.
type ReportSFUProbeFeedbackRequest struct {
	CallSessionID   string                      `json:"call_session_id,omitempty"`
	ConnectedSFUID  string                      `json:"connected_sfu_id,omitempty"`
	BestSFUID       string                      `json:"best_sfu_id,omitempty"`
	Migrated        bool                        `json:"migrated"`
	MigrationReason string                      `json:"migration_reason,omitempty"`
	SDK             string                      `json:"sdk,omitempty"`
	SDKVersion      string                      `json:"sdk_version,omitempty"`
	NetworkType     string                      `json:"network_type,omitempty"`
	Probes          []SFUCandidateProbeFeedback `json:"probes"`
}
