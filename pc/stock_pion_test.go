package pc

import (
	"testing"
	"time"

	"github.com/GetStream/protocol/protobuf/video/sfu/models"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/logger"
)

// TestStockPionCompatibility connects a publisher transport to both a Full-ICE SFU
// (fast-path Go SDK peer) and an ICE-Lite SFU (legacy / backward-compatible SFU).
// The selected pair's RTT is polled concurrently throughout, as the join trace does.
func TestStockPionCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name    string
		iceLite bool
	}{
		{name: "FullICESFU", iceLite: false},
		{name: "ICELiteSFU", iceLite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newPCTestWithTransportParams(t, TransportParams{
				Transport:  models.PeerType_PEER_TYPE_PUBLISHER_UNSPECIFIED,
				Logger:     logger.Noop{},
				IsOfferer:  true,
				PeerConfig: newPCTestPeerConfig(t),
			})

			sfu := newPCTestPeerConfig(t)
			sfu.SettingEngine.SetLite(tc.iceLite)
			remote := newRemotePeerWithConfig(t, st.tr, sfu)
			st.handler.onICECandidateSender = remote.ICECandidateSender

			done := make(chan struct{})
			polled := make(chan struct{})
			go func() {
				defer close(polled)
				for {
					select {
					case <-done:
						return
					default:
						_ = st.tr.SelectedPairRTT()
					}
				}
			}()
			defer func() { close(done); <-polled }()

			st.tr.Negotiate()
			offer := st.waitForOffer()
			require.NotContains(t, offer.SDP, "sped")
			st.tr.HandleRemoteDescription(remote.Answer(offer))
			st.waitForPCState(webrtc.PeerConnectionStateConnected, 5*time.Second)

			require.Eventually(t, func() bool {
				return remote.PC.ConnectionState() == webrtc.PeerConnectionStateConnected
			}, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// TestStockPionSubscriberCompatibility connects a subscriber transport to both a Full-ICE
// and an ICE-Lite SFU offerer, verifying backward-compatible DTLS negotiation and fast
// convergence under both modes.
func TestStockPionSubscriberCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name    string
		iceLite bool
	}{
		{name: "FullICESFU", iceLite: false},
		{name: "ICELiteSFU", iceLite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newPCTestWithTransportParams(t, TransportParams{
				Transport:  models.PeerType_PEER_TYPE_SUBSCRIBER,
				Logger:     logger.Noop{},
				IsOfferer:  false,
				PeerConfig: newPCTestPeerConfig(t),
			})

			sfu := newPCTestPeerConfig(t)
			sfu.SettingEngine.SetLite(tc.iceLite)
			if !tc.iceLite {
				sfu.SettingEngine.SetPrflxAcceptanceMinWait(0)
			}
			remote := newRemotePeerWithConfig(t, st.tr, sfu)
			st.handler.onICECandidateSender = remote.ICECandidateSender
			_, err := remote.PC.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, webrtc.RTPTransceiverInit{
				Direction: webrtc.RTPTransceiverDirectionSendonly,
			})
			require.NoError(t, err)

			offer, err := remote.PC.CreateOffer(nil)
			require.NoError(t, err)
			require.NoError(t, remote.PC.SetLocalDescription(offer))
			st.tr.HandleRemoteDescription(*remote.PC.LocalDescription())
			answer, _ := st.waitForAnswerWithID()
			require.NotContains(t, answer.SDP, "sped")
			require.NoError(t, remote.PC.SetRemoteDescription(answer))
			remote.mu.Lock()
			remote.ready = true
			pending := remote.pending
			remote.pending = nil
			remote.mu.Unlock()
			for _, c := range pending {
				require.NoError(t, remote.PC.AddICECandidate(c))
			}

			st.waitForPCState(webrtc.PeerConnectionStateConnected, 5*time.Second)
			require.Eventually(t, func() bool {
				return remote.PC.ConnectionState() == webrtc.PeerConnectionStateConnected
			}, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// TestCachedDTLSCertificateReused verifies that consecutive transports share the cached
// process-wide ECDSA certificate rather than generating a fresh keypair per join.
func TestCachedDTLSCertificateReused(t *testing.T) {
	first, err := CachedDTLSCertificate()
	require.NoError(t, err)
	second, err := CachedDTLSCertificate()
	require.NoError(t, err)
	require.True(t, first.Equals(*second))
}
