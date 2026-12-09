//go:build fastjoinfault

package rtc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	sfu_events "github.com/GetStream/protocol/protobuf/video/sfu/event"
	sfu_models "github.com/GetStream/protocol/protobuf/video/sfu/models"
	"github.com/GetStream/protocol/protobuf/video/sfu/signal_rpc"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/getstream-go-webrtc/internal/testutil"
	"github.com/GetStream/getstream-go-webrtc/jointrace"
)

// signedToken is an ES256 compact JWS shaped as a candidate SFU token.
func signedToken(t *testing.T, key *ecdsa.PrivateKey, sfuID string) string {
	t.Helper()

	token := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.RegisteredClaims{
		Audience:  jwt.ClaimStrings{sfuID},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
	})
	signed, err := token.SignedString(key)
	require.NoError(t, err)
	return signed
}

func verifyToken(key *ecdsa.PrivateKey, tok string) error {
	_, err := jwt.Parse(tok, func(*jwt.Token) (any, error) { return &key.PublicKey, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodES256.Alg()}))
	return err
}

func TestBrokenTokenFailsOnlyItsSignature(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tok := signedToken(t, key, "sfu-1")
	require.NoError(t, verifyToken(key, tok))

	broken := brokenToken(tok)
	require.ErrorIs(t, verifyToken(key, broken), jwt.ErrTokenSignatureInvalid)
	keep := func(g string) string { return g[:strings.LastIndexByte(g, '.')] }
	require.Equal(t, keep(tok), keep(broken), "header and claims unchanged")
	require.Len(t, broken, len(tok))

	require.NotEqual(t, "token-1", brokenToken("token-1"))
}

// TestBreakFastJoinTokensFallsBack: with the first candidate's token broken, its SFU
// refuses it at the signature check and the join takes the next candidate, whose token
// is left alone. Not parallel: BreakFastJoinTokens is process-wide.
func TestBreakFastJoinTokensFallsBack(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tokens := make(chan string, 4)
	verifying := func() *testutil.FakeSFU {
		return testutil.NewFakeSFU(testutil.WithSignalRPC(testutil.SignalRPC{
			FastJoin: func(_ context.Context, req *signal_rpc.FastJoinRequest) (*signal_rpc.FastJoinResponse, error) {
				tokens <- req.GetToken()
				if err := verifyToken(key, req.GetToken()); err != nil {
					return &signal_rpc.FastJoinResponse{Error: &sfu_models.Error{
						Code: sfu_models.ErrorCode_ERROR_CODE_UNAUTHENTICATED, Message: "invalid token",
					}}, nil
				}
				return &signal_rpc.FastJoinResponse{}, nil
			},
		}))
	}
	sfu1, sfu2 := verifying(), verifying()
	t.Cleanup(sfu1.Close)
	t.Cleanup(sfu2.Close)
	f := newFakeCoordinator(t, 0, false)
	f.serveFastJoin(sfu1, sfu2)
	candidates := *f.candidates.Load()
	issued := []string{signedToken(t, key, "sfu-fake-1"), signedToken(t, key, "sfu-fake-2")}
	for i := range candidates {
		candidates[i].Token = issued[i]
	}
	f.candidates.Store(&candidates)

	BreakFastJoinTokens(1)
	defer BreakFastJoinTokens(0)
	call := fastJoinCall(t, f, "broken-token")
	require.NoError(t, joinFast(t, call))
	require.Equal(t, JoinFlowFast, call.JoinFlow())

	require.Equal(t, brokenToken(issued[0]), <-tokens, "candidate 1 got its token, broken")
	require.Equal(t, issued[1], <-tokens, "candidate 2 got its own token, intact")
	_, err = testutil.NextRequestOf[*sfu_events.SfuRequest_JoinRequest](sfu2, 5*time.Second)
	require.NoError(t, err, "the websocket attached to candidate 2")
	fast, _ := call.JoinTrace().Span(jointrace.SFUFastJoin)
	require.Contains(t, fast.Note, "candidate 2 of 2, after ")
	require.Empty(t, f.joins, "no legacy join")
}

// TestBreakFastJoinRoundsAsksAgain: with the first fast_join's tokens all broken, every
// candidate refuses, and the second fast_join's candidates, with intact tokens, take the
// client. Not parallel: BreakFastJoinRounds is process-wide.
func TestBreakFastJoinRoundsAsksAgain(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tokens := make(chan string, 4)
	sfu := testutil.NewFakeSFU(testutil.WithSignalRPC(testutil.SignalRPC{
		FastJoin: func(_ context.Context, req *signal_rpc.FastJoinRequest) (*signal_rpc.FastJoinResponse, error) {
			tokens <- req.GetToken()
			if err := verifyToken(key, req.GetToken()); err != nil {
				return &signal_rpc.FastJoinResponse{Error: &sfu_models.Error{
					Code: sfu_models.ErrorCode_ERROR_CODE_UNAUTHENTICATED, Message: "invalid token",
				}}, nil
			}
			return &signal_rpc.FastJoinResponse{}, nil
		},
	}))
	t.Cleanup(sfu.Close)
	f := newFakeCoordinator(t, 0, false)
	f.serveFastJoin(sfu)
	candidates := *f.candidates.Load()
	issued := signedToken(t, key, "sfu-fake-1")
	candidates[0].Token = issued
	f.candidates.Store(&candidates)

	BreakFastJoinRounds(1)
	defer BreakFastJoinRounds(0)
	call := fastJoinCall(t, f, "broken-round")
	require.NoError(t, joinFast(t, call))

	require.Equal(t, brokenToken(issued), <-tokens, "the first fast_join's token, broken")
	require.Equal(t, issued, <-tokens, "the second fast_join's token, intact")
	require.Len(t, f.fastJoins, 2)
	fast, _ := call.JoinTrace().Span(jointrace.SFUFastJoin)
	require.Contains(t, fast.Note, "candidate 1 of 1 of fast_join 2, after ")
}
