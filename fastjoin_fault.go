//go:build fastjoinfault

package rtc

import (
	"encoding/base64"
	"strings"
	"sync/atomic"
)

var brokenFastJoinTokens, brokenFastJoinRounds atomic.Int32

// BreakFastJoinTokens makes every later fast join send its first n candidates a token
// with a broken signature. Their SFUs verify it and refuse the client, as a full SFU
// does right after the same check, so the join falls back to candidate n+1 over the
// real network. Zero turns it off.
//
// It exists only in builds with the fastjoinfault tag: joinbench uses it to measure the
// fallback against staging SFUs.
func BreakFastJoinTokens(n int) {
	brokenFastJoinTokens.Store(int32(n))
}

// BreakFastJoinRounds breaks, as BreakFastJoinTokens does, the token of every candidate
// of each later fast join's first n fast_join answers, so the join asks fast_join again
// with the SFUs that failed. Zero turns it off.
func BreakFastJoinRounds(n int) {
	brokenFastJoinRounds.Store(int32(n))
}

func breakFastJoinToken(round, candidate int, token string) string {
	if candidate < int(brokenFastJoinTokens.Load()) || round < int(brokenFastJoinRounds.Load()) {
		return brokenToken(token)
	}
	return token
}

// brokenToken flips one byte of a compact JWS's signature, leaving its header and claims
// as they were, so the SFU gets as far as the signature check. Anything else gets a
// suffix that makes it a different token.
func brokenToken(token string) string {
	dot := strings.LastIndexByte(token, '.')
	sig, err := base64.RawURLEncoding.DecodeString(token[dot+1:])
	if dot < 0 || err != nil || len(sig) == 0 {
		return token + ".broken"
	}
	sig[len(sig)/2] ^= 0xff
	return token[:dot+1] + base64.RawURLEncoding.EncodeToString(sig)
}
