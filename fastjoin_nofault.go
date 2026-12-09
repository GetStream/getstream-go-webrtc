//go:build !fastjoinfault

package rtc

// breakFastJoinToken does nothing: only builds with the fastjoinfault tag break tokens
// (fastjoin_fault.go).
func breakFastJoinToken(_ int, _ int, token string) string { return token }
