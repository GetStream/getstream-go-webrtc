package event

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestInterceptAllowsUnsubscribeInsideCallback guards against a deadlock when a
// one-shot interceptor removes itself (or registers another handler) while
// Store.Intercept is running.
func TestInterceptAllowsUnsubscribeInsideCallback(t *testing.T) {
	t.Parallel()

	store := identityStore()
	calls := 0
	var remove RemoveHandler
	remove = store.AddInterceptor(func(testEvent) {
		calls++
		remove()
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		store.Intercept(testEvent{kind: "once"})
		store.Intercept(testEvent{kind: "twice"})
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Store.Intercept deadlocked when callback called RemoveHandler")
	}
	require.Equal(t, 1, calls)
}
