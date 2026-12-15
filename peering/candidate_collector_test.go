package peering

import (
	"context"
	"net"
	"testing"
	"time"

	"faf-pioneer/icebreaker"

	"github.com/pion/stun/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func newObservedLogger() (*zap.Logger, *observer.ObservedLogs) {
	core, logs := observer.New(zapcore.DebugLevel)
	return zap.New(core), logs
}

func TestCollectorPublishesOnCompletionWhenGatheringIsFast(t *testing.T) {
	logger, logs := newObservedLogger()
	c := newCandidateCollector(time.Now())
	c.add(mustHost(t, "192.168.0.2"))
	c.add(mustRelay(t))

	candidates, ok := c.takeOnComplete(logger, false)
	require.True(t, ok)
	require.Len(t, candidates, 2)

	_, ok = c.takeOnDeadline(logger, false)
	require.False(t, ok, "the deadline must not publish a second time")
	require.Equal(t, true, logs.All()[0].ContextMap()["complete"])
}

func TestCollectorPublishesPartialCandidatesAtDeadline(t *testing.T) {
	logger, logs := newObservedLogger()
	c := newCandidateCollector(time.Now())
	c.add(mustHost(t, "192.168.0.2"))

	candidates, ok := c.takeOnDeadline(logger, false)
	require.True(t, ok)
	require.Len(t, candidates, 1)
	require.Equal(t, false, logs.All()[0].ContextMap()["complete"])

	// A slow server answers after publishing: dropped, and completion does not publish again.
	c.add(mustRelay(t))
	_, ok = c.takeOnComplete(logger, false)
	require.False(t, ok)
	late := logs.All()[1].ContextMap()
	require.Equal(t, int64(1), late["lateRelay"])
}

func TestCollectorWaitsForCompletionWhenNothingWasGatheredAtDeadline(t *testing.T) {
	logger, _ := newObservedLogger()
	c := newCandidateCollector(time.Now())

	_, ok := c.takeOnDeadline(logger, false)
	require.False(t, ok)

	c.add(mustHost(t, "192.168.0.2"))
	candidates, ok := c.takeOnComplete(logger, false)
	require.True(t, ok)
	require.Len(t, candidates, 1)
}

// A TURN server that accepts no TCP connections must not delay publishing beyond the gather deadline.
func TestUnreachableTurnServerDoesNotDelayCandidatesBeyondDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// A listener with a full backlog that never accepts would be platform dependent; instead point the
	// TURN client at a TCP server that accepts but never answers, so the allocation hangs.
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()

	turnUri, err := stun.ParseURI("turn:" + listener.Addr().String() + "?transport=tcp")
	require.NoError(t, err)
	turnUri.Username = "user"
	turnUri.Password = "pass"

	published := make(chan []string, 4)
	p := newTestPeer(t, ctx, true, listenGame(t))
	p.gatherDeadline = 500 * time.Millisecond
	p.onCandidatesGathered = func(_ *icebreaker.IceSession, c []string, _ func() bool, _ func()) { published <- c }

	start := time.Now()
	require.NoError(t, p.ConnectOnce([]*stun.URI{turnUri}))

	select {
	case candidates := <-published:
		require.NotEmpty(t, candidates)
		require.Less(t, time.Since(start), 3*time.Second)
	case <-time.After(5 * time.Second):
		t.Fatal("candidates were not published at the gather deadline")
	}

	select {
	case <-published:
		t.Fatal("candidates must only be published once")
	case <-time.After(time.Second):
	}
}
