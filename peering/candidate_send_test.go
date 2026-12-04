package peering

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"faf-pioneer/icebreaker"

	"github.com/stretchr/testify/require"
)

type recordingSender struct {
	mu       sync.Mutex
	sent     []string // ufrags in the order the sends completed
	block    chan struct{}
	blocking atomic.Bool
	entered  chan struct{}
}

func (r *recordingSender) send(msg icebreaker.EventMessage) error {
	candidates := msg.(icebreaker.CandidatesMessage)
	if r.blocking.CompareAndSwap(true, false) {
		close(r.entered)
		<-r.block // a slow HTTP request
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent = append(r.sent, candidates.Session.Ufrag)
	return nil
}

func (r *recordingSender) order() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.sent...)
}

// A slow send of an outdated attempt must not reach the remote after the send of the newer attempt.
func TestCandidatesOfANewerAttemptAreSentAfterAnInFlightOutdatedSend(t *testing.T) {
	sender := &recordingSender{block: make(chan struct{}), entered: make(chan struct{})}
	sender.blocking.Store(true)
	m := &PeerManager{ctx: context.Background(), sendEvent: sender.send}
	publish := m.onPeerCandidatesGathered(7)

	var oldCurrent atomic.Bool
	oldCurrent.Store(true)

	oldDone := make(chan struct{})
	go func() {
		publish(&icebreaker.IceSession{Ufrag: "old", Pwd: "p"}, nil, oldCurrent.Load)
		close(oldDone)
	}()
	<-sender.entered // the old send is in flight

	// The attempt is replaced and the new one publishes its candidates.
	oldCurrent.Store(false)
	newDone := make(chan struct{})
	go func() {
		publish(&icebreaker.IceSession{Ufrag: "new", Pwd: "p"}, nil, func() bool { return true })
		close(newDone)
	}()

	select {
	case <-newDone:
		t.Fatal("the newer send must wait for the in-flight outdated send")
	case <-time.After(100 * time.Millisecond):
	}

	close(sender.block)
	<-oldDone
	<-newDone
	require.Equal(t, []string{"old", "new"}, sender.order())
}

func TestCandidatesOfAnOutdatedAttemptAreNotSent(t *testing.T) {
	sender := &recordingSender{block: make(chan struct{}), entered: make(chan struct{})}
	m := &PeerManager{ctx: context.Background(), sendEvent: sender.send}

	m.onPeerCandidatesGathered(7)(&icebreaker.IceSession{Ufrag: "old", Pwd: "p"}, nil, func() bool { return false })

	require.Empty(t, sender.order())
}
