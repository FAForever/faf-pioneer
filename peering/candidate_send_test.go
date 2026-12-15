package peering

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"faf-pioneer/icebreaker"
	"faf-pioneer/util"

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
	entry := "peerClosing"
	if candidates, ok := msg.(icebreaker.CandidatesMessage); ok {
		entry = candidates.Session.Ufrag
		if r.blocking.CompareAndSwap(true, false) {
			close(r.entered)
			<-r.block // a slow HTTP request
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent = append(r.sent, entry)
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
		publish(&icebreaker.IceSession{Ufrag: "old", Pwd: "p"}, nil, oldCurrent.Load, func() {})
		close(oldDone)
	}()
	<-sender.entered // the old send is in flight

	// The attempt is replaced and the new one publishes its candidates.
	oldCurrent.Store(false)
	newDone := make(chan struct{})
	go func() {
		publish(&icebreaker.IceSession{Ufrag: "new", Pwd: "p"}, nil, func() bool { return true }, func() {})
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

	m.onPeerCandidatesGathered(7)(&icebreaker.IceSession{Ufrag: "old", Pwd: "p"}, nil, func() bool { return false }, func() {})

	require.Empty(t, sender.order())
}

func newBlockingSender() *recordingSender {
	sender := &recordingSender{block: make(chan struct{}), entered: make(chan struct{})}
	sender.blocking.Store(true)
	return sender
}

// A peer that is removed and created again gets a new Peer, but its sends must still be ordered after the
// in-flight send of the old one.
func TestCandidatesOfARecreatedPeerAreSentAfterTheOldPeersInFlightSend(t *testing.T) {
	sender := newBlockingSender()
	m := &PeerManager{ctx: context.Background(), sendEvent: sender.send}

	oldDone := make(chan struct{})
	go func() {
		m.onPeerCandidatesGathered(7)(&icebreaker.IceSession{Ufrag: "old", Pwd: "p"}, nil, func() bool { return true }, func() {})
		close(oldDone)
	}()
	<-sender.entered

	newDone := make(chan struct{})
	go func() { // the recreated peer has its own callback
		m.onPeerCandidatesGathered(7)(&icebreaker.IceSession{Ufrag: "new", Pwd: "p"}, nil, func() bool { return true }, func() {})
		close(newDone)
	}()

	select {
	case <-newDone:
		t.Fatal("the recreated peer's send must wait for the old peer's in-flight send")
	case <-time.After(100 * time.Millisecond):
	}

	close(sender.block)
	<-oldDone
	<-newDone
	require.Equal(t, []string{"old", "new"}, sender.order())
}

// Leaving the game must not let an in-flight candidate send arrive after the closing event, as the remote
// would then create the peer again.
func TestPeerClosingIsSentAfterInFlightCandidateSends(t *testing.T) {
	sender := newBlockingSender()
	m := &PeerManager{ctx: context.Background(), sendEvent: sender.send, peers: map[uint]*Peer{}}

	go m.onPeerCandidatesGathered(7)(&icebreaker.IceSession{Ufrag: "inflight", Pwd: "p"}, nil, func() bool { return true }, func() {})
	<-sender.entered

	closed := make(chan struct{})
	go func() {
		m.HandleGameDisconnected()
		close(closed)
	}()

	select {
	case <-closed:
		t.Fatal("the closing event must wait for the in-flight candidate send")
	case <-time.After(100 * time.Millisecond):
	}

	close(sender.block)
	<-closed
	require.Equal(t, []string{"inflight", "peerClosing"}, sender.order())
}

// A player that leaves during the settle time of its subscription must not get a peer again from it.
func TestDelayedSubscriptionDoesNotRecreateARemovedPeer(t *testing.T) {
	settle := remoteSubscribeSettle
	remoteSubscribeSettle = 20 * time.Millisecond
	defer func() { remoteSubscribeSettle = settle }()

	// The local player is the answerer (larger id), so creating the peer starts nothing.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gamePort, err := util.GetFreeUdpPort()
	require.NoError(t, err)
	m := &PeerManager{ctx: ctx, localUserId: 9, gameUdpPort: gamePort, peers: map[uint]*Peer{},
		reconnectionRequests: make(chan uint, maxLobbyPeers)}
	require.NotNil(t, m.addPeerIfMissing(7))

	m.onRemoteSubscribed(7)
	m.RemovePeer(7)
	time.Sleep(100 * time.Millisecond)
	_, exists := m.GetPeerById(7)
	require.False(t, exists, "the subscription was announced before the player left")

	m.onRemoteSubscribed(7) // the player joins again
	require.Eventually(t, func() bool { _, ok := m.GetPeerById(7); return ok }, time.Second, 10*time.Millisecond)
	peer, _ := m.GetPeerById(7)
	_ = peer.Close()
}
