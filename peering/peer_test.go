package peering

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"faf-pioneer/applog"
	"faf-pioneer/icebreaker"
	"faf-pioneer/moho"
	"faf-pioneer/util"

	"github.com/pion/ice/v4"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "peering-test")
	if err != nil {
		panic(err)
	}
	if err := applog.Initialize(1, 1, 0, dir); err != nil {
		panic(err)
	}
	code := m.Run()
	applog.Shutdown()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func newTestPeer(t *testing.T, ctx context.Context, offerer bool, gameConn *net.UDPConn) *Peer {
	t.Helper()

	proxyPort, err := util.GetFreeUdpPort()
	require.NoError(t, err)

	gameToIce, iceToGame := newGamePacketQueues()
	gamePort := uint(gameConn.LocalAddr().(*net.UDPAddr).Port)
	proxy, err := moho.NewGameUDPProxy(ctx, gamePort, proxyPort, gameToIce, iceToGame)
	require.NoError(t, err)

	p := &Peer{
		ctx:              ctx,
		offerer:          offerer,
		peerId:           1,
		udpPort:          proxyPort,
		gameToIceChannel: gameToIce,
		iceToGameChannel: iceToGame,
		gameDataProxy:    proxy,
		onStateChanged:   func(*Peer, ice.ConnectionState) {},
		attempts:         &atomic.Uint32{},
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func listenGame(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// wire delivers the published candidates of each peer to the other one, as ICE-Breaker would.
func wire(t *testing.T, a, b *Peer) {
	t.Helper()
	a.onCandidatesGathered = func(s *icebreaker.IceSession, c []string, _ func() bool, _ func()) {
		go func() { require.NoError(t, b.AddCandidates(&icebreaker.CandidatesMessage{Session: s, Candidates: c})) }()
	}
	b.onCandidatesGathered = func(s *icebreaker.IceSession, c []string, _ func() bool, _ func()) {
		go func() { require.NoError(t, a.AddCandidates(&icebreaker.CandidatesMessage{Session: s, Candidates: c})) }()
	}
}

// requireGameDataArrives sends datagrams from the game of a until the game of b receives one.
func requireGameDataArrives(t *testing.T, a *Peer, gameA, gameB *net.UDPConn) {
	t.Helper()
	// The game of A sends to the proxy of A, the game of B must receive it.
	toProxyA := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(a.GetUdpPort())}
	buffer := make([]byte, 1500)
	require.Eventually(t, func() bool {
		_, _ = gameA.WriteToUDP([]byte("hello"), toProxyA) // dropped until connected
		_ = gameB.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		n, _, err := gameB.ReadFromUDP(buffer)
		return err == nil && string(buffer[:n]) == "hello"
	}, 30*time.Second, 50*time.Millisecond)
}

// Two peers connect using plain ICE (host candidates) and the game datagrams of one side arrive at the
// game of the other side. No WebRTC involved. Only the offerer starts the attempt, the answerer answers.
func TestPeersExchangeGameDataOverPlainIce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	gameA, gameB := listenGame(t), listenGame(t)
	a := newTestPeer(t, ctx, true, gameA)
	b := newTestPeer(t, ctx, false, gameB)
	wire(t, a, b)

	require.NoError(t, a.ConnectOnce(nil))
	requireGameDataArrives(t, a, gameA, gameB)

	require.True(t, a.IsActive())
	_, _, ok := a.SelectedPair()
	require.True(t, ok)
}

// Outdated credentials on both sides used to start a ping-pong of restarts. Now the answerer answers the
// outdated offer, the offerer ignores that answer, and the real offer still connects.
func TestOutdatedCredentialsDoNotPreventConnecting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	gameA, gameB := listenGame(t), listenGame(t)
	a := newTestPeer(t, ctx, true, gameA)
	b := newTestPeer(t, ctx, false, gameB)

	offers := atomic.Int32{}
	wire(t, a, b)
	publishOffer := a.onCandidatesGathered
	a.onCandidatesGathered = func(s *icebreaker.IceSession, c []string, current func() bool, abandon func()) {
		offers.Add(1)
		publishOffer(s, c, current, abandon)
	}

	// An offer of an attempt that no longer exists, e.g. delivered late from before a reconnect.
	staleOffer, err := newAttemptUfrag(ufragRoleOffer, 99)
	require.NoError(t, err)
	require.NoError(t, b.AddCandidates(&icebreaker.CandidatesMessage{
		Session: &icebreaker.IceSession{Ufrag: staleOffer, Pwd: "stalepasswordstalepassword"},
	}))
	// An answer to an attempt the offerer never made.
	staleAnswer, err := newAttemptUfrag(ufragRoleAnswer, 42)
	require.NoError(t, err)
	require.NoError(t, a.AddCandidates(&icebreaker.CandidatesMessage{
		Session: &icebreaker.IceSession{Ufrag: staleAnswer, Pwd: "stalepasswordstalepassword"},
	}))

	require.NoError(t, a.ConnectOnce(nil))
	requireGameDataArrives(t, a, gameA, gameB)
	require.EqualValues(t, 1, offers.Load(), "the offerer must not restart because of outdated credentials")
}

func TestAddCandidatesRejectsInvalidCredentials(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, false, listenGame(t))
	require.Error(t, p.AddCandidates(&icebreaker.CandidatesMessage{}), "missing credentials must be rejected")
	require.Error(t, p.AddCandidates(&icebreaker.CandidatesMessage{
		Session: &icebreaker.IceSession{Ufrag: "o1xabc"},
	}), "empty password must be rejected")
	require.Error(t, p.AddCandidates(&icebreaker.CandidatesMessage{
		Session: &icebreaker.IceSession{Ufrag: "pionRandomUfrag1", Pwd: "p"},
	}), "a ufrag without attempt number comes from an incompatible version")

	p.mu.Lock()
	defer p.mu.Unlock()
	require.Nil(t, p.agent)
}

func TestAnswererNeverStartsAnAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, false, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {
		t.Error("the answerer must not publish candidates without an offer")
	}
	require.Error(t, p.ConnectOnce(nil))

	p.mu.Lock()
	defer p.mu.Unlock()
	require.Nil(t, p.agent)
}

// The answerer answers each new offer with a new agent and echoes its attempt number.
func TestAnswererAnswersEachNewOffer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, false, listenGame(t))
	answers := make(chan string, 4)
	p.onCandidatesGathered = func(s *icebreaker.IceSession, _ []string, _ func() bool, _ func()) { answers <- s.Ufrag }

	offer := func(attempt uint32) *icebreaker.CandidatesMessage {
		ufrag, err := newAttemptUfrag(ufragRoleOffer, attempt)
		require.NoError(t, err)
		return &icebreaker.CandidatesMessage{Session: &icebreaker.IceSession{Ufrag: ufrag, Pwd: "offerpasswordofferpassword"}}
	}
	requireAnswer := func(attempt uint32) {
		select {
		case ufrag := <-answers:
			role, answered, ok := parseAttemptUfrag(ufrag)
			require.True(t, ok)
			require.Equal(t, ufragRoleAnswer, role)
			require.Equal(t, attempt, answered)
		case <-time.After(10 * time.Second):
			t.Fatal("no answer published")
		}
	}

	first := offer(1)
	require.NoError(t, p.AddCandidates(first))
	requireAnswer(1)
	p.mu.Lock()
	firstGen := p.agentGen
	p.mu.Unlock()

	require.NoError(t, p.AddCandidates(first), "a duplicate offer is ignored")
	require.True(t, p.isCurrentAgent(firstGen))

	require.NoError(t, p.AddCandidates(offer(2)))
	requireAnswer(2)
	require.False(t, p.isCurrentAgent(firstGen), "a new offer replaces the agent of the earlier one")
}

// The offerer connects only with the answer to its current attempt and never restarts on its own because of
// other credentials.
func TestOffererUsesOnlyTheAnswerToItsCurrentAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	require.NoError(t, p.ConnectOnce(nil))
	require.NoError(t, p.ConnectOnce(nil))

	p.mu.Lock()
	attempt, gen := p.attempt, p.agentGen
	p.mu.Unlock()
	require.EqualValues(t, 2, attempt)

	message := func(role byte, attempt uint32) *icebreaker.CandidatesMessage {
		ufrag, err := newAttemptUfrag(role, attempt)
		require.NoError(t, err)
		return &icebreaker.CandidatesMessage{Session: &icebreaker.IceSession{Ufrag: ufrag, Pwd: "answerpasswordanswerpassword"}}
	}
	dialStarted := func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.dialStarted
	}

	require.NoError(t, p.AddCandidates(message(ufragRoleAnswer, 1)), "answer to the previous attempt")
	require.False(t, dialStarted())
	require.NoError(t, p.AddCandidates(message(ufragRoleOffer, 2)), "an offer from the answering side")
	require.False(t, dialStarted())

	require.NoError(t, p.AddCandidates(message(ufragRoleAnswer, 2)))
	require.True(t, dialStarted())

	require.NoError(t, p.AddCandidates(message(ufragRoleAnswer, 2)), "a second answer to the same attempt")
	require.True(t, p.isCurrentAgent(gen), "other credentials never restart the offerer's attempt")
}

func TestAnswererDoesNotReconnectOnItsOwn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, false, listenGame(t))
	m := &PeerManager{ctx: ctx, peers: map[uint]*Peer{p.PeerId(): p}, reconnectionRequests: make(chan uint, 1)}

	m.onPeerStateChanged(p, ice.ConnectionStateFailed)
	m.scheduleReconnection(p.PeerId())
	require.Empty(t, m.reconnectionRequests)
}

func TestParseIceServers(t *testing.T) {
	uris, err := ParseIceServers([]icebreaker.SessionGameResponseServer{{
		Username:   "user",
		Credential: "secret",
		Urls: []string{
			"stun://coturn.example:3478",
			"turn://coturn.example:3478?transport=udp",
			"turns://coturn.example:5349?transport=tcp",
		},
	}})
	require.NoError(t, err)
	require.Len(t, uris, 3)
	require.Empty(t, uris[0].Username)
	require.Equal(t, "user", uris[1].Username)
	require.Equal(t, "secret", uris[1].Password)
	require.Equal(t, "coturn.example", uris[1].Host)
	require.Equal(t, 3478, uris[1].Port)
	require.Equal(t, "user", uris[2].Username)

	_, err = ParseIceServers([]icebreaker.SessionGameResponseServer{{Urls: []string{"http://nope"}}})
	require.Error(t, err)
}

func TestConnectOnceAfterCloseDoesNotCreateAgent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	require.NoError(t, p.Close())
	require.NoError(t, p.Close(), "closing twice must not panic")
	require.Error(t, p.ConnectOnce(nil))
	require.False(t, p.IsConnecting())
}

func TestStalledAttemptWithoutRemoteCandidatesEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	states := make(chan ice.ConnectionState, 8)
	p := newTestPeer(t, ctx, true, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	p.onStateChanged = func(_ *Peer, s ice.ConnectionState) { states <- s }

	require.NoError(t, p.ConnectOnce(nil))
	require.True(t, p.IsConnecting())

	// What the timer does when no candidates ever arrived.
	p.mu.Lock()
	gen := p.agentGen
	p.mu.Unlock()
	p.endStalledAttempt(gen)
	require.Equal(t, ice.ConnectionStateClosed, <-states)
	require.False(t, p.IsConnecting(), "a stalled attempt must not block the next reconnection")
}

// An answer that arrives right after the stall timer fired belongs to the ended attempt: it must not dial the
// closed agent. The next offer gets its own answer.
func TestAnswerAfterStalledAttemptIsIgnored(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	require.NoError(t, p.ConnectOnce(nil))

	p.mu.Lock()
	gen, attempt := p.agentGen, p.attempt
	p.mu.Unlock()
	p.endStalledAttempt(gen)

	ufrag, err := newAttemptUfrag(ufragRoleAnswer, attempt)
	require.NoError(t, err)
	require.NoError(t, p.AddCandidates(&icebreaker.CandidatesMessage{
		Session: &icebreaker.IceSession{Ufrag: ufrag, Pwd: "answerpasswordanswerpassword"},
	}))

	p.mu.Lock()
	defer p.mu.Unlock()
	require.Nil(t, p.agent, "the stalled agent must be closed")
	require.False(t, p.dialStarted)
}

func TestOutdatedAgentIsNotCurrent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	require.NoError(t, p.ConnectOnce(nil))
	p.mu.Lock()
	first := p.agentGen
	p.mu.Unlock()
	require.True(t, p.isCurrentAgent(first))

	require.NoError(t, p.ConnectOnce(nil))
	require.False(t, p.isCurrentAgent(first))
}

// Force relay exists to keep the player's addresses private: a failed relay-only attempt must not make the
// next attempt gather and publish host or server reflexive candidates.
func TestFailedRelayOnlyAttemptKeepsRelayOnly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	p.forceTurnRelay = true
	m := &PeerManager{ctx: ctx, peers: map[uint]*Peer{}}

	m.onPeerStateChanged(p, ice.ConnectionStateFailed)

	p.mu.Lock()
	defer p.mu.Unlock()
	require.True(t, p.forceTurnRelay)
}

func TestRelayOnlyAttemptPublishesNoHostOrReflexiveCandidates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	p.forceTurnRelay = true
	published := make(chan []string, 1)
	p.onCandidatesGathered = func(_ *icebreaker.IceSession, c []string, _ func() bool, _ func()) { published <- c }

	// Without a TURN server there is nothing to gather, and nothing else may be published instead.
	require.NoError(t, p.ConnectOnce(nil))

	select {
	case candidates := <-published:
		for _, c := range candidates {
			require.NotContains(t, c, "typ host")
			require.NotContains(t, c, "typ srflx")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("gathering did not finish")
	}
}

// connectTestPeers connects two peers over loopback ICE and returns their games once a datagram made it
// from game A to game B.
func connectTestPeers(t *testing.T, ctx context.Context) (gameA, gameB *net.UDPConn, toProxyA *net.UDPAddr) {
	t.Helper()

	gameA, gameB = listenGame(t), listenGame(t)
	a := newTestPeer(t, ctx, true, gameA)
	b := newTestPeer(t, ctx, false, gameB)

	wire(t, a, b)

	require.NoError(t, a.ConnectOnce(nil))
	requireGameDataArrives(t, a, gameA, gameB)
	toProxyA = &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(a.GetUdpPort())}

	// Drain the greetings still in flight.
	buffer := make([]byte, 1500)
	for {
		_ = gameB.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		if _, _, err := gameB.ReadFromUDP(buffer); err != nil {
			break
		}
	}
	return gameA, gameB, toProxyA
}

// A burst of game packets, as after the game launches, must not be dropped between ICE and the game.
func TestBurstOfGamePacketsIsNotDropped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	gameA, gameB, toProxyA := connectTestPeers(t, ctx)
	require.NoError(t, gameB.SetReadBuffer(4<<20))

	const burst = 200
	payload := make([]byte, 500)
	for i := 0; i < burst; i++ {
		payload[0], payload[1] = byte(i>>8), byte(i)
		_, err := gameA.WriteToUDP(payload, toProxyA)
		require.NoError(t, err)
	}

	received := 0
	buffer := make([]byte, 1500)
	for received < burst {
		_ = gameB.SetReadDeadline(time.Now().Add(time.Second))
		if _, _, err := gameB.ReadFromUDP(buffer); err != nil {
			break
		}
		received++
	}
	require.Equal(t, burst, received, "game packets were dropped between ICE and the game")
}

// When Dial/Accept give up, the agent must be closed: pion would keep checking and could still connect, and the
// remote would then send game data that nothing here forwards to the game.
func TestTimedOutAttemptClosesItsAgent(t *testing.T) {
	previous := connectTimeout
	connectTimeout = 300 * time.Millisecond
	t.Cleanup(func() { connectTimeout = previous })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	states := make(chan ice.ConnectionState, 8)
	p := newTestPeer(t, ctx, false, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	p.onStateChanged = func(_ *Peer, s ice.ConnectionState) { states <- s }

	// An offer without candidates: Accept can never connect and times out.
	ufrag, err := newAttemptUfrag(ufragRoleOffer, 1)
	require.NoError(t, err)
	require.NoError(t, p.AddCandidates(&icebreaker.CandidatesMessage{
		Session: &icebreaker.IceSession{Ufrag: ufrag, Pwd: "offerpasswordofferpassword"},
	}))

	deadline := time.After(5 * time.Second)
	for failed := false; !failed; {
		select {
		case s := <-states:
			failed = s == ice.ConnectionStateFailed
		case <-deadline:
			t.Fatal("the timed-out attempt was not reported as failed")
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	require.Nil(t, p.agent, "the timed-out agent must be closed")
}

// The offerer waits for an answer until the remote's candidates arrive; that is when a lost offer can be repeated.
func TestAwaitingAnswerUntilTheAnswerArrives(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	offerer := newTestPeer(t, ctx, true, listenGame(t))
	offerer.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	require.False(t, offerer.AwaitingAnswer(), "no attempt yet")
	require.NoError(t, offerer.ConnectOnce(nil))
	require.True(t, offerer.AwaitingAnswer())

	offerer.mu.Lock()
	gen := offerer.agentGen
	offerer.mu.Unlock()
	offerer.endStalledAttempt(gen)
	require.False(t, offerer.AwaitingAnswer(), "an ended attempt waits for nothing")

	answerer := newTestPeer(t, ctx, false, listenGame(t))
	require.False(t, answerer.AwaitingAnswer(), "the answerer never waits for an answer")
}

// Packets queued while there was no connection are dropped when a connection starts.
func TestDrainQueue(t *testing.T) {
	queue := make(chan []byte, 4)
	queue <- []byte{1}
	queue <- []byte{2}
	require.Equal(t, 2, drainQueue(queue))
	require.Equal(t, 0, drainQueue(queue))
}

// The offerer's wait for the answer starts when its offer is published, not when the attempt starts: gathering
// must not eat into the time the answer has to arrive.
func TestAnswerTimeoutStartsWhenTheOfferIsPublished(t *testing.T) {
	previousAnswer, previousUnpublished := answerTimeout, unpublishedAttemptTimeout
	answerTimeout, unpublishedAttemptTimeout = 300*time.Millisecond, time.Minute
	t.Cleanup(func() { answerTimeout, unpublishedAttemptTimeout = previousAnswer, previousUnpublished })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	published := make(chan time.Time, 1)
	closed := make(chan time.Time, 1)
	p := newTestPeer(t, ctx, true, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) { published <- time.Now() }
	p.onStateChanged = func(_ *Peer, s ice.ConnectionState) {
		if s == ice.ConnectionStateClosed {
			closed <- time.Now()
		}
	}
	require.NoError(t, p.ConnectOnce(nil))

	var publishedAt, closedAt time.Time
	select {
	case publishedAt = <-published:
	case <-time.After(10 * time.Second):
		t.Fatal("the offer was never published")
	}
	select {
	case closedAt = <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the unanswered attempt never ended")
	}
	require.GreaterOrEqual(t, closedAt.Sub(publishedAt), answerTimeout-20*time.Millisecond,
		"the attempt ended before the answer had its time")
}

// Only an offer from an attempt started before a resubscription can have been missed by it.
func TestAwaitingAnswerSinceComparesWithTheAttemptStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	before := time.Now()
	time.Sleep(5 * time.Millisecond)
	require.NoError(t, p.ConnectOnce(nil))
	time.Sleep(5 * time.Millisecond)
	after := time.Now()

	require.False(t, p.AwaitingAnswerSince(before), "the attempt started after that time")
	require.True(t, p.AwaitingAnswerSince(after), "the attempt started before that time and is unanswered")
}

// Two resubscription handlers that both saw the unanswered attempt A must not both replace it: the second one
// would close the attempt B the first one started, although B started after both resubscriptions.
func TestRepeatedOfferReplacesAnUnansweredAttemptOnlyOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	p.onCandidatesGathered = func(*icebreaker.IceSession, []string, func() bool, func()) {}
	require.NoError(t, p.ConnectOnce(nil))
	time.Sleep(5 * time.Millisecond)
	first, second := time.Now(), time.Now()

	repeated, err := p.RepeatOfferIfAwaitingAnswerSince(first, nil)
	require.NoError(t, err)
	require.True(t, repeated, "attempt A started before the resubscription and is unanswered")
	p.mu.Lock()
	attemptB := p.attempt
	p.mu.Unlock()

	repeated, err = p.RepeatOfferIfAwaitingAnswerSince(second, nil)
	require.NoError(t, err)
	require.False(t, repeated, "attempt B started after the resubscription")
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Equal(t, attemptB, p.attempt)
}

// Abandoning an attempt whose candidates could not be sent must not close the attempt started after it.
func TestAbandoningAnAttemptKeepsTheNewerOne(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := newTestPeer(t, ctx, true, listenGame(t))
	abandons := make(chan func(), 2)
	p.onCandidatesGathered = func(_ *icebreaker.IceSession, _ []string, _ func() bool, abandon func()) {
		abandons <- abandon
	}
	closed := make(chan struct{}, 2)
	p.onStateChanged = func(_ *Peer, state ice.ConnectionState) {
		if state == ice.ConnectionStateClosed {
			closed <- struct{}{}
		}
	}

	require.NoError(t, p.ConnectOnce(nil))
	abandonA := <-abandons
	require.NoError(t, p.ConnectOnce(nil))
	<-abandons

	abandonA()
	require.True(t, p.AwaitingAnswer(), "attempt B must keep running")
	select {
	case <-closed:
		t.Fatal("abandoning the replaced attempt must not report a closed attempt")
	default:
	}
}
