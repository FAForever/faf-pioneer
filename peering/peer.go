package peering

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"faf-pioneer/applog"
	"faf-pioneer/icebreaker"
	"faf-pioneer/moho"

	"github.com/pion/ice/v4"
	"github.com/pion/stun/v3"
	"go.uber.org/zap"
)

// connectTimeout is the time we give the connectivity checks of one ICE attempt to find a working candidate pair,
// once both sides' candidates are known (a variable for tests). In the network lab the slowest working check phase
// took a few seconds (5 % loss, TURN over TCP only). An attempt gathered while the network was down (host candidates
// only) cannot connect; with 30 s it held the link for 20 s after the network was back (FINDINGS F8).
var connectTimeout = 10 * time.Second

// answerTimeout is how long the offerer waits for the answer once its offer is sent, before it offers again (a
// variable for tests). A lost offer or answer used to cost the whole connectTimeout (FINDINGS F1). It covers the
// signalling round trip plus the answerer's gathering (at most gatherDeadline): at 4 s signalling latency each way
// that is 4 + 3 + 4 = 11 s. The offerer's own gathering comes before the timer starts.
var answerTimeout = 12 * time.Second

// unpublishedAttemptTimeout ends an offerer's attempt whose offer was never published at all (a variable for tests).
var unpublishedAttemptTimeout = 2 * answerTimeout

const (
	// gameReadBufferSize must fit any datagram the game sends.
	gameReadBufferSize = 65535
	// gamePacketQueueSize is how many game packets may wait between ICE and the game proxy in each direction.
	// Packets arrive in bursts (e.g. when the game launches); with an unbuffered channel every packet that
	// arrived while the other side was busy writing the previous one was dropped.
	gamePacketQueueSize = 256
)

// newGamePacketQueues creates the queues between the game proxy and ICE (game to ICE, ICE to game).
func newGamePacketQueues() (chan []byte, chan []byte) {
	return make(chan []byte, gamePacketQueueSize), make(chan []byte, gamePacketQueueSize)
}

type PeerMeta interface {
	IsOfferer() bool
	PeerId() uint
	GetUdpPort() uint
}

// Peer is the plain ICE connection to one remote player. There is no WebRTC peer connection: each
// attempt is a single ice.Agent and the game datagrams are sent as-is over the selected candidate pair.
//
// The roles are strict, as in the Java ICE adapter: the offerer starts every attempt (ConnectOnce) and sends
// an offer, the answerer creates its agent only when an offer arrives and answers it. An answer never causes
// a new offer, so outdated credentials cost at most one failed attempt and never start a restart loop.
type Peer struct {
	offerer bool
	peerId  uint
	ctx     context.Context
	udpPort uint
	// iceServers are the STUN/TURN servers the answerer gathers with when an offer arrives.
	iceServers []*stun.URI

	gameToIceChannel chan []byte
	iceToGameChannel chan []byte
	gameDataProxy    *moho.GameUDPProxy

	onCandidatesGathered func(session *icebreaker.IceSession, candidates []string, stillCurrent func() bool,
		abandon func())
	onStateChanged func(peer *Peer, state ice.ConnectionState)

	// attempts numbers the offers to this remote player. It outlives the Peer (see PeerManager.attemptCounter),
	// so a late answer for a removed peer cannot match an attempt of the peer created again.
	attempts *atomic.Uint32

	// mu guards the per-attempt state below. Never call out to the PeerManager while holding it.
	mu       sync.Mutex
	agent    *ice.Agent
	agentGen uint64
	// attempt is the attempt number of the current agent: the one we offered, or the one of the offer we answer.
	attempt         uint32
	attemptStarted  time.Time
	state           ice.ConnectionState
	dialStarted     bool
	usedRemoteUfrag string
	closed          bool
	connCancel      context.CancelFunc

	forceTurnRelay bool
	// hostNetworks, when not empty, limits the host candidates to these networks (launcher.Info).
	hostNetworks []*net.IPNet
	// gatherDeadline overrides the default gatherDeadline (tests only).
	gatherDeadline        time.Duration
	reconnectionScheduled bool
	reconnectMu           sync.Mutex
	disabled              bool
}

func (p *Peer) IsOfferer() bool  { return p.offerer }
func (p *Peer) PeerId() uint     { return p.peerId }
func (p *Peer) GetUdpPort() uint { return p.udpPort }

func (p *Peer) Disable() {
	p.reconnectMu.Lock()
	defer p.reconnectMu.Unlock()
	p.disabled = true
	applog.FromContext(p.ctx).Info(
		"Peer disabled – no more reconnection attempts",
		zap.Uint("peerId", p.peerId),
	)
}

func (p *Peer) IsDisabled() bool {
	p.reconnectMu.Lock()
	defer p.reconnectMu.Unlock()
	return p.disabled
}

func CreatePeer(
	parentContext context.Context,
	offerer bool,
	peerId uint,
	peerManager *PeerManager,
	gameToIcePort uint,
	iceToGamePort uint,
) (*Peer, error) {
	ctx := applog.AddContextFields(parentContext,
		zap.Uint("remotePlayerId", peerId),
		zap.Bool("localOfferer", offerer),
		zap.Uint("gameToIcePort", gameToIcePort),
		zap.Uint("iceToGamePort", iceToGamePort),
	)

	applog.FromContext(ctx).Debug("Creating a peer")

	gameToIceChannel, iceToGameChannel := newGamePacketQueues()

	// `iceToGamePort` is the udp port the game listens on for all peers.
	// `gameToIcePort` is from where we're proxying all the data to local game port.
	gameUdpProxy, err := moho.NewGameUDPProxy(
		ctx,
		iceToGamePort,
		gameToIcePort,
		gameToIceChannel,
		iceToGameChannel,
	)
	if err != nil {
		return nil, err
	}

	return &Peer{
		ctx:                  ctx,
		offerer:              offerer,
		peerId:               peerId,
		udpPort:              gameToIcePort,
		gameToIceChannel:     gameToIceChannel,
		iceToGameChannel:     iceToGameChannel,
		gameDataProxy:        gameUdpProxy,
		onCandidatesGathered: peerManager.onPeerCandidatesGathered(peerId),
		onStateChanged:       peerManager.onPeerStateChanged,
		attempts:             peerManager.attemptCounter(peerId),
		iceServers:           peerManager.turnServer,
		forceTurnRelay:       peerManager.forceTurnRelay,
		hostNetworks:         peerManager.hostNetworks,
	}, nil
}

// ConnectOnce starts a fresh ICE attempt of the offerer: a new agent gathers candidates, which are published
// as the offer through onCandidatesGathered. As soon as the answer arrives the agent connects. The answerer
// never starts attempts, it answers the offers in AddCandidates.
func (p *Peer) ConnectOnce(iceServers []*stun.URI) error {
	_, err := p.connectOnceIf(iceServers, nil)
	return err
}

// RepeatOfferIfAwaitingAnswerSince starts a fresh attempt like ConnectOnce, but only if the current attempt
// started before t and still waits for the answer (see AwaitingAnswerSince). The check and the replacement share
// one critical section: of two callers that both saw the old attempt, the second sees the attempt the first one
// started and keeps it. It reports whether it started an attempt.
func (p *Peer) RepeatOfferIfAwaitingAnswerSince(t time.Time, iceServers []*stun.URI) (bool, error) {
	return p.connectOnceIf(iceServers, func() bool { return p.awaitingAnswerSinceLocked(t) })
}

// connectOnceIf starts a fresh offerer attempt if cond (nil: always), checked while holding p.mu, holds.
func (p *Peer) connectOnceIf(iceServers []*stun.URI, cond func() bool) (bool, error) {
	if !p.offerer {
		return false, errors.New("only the offerer starts ICE attempts")
	}
	if p.IsDisabled() {
		return false, errors.New("peer is disabled")
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Close can have finished between the check above and taking the lock.
	if p.closed {
		return false, errors.New("peer is closed")
	}
	if cond != nil && !cond() {
		return false, nil
	}

	gen, err := p.startAttemptLocked(iceServers, ufragRoleOffer, p.attempts.Add(1))
	if err != nil {
		return true, err
	}

	// If the answer never reaches us (lost in signalling, signalling down on either side, or the remote cannot
	// gather) no connect attempt would start and nothing would ever replace this agent. End the attempt then, so
	// that a reconnection gets scheduled: answerTimeout after the offer is sent (see startAttemptLocked), and
	// here in case it never is.
	time.AfterFunc(unpublishedAttemptTimeout, func() { p.endStalledAttempt(gen) })
	return true, nil
}

// startAttemptLocked replaces the current agent with a new one for the given attempt and starts gathering.
// The gathered candidates are published with the role (offer or answer) and attempt number in the ufrag.
func (p *Peer) startAttemptLocked(iceServers []*stun.URI, role byte, attempt uint32) (uint64, error) {
	p.closeAgentLocked()

	localUfrag, err := newAttemptUfrag(role, attempt)
	if err != nil {
		return 0, err
	}

	agent, err := p.newAgent(iceServers, localUfrag)
	if err != nil && p.forceTurnRelay {
		// Never fall back to host or server reflexive candidates: force relay keeps the addresses private.
		return 0, fmt.Errorf("cannot create relay-only ICE agent (no usable TURN server?): %w", err)
	}
	if err != nil {
		return 0, fmt.Errorf("cannot create ICE agent: %w", err)
	}

	p.agentGen++
	gen := p.agentGen
	p.agent = agent
	p.attempt = attempt
	p.attemptStarted = time.Now()
	p.state = ice.ConnectionStateNew
	p.dialStarted = false
	p.usedRemoteUfrag = ""

	if err := agent.OnConnectionStateChange(func(state ice.ConnectionState) {
		p.handleStateChange(gen, state)
	}); err != nil {
		p.closeAgentLocked()
		return 0, fmt.Errorf("cannot register state handler: %w", err)
	}

	relayOnly := p.forceTurnRelay
	collector := newCandidateCollector(time.Now())
	publish := func(candidates []string) {
		ufrag, pwd, err := agent.GetLocalUserCredentials()
		if err != nil {
			applog.FromContext(p.ctx).Error("Cannot read local ICE credentials", zap.Error(err))
			return
		}
		if !p.isCurrentAgent(gen) {
			return // replaced or closed while gathering, do not publish outdated credentials
		}
		p.onCandidatesGathered(&icebreaker.IceSession{Ufrag: ufrag, Pwd: pwd}, candidates,
			func() bool { return p.isCurrentAgent(gen) }, func() { p.endAttemptOf(gen) })
		if role == ufragRoleOffer {
			// The offer is out (or its send failed, which ends the attempt anyway): wait for the answer.
			time.AfterFunc(answerTimeout, func() { p.endStalledAttempt(gen) })
		}
	}

	if err := agent.OnCandidate(func(c ice.Candidate) {
		if c != nil {
			collector.add(c)
			return
		}

		// Gathering finished.
		if candidates, ok := collector.takeOnComplete(applog.FromContext(p.ctx), relayOnly); ok {
			publish(candidates)
		}
	}); err != nil {
		p.closeAgentLocked()
		return 0, fmt.Errorf("cannot register candidate handler: %w", err)
	}

	applog.FromContext(p.ctx).Info("Gathering ICE candidates",
		applog.Lifecycle(applog.LifecycleAttemptGathering),
		zap.Bool("relayOnly", p.forceTurnRelay),
		zap.Uint32("attempt", attempt),
		zap.String("role", string(role)),
	)
	if err := agent.GatherCandidates(); err != nil {
		p.closeAgentLocked()
		return 0, fmt.Errorf("cannot gather candidates: %w", err)
	}

	// Do not let one unreachable STUN/TURN server hold back the candidates we already have.
	time.AfterFunc(p.effectiveGatherDeadline(), func() {
		if !p.isCurrentAgent(gen) {
			return
		}
		if candidates, ok := collector.takeOnDeadline(applog.FromContext(p.ctx), relayOnly); ok {
			publish(candidates)
		}
	})

	return gen, nil
}

func (p *Peer) newAgent(iceServers []*stun.URI, localUfrag string) (*ice.Agent, error) {
	candidateTypes := []ice.CandidateType{
		ice.CandidateTypeHost,
		ice.CandidateTypeServerReflexive,
		ice.CandidateTypeRelay,
	}
	if p.forceTurnRelay {
		candidateTypes = []ice.CandidateType{ice.CandidateTypeRelay}
	}

	disconnectedTimeout := peerDisconnectedTimeout
	failedTimeout := peerFailedTimeout
	keepAliveInterval := peerKeepAliveInterval

	var ipFilter func(net.IP) bool
	includeLoopback := false
	if len(p.hostNetworks) > 0 {
		ipFilter = func(ip net.IP) bool {
			for _, network := range p.hostNetworks {
				if network.Contains(ip) {
					return true
				}
			}
			return false
		}
		for _, network := range p.hostNetworks {
			if network.IP.IsLoopback() {
				includeLoopback = true
			}
		}
	}

	return ice.NewAgent(&ice.AgentConfig{
		IPFilter:            ipFilter,
		IncludeLoopback:     includeLoopback,
		LocalUfrag:          localUfrag,
		Urls:                iceServers,
		NetworkTypes:        []ice.NetworkType{ice.NetworkTypeUDP4, ice.NetworkTypeUDP6},
		CandidateTypes:      candidateTypes,
		DisconnectedTimeout: &disconnectedTimeout,
		FailedTimeout:       &failedTimeout,
		KeepaliveInterval:   &keepAliveInterval,
		LoggerFactory:       newPionLoggerFactory(applog.FromContext(p.ctx)),
		// Candidates carry plain IPs and the signalling never contains .local names, so mDNS is not
		// needed. It would only open multicast sockets, which log warnings on Windows.
		MulticastDNSMode: ice.MulticastDNSModeDisabled,
	})
}

// AddCandidates handles the credentials and candidates of the remote peer: an answer if we are the offerer,
// an offer if we are the answerer.
func (p *Peer) AddCandidates(msg *icebreaker.CandidatesMessage) error {
	if msg.Session == nil || msg.Session.Ufrag == "" || msg.Session.Pwd == "" {
		return errors.New("candidates message without ICE credentials")
	}

	role, attempt, ok := parseAttemptUfrag(msg.Session.Ufrag)
	if !ok {
		return fmt.Errorf("remote ICE ufrag %q has no attempt number, the remote adapter version is incompatible",
			msg.Session.Ufrag)
	}

	if p.offerer {
		return p.handleAnswer(msg, role, attempt)
	}
	return p.handleOffer(msg, role, attempt)
}

// handleAnswer connects the current attempt with the answer to it. Anything else is ignored: only the
// offerer starts attempts, so an unexpected answer is never a reason to restart.
func (p *Peer) handleAnswer(msg *icebreaker.CandidatesMessage, role byte, attempt uint32) error {
	logger := applog.FromContext(p.ctx)
	if role != ufragRoleAnswer {
		logger.Warn("Ignoring ICE offer, the remote player is the answerer", zap.Uint32("remoteAttempt", attempt))
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	switch {
	case p.agent == nil:
		logger.Info("Ignoring ICE answer, no attempt is running", zap.Uint32("remoteAttempt", attempt))
		return nil
	case attempt != p.attempt:
		logger.Info("Ignoring ICE answer to an earlier attempt",
			zap.Uint32("remoteAttempt", attempt), zap.Uint32("attempt", p.attempt))
		return nil
	case p.dialStarted && p.usedRemoteUfrag == msg.Session.Ufrag:
		return nil // duplicate delivery
	case p.dialStarted:
		logger.Warn("Ignoring second ICE answer to the running attempt", zap.Uint32("attempt", attempt))
		return nil
	}

	return p.startConnectLocked(msg)
}

// handleOffer answers an offer with a new agent, replacing the agent of an earlier offer. The offerer only
// sends a new offer once its previous attempt failed or stalled, so the earlier agent is of no use anymore.
func (p *Peer) handleOffer(msg *icebreaker.CandidatesMessage, role byte, attempt uint32) error {
	logger := applog.FromContext(p.ctx)
	if role != ufragRoleOffer {
		logger.Warn("Ignoring ICE answer, the remote player is the offerer", zap.Uint32("remoteAttempt", attempt))
		return nil
	}
	if p.IsDisabled() {
		return errors.New("peer is disabled")
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return errors.New("peer is closed")
	}
	if p.agent != nil && p.usedRemoteUfrag == msg.Session.Ufrag {
		return nil // duplicate delivery
	}

	logger.Info("Answering ICE offer", zap.Uint32("attempt", attempt))
	if _, err := p.startAttemptLocked(p.iceServers, ufragRoleAnswer, attempt); err != nil {
		return err
	}
	// The answerer accepts right away: the offerer starts its checks once our answer has arrived.
	return p.startConnectLocked(msg)
}

func (p *Peer) startConnectLocked(msg *icebreaker.CandidatesMessage) error {
	agent := p.agent
	gen := p.agentGen

	for _, raw := range msg.Candidates {
		candidate, err := ice.UnmarshalCandidate(raw)
		if err != nil {
			applog.FromContext(p.ctx).Warn("Ignoring invalid remote candidate",
				zap.String("candidate", raw), zap.Error(err))
			continue
		}
		if err := agent.AddRemoteCandidate(candidate); err != nil {
			applog.FromContext(p.ctx).Warn("Cannot add remote candidate",
				zap.String("candidate", raw), zap.Error(err))
		}
	}

	p.dialStarted = true
	p.usedRemoteUfrag = msg.Session.Ufrag

	go p.connect(agent, gen, msg.Session.Ufrag, msg.Session.Pwd)
	return nil
}

// connect blocks until the agent has a working candidate pair, then starts forwarding game data.
func (p *Peer) connect(agent *ice.Agent, gen uint64, remoteUfrag, remotePwd string) {
	ctx, cancel := context.WithTimeout(p.ctx, connectTimeout)
	defer cancel()

	var (
		conn *ice.Conn
		err  error
	)
	// The offerer is the controlling agent.
	if p.offerer {
		conn, err = agent.Dial(ctx, remoteUfrag, remotePwd)
	} else {
		conn, err = agent.Accept(ctx, remoteUfrag, remotePwd)
	}

	p.mu.Lock()
	if p.agentGen != gen || p.agent != agent {
		p.mu.Unlock() // superseded or closed while connecting
		return
	}
	if err != nil {
		// Dial/Accept only stop waiting: the agent would keep running its connectivity checks and could still
		// connect. The remote would then forward game data to us while nothing here forwards it to the game,
		// and as the remote sees a working connection nobody would start a new attempt. Close the agent.
		p.closeAgentLocked()
		p.mu.Unlock()
		applog.FromContext(p.ctx).Warn("ICE connect failed", zap.Error(err))
		if p.onStateChanged != nil {
			p.onStateChanged(p, ice.ConnectionStateFailed)
		}
		return
	}

	connCtx, connCancel := context.WithCancel(p.ctx)
	p.connCancel = connCancel
	p.mu.Unlock()

	// What the game sent while there was no connection, and what is left over from an earlier one, is stale by
	// now (up to the queue's length of game time, FINDINGS F6). Start the new connection with fresh data.
	if dropped := drainQueue(p.gameToIceChannel) + drainQueue(p.iceToGameChannel); dropped > 0 {
		applog.FromContext(p.ctx).Info("Dropped game packets queued before the connection",
			zap.Int("packets", dropped))
	}

	applog.FromContext(p.ctx).Info("ICE connection established, forwarding game data")

	go p.forwardIceToGame(connCtx, conn)
	go p.forwardGameToIce(connCtx, conn)
}

func (p *Peer) forwardIceToGame(ctx context.Context, conn *ice.Conn) {
	buffer := make([]byte, gameReadBufferSize)
	for {
		n, err := conn.Read(buffer)
		if err != nil {
			if ctx.Err() == nil {
				applog.FromContext(p.ctx).Debug("ICE connection read ended", zap.Error(err))
			}
			return
		}

		b := append([]byte(nil), buffer[:n]...)
		select {
		case p.iceToGameChannel <- b:
		case <-ctx.Done():
			return
		default:
			applog.FromContext(p.ctx).Warn("Dropping received game packet, data to game queue full",
				applog.Lifecycle(applog.LifecycleGamePacketDropped))
		}
	}
}

func (p *Peer) forwardGameToIce(ctx context.Context, conn *ice.Conn) {
	for {
		select {
		case msg, ok := <-p.gameToIceChannel:
			if !ok {
				return
			}
			if _, err := conn.Write(msg); err != nil {
				applog.FromContext(p.ctx).Debug("Could not send data to ICE connection", zap.Error(err))
			}
		case <-ctx.Done():
			return
		}
	}
}

func (p *Peer) effectiveGatherDeadline() time.Duration {
	if p.gatherDeadline > 0 {
		return p.gatherDeadline
	}
	return gatherDeadline
}

// endAttemptOf closes the agent of generation gen, if it is still the current one, and reports it closed, so the
// offerer schedules a new attempt. The check and the close share one critical section, so an attempt started
// meanwhile is never closed instead.
func (p *Peer) endAttemptOf(gen uint64) {
	p.mu.Lock()
	running := p.agentGen == gen && p.agent != nil && !p.closed
	if running {
		p.closeAgentLocked()
	}
	p.mu.Unlock()
	if running && p.onStateChanged != nil {
		p.onStateChanged(p, ice.ConnectionStateClosed)
	}
}

// drainQueue empties a packet queue without blocking and returns how many packets it removed.
func drainQueue(queue chan []byte) int {
	dropped := 0
	for {
		select {
		case _, ok := <-queue:
			if !ok {
				return dropped // closed by Peer.Close meanwhile
			}
			dropped++
		default:
			return dropped
		}
	}
}

// AwaitingAnswer reports whether this is the offerer and its current attempt still waits for the answer.
func (p *Peer) AwaitingAnswer() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.offerer && p.agent != nil && !p.dialStarted && !p.closed
}

// AwaitingAnswerSince reports whether the offerer's current attempt, started before t, still waits for the answer:
// its offer may have gone out while the remote (or we) did not listen. An attempt started after t needs no repeat.
func (p *Peer) AwaitingAnswerSince(t time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.awaitingAnswerSinceLocked(t)
}

func (p *Peer) awaitingAnswerSinceLocked(t time.Time) bool {
	return p.offerer && p.agent != nil && !p.dialStarted && !p.closed && p.attemptStarted.Before(t)
}

func (p *Peer) isCurrentAgent(gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.agentGen == gen && p.agent != nil && !p.closed
}

// endStalledAttempt ends the offerer's attempt of agent generation gen if no answer arrived for it. The agent
// is closed in the same critical section as the check, so AddCandidates cannot start dialing it in between;
// an answer arriving afterwards belongs to an ended attempt and is ignored.
func (p *Peer) endStalledAttempt(gen uint64) {
	p.mu.Lock()
	stalled := p.agentGen == gen && p.agent != nil && !p.dialStarted
	if stalled {
		p.closeAgentLocked()
	}
	p.mu.Unlock()

	if !stalled {
		return
	}
	applog.FromContext(p.ctx).Warn("No remote candidates received in time, restarting ICE attempt",
		applog.Lifecycle(applog.LifecycleAttemptStalled))
	if p.onStateChanged != nil {
		p.onStateChanged(p, ice.ConnectionStateClosed)
	}
}

func (p *Peer) handleStateChange(gen uint64, state ice.ConnectionState) {
	p.mu.Lock()
	if p.agentGen != gen || p.agent == nil {
		p.mu.Unlock() // event of an agent that has been replaced already
		return
	}
	p.state = state
	p.mu.Unlock()

	if p.onStateChanged != nil {
		p.onStateChanged(p, state)
	}
}

// SelectedPair returns the local and remote candidate of the connected pair.
func (p *Peer) SelectedPair() (local, remote ice.Candidate, ok bool) {
	p.mu.Lock()
	agent := p.agent
	p.mu.Unlock()
	if agent == nil {
		return nil, nil, false
	}

	pair, err := agent.GetSelectedCandidatePair()
	if err != nil || pair == nil {
		return nil, nil, false
	}
	return pair.Local, pair.Remote, true
}

func (p *Peer) IsActive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.agent != nil && (p.state == ice.ConnectionStateConnected || p.state == ice.ConnectionStateCompleted)
}

// IsConnecting is true while an attempt is running that has not failed or been closed yet.
func (p *Peer) IsConnecting() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.agent != nil && (p.state == ice.ConnectionStateNew || p.state == ice.ConnectionStateChecking)
}

func (p *Peer) closeAgentLocked() {
	if p.connCancel != nil {
		p.connCancel()
		p.connCancel = nil
	}
	if p.agent != nil {
		agent := p.agent
		p.agent = nil
		p.agentGen++ // silences the handlers of the old agent
		p.state = ice.ConnectionStateClosed
		// Closing can block on network teardown, do not hold up the caller.
		go func() {
			if err := agent.Close(); err != nil {
				applog.FromContext(p.ctx).Debug("Error closing ICE agent", zap.Error(err))
			}
		}()
	}
}

func (p *Peer) Close() error {
	p.Disable()

	p.gameDataProxy.Close()

	p.mu.Lock()
	p.closed = true
	p.closeAgentLocked()
	p.mu.Unlock()
	return nil
}
