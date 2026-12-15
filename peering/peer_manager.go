package peering

import (
	"context"
	"errors"
	"faf-pioneer/applog"
	"faf-pioneer/gpgnet"
	"faf-pioneer/icebreaker"
	"faf-pioneer/launcher"
	"faf-pioneer/util"
	"github.com/pion/ice/v4"
	"github.com/pion/stun/v3"
	"go.uber.org/zap"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// stillCurrent reports whether the ICE attempt that produced the session is still the active one; abandon ends
// that attempt, unless it was replaced or closed meanwhile.
type onPeerCandidatesGatheredCallback = func(session *icebreaker.IceSession, candidates []string,
	stillCurrent func() bool, abandon func())

const (
	maxLobbyPeers = 30
)
const (
	// peerDisconnectedTimeout is a duration without network activity before an Agent is considered disconnected.
	// Default is 5 Seconds.
	peerDisconnectedTimeout = time.Second * 10
	// peerFailedTimeout is a duration without network activity before an Agent is considered
	// failed after disconnected.
	// Default is 25 Seconds. With 30 s a link that cannot recover (the public address changed) froze the game for
	// ~42 s before a new attempt started (FINDINGS F9); outages of up to ~20 s still recover on the old pair.
	peerFailedTimeout = time.Second * 10
	// peerKeepAliveInterval is an interval how often the ICE Agent sends extra traffic if there is no activity,
	// if media is flowing no traffic will be sent.
	peerKeepAliveInterval = time.Second * 5
	// peerReconnectionInterval is an interval how often we will be trying to reconnect after failed reconnection
	// attempt when Peer goes to Failed/Closed state.
	peerReconnectionInterval = time.Second * 10
)

type PeerHandler interface {
	AddPeerIfMissing(playerId uint) PeerMeta
	RemovePeer(playerId uint)
	GetPeerById(playerId uint) (*Peer, bool)
}

type PeerManager struct {
	ctx         context.Context
	localUserId uint
	gameId      uint64
	peersMu     sync.Mutex
	peers       map[uint]*Peer
	// removals counts per remote player id how often its peer was removed (guarded by peersMu). A delayed
	// subscription handler creates the peer only if it was not removed since the subscription was announced.
	removals         map[uint]uint64
	icebreakerClient *icebreaker.Client
	// sendEvent posts an event to ICE-Breaker (icebreakerClient.SendEvent, replaceable in tests).
	sendEvent func(icebreaker.EventMessage) error
	// candidateSendLocks holds one *sync.Mutex per remote player id. It outlives the Peer, so sends stay
	// ordered when a peer is removed and created again, and the closing event can wait for them.
	candidateSendLocks sync.Map
	// attemptCounters holds one *atomic.Uint32 per remote player id, numbering our ICE offers to that player.
	// Like the send locks it outlives the Peer, so attempt numbers never repeat within one game.
	attemptCounters      sync.Map
	icebreakerEvents     <-chan icebreaker.EventMessage
	turnServer           []*stun.URI
	gameUdpPort          uint
	releaseGameUdpPort   func()
	forceTurnRelay       bool
	hostNetworks         []*net.IPNet
	reconnectionRequests chan uint
	gpgNetToGameChannel  chan<- gpgnet.Message
}

func NewPeerManager(
	ctx context.Context,
	icebreakerClient *icebreaker.Client,
	launcherInfo *launcher.Info,
	sessionInfo *icebreaker.SessionGameResponse,
	gameUdpPort uint,
	turnServer []*stun.URI,
	icebreakerEvents <-chan icebreaker.EventMessage,
	gpgNetToGameChannel chan<- gpgnet.Message,
) *PeerManager {
	peerManager := PeerManager{
		ctx:                  ctx,
		localUserId:          launcherInfo.UserId,
		gameId:               launcherInfo.GameId,
		peers:                make(map[uint]*Peer),
		icebreakerClient:     icebreakerClient,
		icebreakerEvents:     icebreakerEvents,
		turnServer:           turnServer,
		gameUdpPort:          gameUdpPort,
		forceTurnRelay:       launcherInfo.ForceTurnRelay || sessionInfo.ForceRelay,
		hostNetworks:         launcherInfo.HostCandidateNetworks,
		reconnectionRequests: make(chan uint, maxLobbyPeers),
		gpgNetToGameChannel:  gpgNetToGameChannel,
	}

	// Note:
	// Setting maxLobbyPeers for `reconnectionRequests` initial capacity does not bound its size:
	// maps grow to accommodate the number of items stored in them.

	peerManager.sendEvent = icebreakerClient.SendEvent

	return &peerManager
}

func (p *PeerManager) IsTurnRelayForced() bool {
	return p.forceTurnRelay
}

// SetGameUdpPortRelease sets what frees the game's UDP port for the game to bind (see HandGameUdpPortToGame).
func (p *PeerManager) SetGameUdpPortRelease(release func()) {
	p.releaseGameUdpPort = release
}

// HandGameUdpPortToGame frees the reserved game UDP port and returns it, right before it is sent to the game.
func (p *PeerManager) HandGameUdpPortToGame() uint {
	if p.releaseGameUdpPort != nil {
		p.releaseGameUdpPort()
	}
	return p.gameUdpPort
}

func (p *PeerManager) GetGameUdpPort() uint {
	return p.gameUdpPort
}

func (p *PeerManager) Start() {
	go p.runReconnectionManagement()

	for {
		select {
		case msg, ok := <-p.icebreakerEvents:
			if !ok {
				return
			}

			p.handleIceBreakerEvent(msg)
		case <-p.ctx.Done():
			applog.Debug("Peer manager exited, context canceled")
			return
		}
	}
}

func (p *PeerManager) runReconnectionManagement() {
	for {
		select {
		case peerId := <-p.reconnectionRequests:
			p.handleReconnection(peerId)
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *PeerManager) handleReconnection(playerId uint) {
	applog.Debug("Handling reconnection for peer", zap.Uint("playerId", playerId))

	p.peersMu.Lock()
	peer, ok := p.peers[playerId]
	if !ok || peer.IsDisabled() {
		p.peersMu.Unlock()
		return
	}
	p.peersMu.Unlock()

	// The request is consumed. Clear the flag so a failure of this attempt can schedule the next one.
	peer.reconnectMu.Lock()
	peer.reconnectionScheduled = false
	peer.reconnectMu.Unlock()

	if peer.IsActive() || peer.IsConnecting() {
		applog.Info("Peer already active/connecting, skipping reconnection", zap.Uint("peer", playerId))
		return
	}

	applog.Info("Connecting to peer", zap.Uint("playerId", playerId))

	if err := peer.ConnectOnce(p.turnServer); err != nil {
		applog.Error("Peer connection failed", zap.Uint("peer", playerId), zap.Error(err))

		// Retry after `peerReconnectionInterval`.
		select {
		case <-p.ctx.Done():
		case <-time.After(peerReconnectionInterval):
			peer.reconnectMu.Lock()
			peer.reconnectionScheduled = false
			peer.reconnectMu.Unlock()
			p.scheduleReconnection(playerId)
		}
		return
	}

	applog.Info("Peer connected successfully", zap.Uint("peer", playerId))
}

// scheduleReconnection queues a new ICE attempt. Only the offerer starts attempts: the answerer answers the
// offerer's next offer instead.
func (p *PeerManager) scheduleReconnection(playerId uint) {
	p.peersMu.Lock()
	peer, ok := p.peers[playerId]
	p.peersMu.Unlock()
	if !ok || peer.IsDisabled() || !peer.IsOfferer() {
		return
	}

	peer.reconnectMu.Lock()
	if peer.reconnectionScheduled || peer.IsConnecting() {
		peer.reconnectMu.Unlock()
		return
	}
	peer.reconnectionScheduled = true
	peer.reconnectMu.Unlock()

	select {
	case p.reconnectionRequests <- playerId:
		applog.Debug("Reconnect scheduled", zap.Uint("peer", playerId))
	default:
		peer.reconnectMu.Lock()
		peer.reconnectionScheduled = false
		peer.reconnectMu.Unlock()
		applog.Warn("Reconnect queue overflow", zap.Uint("peer", playerId))
	}
}

func (p *PeerManager) handleIceBreakerEvent(msg icebreaker.EventMessage) {
	switch event := msg.(type) {
	case *icebreaker.ConnectedMessage:
		applog.Info("Connecting to peer", zap.Any("event", event))
		p.onRemoteSubscribed(event.SenderID)
	case *icebreaker.CandidatesMessage:
		applog.Info("Received CandidatesMessage", zap.Any("event", event))

		peer, ok := p.GetPeerById(event.SenderID)
		if !ok {
			peer = p.addPeerIfMissing(event.SenderID)
			if peer == nil {
				applog.Error("Peer still nil after adding it as missing one")
				return
			}
		}

		if err := peer.AddCandidates(event); err != nil {
			applog.FromContext(peer.ctx).Error(
				"Could not use candidates of remote peer",
				zap.Error(err),
			)
		}
	case *icebreaker.PeerClosingMessage:
		applog.Info("Peer connection closed", zap.Any("event", event))

		p.RemovePeer(event.SenderID)

		applog.Info("Sending peer disconnected message to game from icebreaker peer closing message")
		p.gpgNetToGameChannel <- gpgnet.NewDisconnectFromPeerMessage(int32(event.SenderID))
	default:
		applog.Info("Received unknown event type", zap.Any("event", event))
	}
}

// remoteSubscribeSettle is how long to wait after the icebreaker announced that a player (re)subscribed to its
// events before offering to that player. The icebreaker announces the subscription before it is attached, and
// does not replay events: an offer sent right away can be lost (FINDINGS F1).
var remoteSubscribeSettle = time.Second

// onRemoteSubscribed handles a player's (re)subscription to the icebreaker events: a new player gets a peer (the
// offerer then offers), and an offer still waiting for that player's answer is repeated, since the player was not
// listening when it was sent (its event stream reconnected, or its adapter restarted).
func (p *PeerManager) onRemoteSubscribed(playerId uint) {
	announced := time.Now()
	removals := p.removalCount(playerId)
	time.AfterFunc(remoteSubscribeSettle, func() {
		if p.ctx.Err() != nil {
			return
		}
		// The player can have left during the settle time (PeerClosing): do not create its peer again then.
		// A later subscription counts the removals anew and still creates it.
		notRemovedSince := func() bool { return p.removals[playerId] == removals }
		peer, exists := p.GetPeerById(playerId)
		if !exists {
			p.addPeer(playerId, notRemovedSince)
			return
		}
		// Only an offer sent before the subscription was announced can have been missed; repeating a newer one
		// would replace an attempt that is about to be answered.
		repeated, err := peer.RepeatOfferIfAwaitingAnswerSince(announced, p.turnServer)
		if repeated {
			applog.FromContext(peer.ctx).Info("Player resubscribed while our offer waited for an answer, offered again")
		}
		if err != nil {
			applog.FromContext(peer.ctx).Warn("Offering again failed", zap.Error(err))
			p.scheduleReconnection(playerId)
		}
		if repeated || err != nil {
			return
		}
		p.addPeer(playerId, notRemovedSince)
	})
}

// removalCount returns how often the peer of playerId was removed so far.
func (p *PeerManager) removalCount(playerId uint) uint64 {
	p.peersMu.Lock()
	defer p.peersMu.Unlock()
	return p.removals[playerId]
}

// OnOwnStreamReopened handles our own icebreaker event stream opening again: answers sent to us while it was down
// are lost, so every offer still waiting for an answer is repeated (after the same settle time, as the other
// players learn about our subscription the same way).
func (p *PeerManager) OnOwnStreamReopened() {
	reopened := time.Now()
	time.AfterFunc(remoteSubscribeSettle, func() {
		for _, id := range p.GetAllPeerIds() {
			peer, ok := p.GetPeerById(id)
			if !ok {
				continue
			}
			repeated, err := peer.RepeatOfferIfAwaitingAnswerSince(reopened, p.turnServer)
			if repeated {
				applog.FromContext(peer.ctx).Info("Our event stream reopened while our offer waited for an answer, offered again")
			}
			if err != nil {
				p.scheduleReconnection(id)
			}
		}
	})
}

func (p *PeerManager) AddPeerIfMissing(playerId uint) PeerMeta {
	return p.addPeerIfMissing(playerId)
}

func (p *PeerManager) RemovePeer(playerId uint) {
	p.removePeer(playerId)
}

func (p *PeerManager) GetPeerById(playerId uint) (*Peer, bool) {
	p.peersMu.Lock()
	defer p.peersMu.Unlock()
	peer, ok := p.peers[playerId]
	return peer, ok
}

func (p *PeerManager) GetAllPeerIds() []uint {
	p.peersMu.Lock()
	defer p.peersMu.Unlock()
	ids := make([]uint, 0, len(p.peers))
	for id := range p.peers {
		ids = append(ids, id)
	}
	return ids
}

func (p *PeerManager) removePeer(playerId uint) {
	// Called from the GPGNet and the icebreaker event goroutines; closing happens outside the lock, as the
	// peer's callbacks may take it.
	p.peersMu.Lock()
	peer := p.peers[playerId]
	delete(p.peers, playerId)
	if p.removals == nil {
		p.removals = make(map[uint]uint64)
	}
	p.removals[playerId]++
	p.peersMu.Unlock()
	if peer != nil {
		_ = peer.Close()
		applog.Info("Peer removed",
			applog.Lifecycle(applog.LifecyclePeerRemoved),
			zap.Uint("remotePlayerId", playerId),
		)
	}
}

func (p *PeerManager) addPeerIfMissing(playerId uint) *Peer {
	return p.addPeer(playerId, nil)
}

// addPeer is addPeerIfMissing, but creates a missing peer only if allowed (nil: always), which is checked while
// holding peersMu, so no removal can come in between.
func (p *PeerManager) addPeer(playerId uint, allowed func() bool) *Peer {
	p.peersMu.Lock()
	// If peer exists, schedule reconnection if needed and return peer pointer instantly.
	if peer, ok := p.peers[playerId]; ok {
		p.peersMu.Unlock()
		if !peer.IsActive() && !peer.IsDisabled() {
			applog.Info("Peer exists but is inactive, scheduling reconnection",
				zap.Uint("playerId", playerId),
			)
			p.scheduleReconnection(playerId)
		}

		applog.Info("Peer already exists and is active", zap.Uint("playerId", playerId))
		return peer
	}

	if allowed != nil && !allowed() {
		p.peersMu.Unlock()
		applog.Info("Not creating peer, it was removed meanwhile", zap.Uint("playerId", playerId))
		return nil
	}

	// The smaller user id is always the offerer.
	isOfferer := p.localUserId < playerId
	peerUdpPort, err := util.GetFreeUdpPort()
	if err != nil {
		p.peersMu.Unlock()
		applog.Error("Failed to get UDP port for new peer", zap.Uint("playerId", playerId), zap.Error(err))
		return nil
	}

	applog.Info("Creating new peer",
		applog.Lifecycle(applog.LifecyclePeerCreated),
		zap.Uint("remotePlayerId", playerId),
		zap.Bool("localOfferer", isOfferer),
	)
	newPeer, err := CreatePeer(
		p.ctx,
		isOfferer,
		playerId,
		p,
		peerUdpPort,
		p.gameUdpPort,
	)
	if err != nil {
		p.peersMu.Unlock()
		applog.FromContext(p.ctx).Error("Failed to create peer", zap.Error(err))
		return nil
	}

	newPeer.onStateChanged = p.onPeerStateChanged
	p.peers[playerId] = newPeer
	p.peersMu.Unlock()

	// The offerer sends its offer right away, the answerer waits for it.
	if isOfferer {
		go p.reconnectPeer(playerId)
	}

	applog.Debug("Peer successfully created", zap.Uint("playerId", playerId))
	return newPeer
}

func (p *PeerManager) reconnectPeer(playerId uint) {
	peer, ok := p.GetPeerById(playerId)
	if !ok || peer.IsDisabled() {
		return
	}

	applog.Info("Initial connecting to peer", zap.Uint("peer", playerId))
	if err := peer.ConnectOnce(p.turnServer); err != nil {
		applog.Error("Initial peer connection failed", zap.Uint("peer", playerId), zap.Error(err))
		// Reschedule connection attempt via queue.
		p.scheduleReconnection(playerId)
		return
	}
	applog.Info("Peer connected on initial attempt", zap.Uint("peer", playerId))
}

func (p *PeerManager) onPeerStateChanged(peer *Peer, state ice.ConnectionState) {
	applog.FromContext(peer.ctx).Info(
		"Peer connection state has changed",
		applog.Lifecycle(applog.LifecyclePeerState),
		zap.String("state", state.String()),
	)

	switch state {
	case ice.ConnectionStateFailed, ice.ConnectionStateClosed:
		if !peer.IsOfferer() {
			applog.FromContext(peer.ctx).Info("Peer connection failed or closed, waiting for the next offer")
			return
		}
		applog.FromContext(peer.ctx).Info(
			"Peer connection failed or closed, scheduling immediate reconnection")

		// A failed relay-only attempt is retried relay-only: falling back to host or server reflexive
		// candidates would reveal the addresses that force relay is meant to keep private.
		p.scheduleReconnection(peer.PeerId())
	case ice.ConnectionStateDisconnected:
		// The ICE agent noticed that no traffic arrives anymore. This can be transient on a flaky network,
		// so we wait for either recovery or the failed state (after peerFailedTimeout) to reconnect.
		applog.FromContext(peer.ctx).Info("Peer disconnected, waiting to see if it recovers")
	case ice.ConnectionStateConnected, ice.ConnectionStateCompleted:
		peer.reconnectMu.Lock()
		peer.reconnectionScheduled = false
		peer.reconnectMu.Unlock()

		local, remote, ok := peer.SelectedPair()
		if !ok {
			applog.FromContext(peer.ctx).Error("Could not find selected candidate pair of peer")
			return
		}

		applog.FromContext(peer.ctx).Info(
			"Selected candidate pair",
			applog.Lifecycle(applog.LifecyclePeerSelectedPair),
			zap.String("localType", local.Type().String()),
			zap.String("local", net.JoinHostPort(local.Address(), strconv.Itoa(local.Port()))),
			zap.String("remoteType", remote.Type().String()),
			zap.String("remote", net.JoinHostPort(remote.Address(), strconv.Itoa(remote.Port()))),
		)
	default:
	}
}

// errOutdatedCandidates is returned for candidates of an ICE attempt that was replaced or closed meanwhile.
var errOutdatedCandidates = errors.New("ICE attempt is no longer current")

func (p *PeerManager) onPeerCandidatesGathered(remotePeer uint) onPeerCandidatesGatheredCallback {
	// Serialises the candidate sends to one remote player. The currency check runs under the same lock as
	// the send, so a slow send of an outdated attempt cannot reach the remote after the newer attempt's send:
	// the newer send waits for it and the remote applies the newest credentials last.
	sendMu := p.candidateSendLock(remotePeer)

	return func(session *icebreaker.IceSession, candidates []string, stillCurrent func() bool, abandon func()) {
		send := func() error {
			sendMu.Lock()
			defer sendMu.Unlock()
			if !stillCurrent() {
				return errOutdatedCandidates
			}
			return p.sendEvent(icebreaker.CandidatesMessage{
				BaseEvent: icebreaker.BaseEvent{
					EventType:   icebreaker.EventKindCandidates,
					GameID:      p.gameId,
					SenderID:    p.localUserId,
					RecipientID: &remotePeer,
				},
				Session:    session,
				Candidates: candidates,
			})
		}

		err := send()
		if errors.Is(err, errOutdatedCandidates) {
			return // a newer attempt has its own credentials, never send outdated ones
		}
		if err == nil {
			applog.Info("Sent candidates",
				applog.Lifecycle(applog.LifecycleCandidatesSent),
				zap.Uint("remotePlayerId", remotePeer),
				zap.String("ufrag", session.Ufrag),
				zap.Int("candidates", len(candidates)),
			)
		}
		if err != nil {
			applog.Error("Failed to send candidates, abandoning the attempt",
				zap.Uint("remotePlayerId", remotePeer),
				zap.Error(err),
			)
			// Retrying the same candidates used to deliver offers gathered while the network was down (host
			// candidates only) once it was back; the attempt then could not connect and held the link for
			// connectTimeout (FINDINGS F8). A fresh attempt gathers again.
			go p.abandonAttempt(abandon)
		}
	}
}

func (p *PeerManager) attemptCounter(remotePeer uint) *atomic.Uint32 {
	counter, _ := p.attemptCounters.LoadOrStore(remotePeer, &atomic.Uint32{})
	return counter.(*atomic.Uint32)
}

func (p *PeerManager) candidateSendLock(remotePeer uint) *sync.Mutex {
	lock, _ := p.candidateSendLocks.LoadOrStore(remotePeer, &sync.Mutex{})
	return lock.(*sync.Mutex)
}

// awaitInFlightCandidateSends returns once no candidate send that started before is still running.
func (p *PeerManager) awaitInFlightCandidateSends() {
	p.candidateSendLocks.Range(func(_, lock any) bool {
		lock.(*sync.Mutex).Lock()
		lock.(*sync.Mutex).Unlock() //nolint:staticcheck // waiting for the holder is the point
		return true
	})
}

// candidateSendRetryDelay is how long after a failed candidate send the attempt is abandoned; the offerer then
// starts a new one (a variable for tests).
var candidateSendRetryDelay = 2 * time.Second

// abandonAttempt ends the attempt whose candidates could not be sent, after candidateSendRetryDelay, unless a
// newer attempt has started or its peer was closed meanwhile (abandon checks that atomically with the close).
// The offerer reconnects with a fresh attempt; the answerer waits for the next offer, which comes at the latest
// when the offerer's answer timeout ends its attempt.
func (p *PeerManager) abandonAttempt(abandon func()) {
	select {
	case <-time.After(candidateSendRetryDelay):
	case <-p.ctx.Done():
		return
	}
	abandon()
}

func (p *PeerManager) HandleGameDisconnected() {
	p.peersMu.Lock()
	peers := make([]*Peer, 0, len(p.peers))
	for _, peer := range p.peers {
		peers = append(peers, peer)
	}
	p.peersMu.Unlock()

	for _, peer := range peers {
		_ = peer.Close()
	}

	// The closed peers are no longer current, so later candidate sends stop at their currency check. A send
	// still in flight must reach the remotes before the closing event: arriving after it, it would make them
	// create this peer again.
	p.awaitInFlightCandidateSends()

	err := p.sendEvent(
		icebreaker.PeerClosingMessage{
			BaseEvent: icebreaker.BaseEvent{
				EventType: icebreaker.EventKindPeerClosing,
				GameID:    p.gameId,
				SenderID:  p.localUserId,
			},
		},
	)
	if err != nil {
		applog.Error("Failed to send closing event to icebreaker", zap.Error(err))
	}
}

func (p *PeerManager) HandleGameEnded() {
	for _, peer := range p.peers {
		peer.Disable()
	}
}
