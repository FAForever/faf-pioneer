package applog

import "go.uber.org/zap"

// Lifecycle marks a log line as one of the documented adapter lifecycle events (docs/observability.md).
// Tests and log analysis match on this field, never on the message text, so messages may be reworded freely;
// renaming or removing a lifecycle value is a breaking change of that contract.
func Lifecycle(name string) zap.Field {
	return zap.String("lifecycle", name)
}

// Lifecycle event names. Keep docs/observability.md in sync.
const (
	LifecycleClientConnected     = "client.connected"
	LifecycleGameConnected       = "game.connected"
	LifecycleGameDisconnected    = "game.disconnected"
	LifecycleGameState           = "game.state"
	LifecycleSignallingListening = "signalling.listening"
	LifecycleSignallingOpen      = "signalling.open"
	LifecycleSignallingClosed    = "signalling.closed"
	LifecyclePeerCreated         = "peer.created"
	LifecyclePeerRemoved         = "peer.removed"
	LifecycleAttemptGathering    = "attempt.gathering"
	LifecycleCandidatesSent      = "attempt.candidates_sent"
	LifecycleAttemptStalled      = "attempt.stalled"
	LifecyclePeerState           = "peer.state"
	LifecyclePeerSelectedPair    = "peer.selected_pair"
	LifecycleGamePacketDropped   = "gamedata.dropped"
)
