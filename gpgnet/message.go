package gpgnet

import (
	"faf-pioneer/applog"
	"fmt"
	"go.uber.org/zap"
)

type MessageCommand = string

const (
	MessageCommandCreateLobby        MessageCommand = "CreateLobby"
	MessageCommandHostGame           MessageCommand = "HostGame"
	MessageCommandJoinGame           MessageCommand = "JoinGame"
	MessageCommandConnectToPeer      MessageCommand = "ConnectToPeer"
	MessageCommandDisconnectFromPeer MessageCommand = "DisconnectFromPeer"
	MessageCommandGameState          MessageCommand = "GameState"
	MessageCommandGameEnded          MessageCommand = "GameEnded"
	MessageCommandGameFull           MessageCommand = "GameFull"
	MessageCommandGameOption         MessageCommand = "GameOption"
	MessageCommandChat               MessageCommand = "Chat"
	MessageCommandJsonStats          MessageCommand = "JsonStats"
	MessageCommandGameResult         MessageCommand = "GameResult"
)

type Message interface {
	GetCommand() MessageCommand
	GetArgs() []interface{}
	Build(args []interface{}) (Message, error)
}

type BaseMessage struct {
	Command     MessageCommand
	Args        []interface{}
	SentHandler *func()
}

func (m *BaseMessage) GetCommand() MessageCommand {
	return m.Command
}

func (m *BaseMessage) GetArgs() []interface{} {
	return m.Args
}

func (m *BaseMessage) SetSentHandler(fn func()) {
	m.SentHandler = &fn
}

func (m *BaseMessage) CallSentHandler() {
	if m.SentHandler != nil {
		(*m.SentHandler)()
	}
}

func (m *BaseMessage) Build(_ []interface{}) (Message, error) {
	return m, fmt.Errorf("should not be called for base message")
}

// messageConstructors create an empty message per command; TryParse builds each parsed message into a new one.
// The registry used to hold method values like new(JoinGameMessage).Build, bound to a single instance per command:
// every parsed message of a command was then the same value, and a message still waiting in a channel was
// overwritten by the next one of its kind (e.g. the GameResult of each army at the end of a match).
var messageConstructors = map[MessageCommand]func() Message{
	MessageCommandCreateLobby:        func() Message { return new(CreateLobbyMessage) },
	MessageCommandHostGame:           func() Message { return new(HostGameMessage) },
	MessageCommandJoinGame:           func() Message { return new(JoinGameMessage) },
	MessageCommandConnectToPeer:      func() Message { return new(ConnectToPeerMessage) },
	MessageCommandDisconnectFromPeer: func() Message { return new(DisconnectFromPeerMessage) },
	MessageCommandGameState:          func() Message { return new(GameStateMessage) },
	MessageCommandGameEnded:          func() Message { return new(GameEndedMessage) },
	MessageCommandGameFull:           func() Message { return new(GameFullMessage) },
	MessageCommandGameOption:         func() Message { return new(GameOptionMessage) },
	MessageCommandChat:               func() Message { return new(ChatMessage) },
	MessageCommandJsonStats:          func() Message { return new(JsonStatsMessage) },
	MessageCommandGameResult:         func() Message { return new(GameResultMessage) },
}

func (m *BaseMessage) TryParse() (Message, error) {
	newMessage, exists := messageConstructors[m.Command]
	if !exists {
		return m, nil
	}

	msg, err := newMessage().Build(m.Args)
	if err != nil {
		applog.Error("Failed to build GPG-Net message",
			zap.String("command", m.Command),
			zap.Error(err),
		)
	}
	return msg, err
}
