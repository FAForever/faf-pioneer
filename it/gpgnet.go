//go:build integration

package it

import (
	"bufio"
	"faf-pioneer/faf"
	"faf-pioneer/gpgnet"
	"net"
	"sync"
)

// gpgConn is one GPGNet connection, as the game and the FAF client speak it.
type gpgConn struct {
	conn   net.Conn
	reader *faf.StreamReader
	buf    *bufio.Writer
	writer *faf.StreamWriter
	mu     sync.Mutex
}

func newGpgConn(conn net.Conn) *gpgConn {
	buf := bufio.NewWriter(conn)
	return &gpgConn{
		conn:   conn,
		reader: faf.NewFaStreamReader(bufio.NewReader(conn)),
		buf:    buf,
		writer: faf.NewFaStreamWriter(buf),
	}
}

func (c *gpgConn) Send(msg gpgnet.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.writer.WriteMessage(msg); err != nil {
		return err
	}
	return c.buf.Flush()
}

// Read returns the next message, parsed into its typed form where the gpgnet package knows the command.
func (c *gpgConn) Read() (gpgnet.Message, error) {
	command, err := c.reader.ReadString()
	if err != nil {
		return nil, err
	}
	args, err := c.reader.ReadChunks()
	if err != nil {
		return nil, err
	}
	base := &gpgnet.BaseMessage{Command: command, Args: args}
	newMessage, known := freshMessages[command]
	if !known {
		return base, nil
	}
	parsed, err := newMessage().Build(args)
	if err != nil {
		return base, nil
	}
	return parsed, nil
}

// freshMessages builds every parsed message into a new value. gpgnet.BaseMessage.TryParse is not used: its
// registry builds every message of a command into one shared instance (FINDINGS-integration-tests.md, F4), and
// the tests parse the messages of several games and clients at once.
var freshMessages = map[string]func() gpgnet.Message{
	gpgnet.MessageCommandCreateLobby:        func() gpgnet.Message { return new(gpgnet.CreateLobbyMessage) },
	gpgnet.MessageCommandHostGame:           func() gpgnet.Message { return new(gpgnet.HostGameMessage) },
	gpgnet.MessageCommandJoinGame:           func() gpgnet.Message { return new(gpgnet.JoinGameMessage) },
	gpgnet.MessageCommandConnectToPeer:      func() gpgnet.Message { return new(gpgnet.ConnectToPeerMessage) },
	gpgnet.MessageCommandDisconnectFromPeer: func() gpgnet.Message { return new(gpgnet.DisconnectFromPeerMessage) },
	gpgnet.MessageCommandGameState:          func() gpgnet.Message { return new(gpgnet.GameStateMessage) },
	gpgnet.MessageCommandGameResult:         func() gpgnet.Message { return new(gpgnet.GameResultMessage) },
	gpgnet.MessageCommandGameOption:         func() gpgnet.Message { return new(gpgnet.GameOptionMessage) },
}

func (c *gpgConn) Close() error {
	return c.conn.Close()
}
