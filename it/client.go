//go:build integration

package it

import (
	"faf-pioneer/gpgnet"
	"fmt"
	"net"
	"sync"
	"time"
)

// ClientStandIn plays the FAF client and, behind it, the lobby server, on the GPGNet connection the adapter opens
// to --gpgnet-client-port. Everything the game says reaches it through the adapter; everything the lobby server
// tells the game goes out through it.
//
// Like the lobby server, it answers the game's "GameState Idle" with CreateLobby. Hosting, joining and connecting
// peers are driven by Lobby.
type ClientStandIn struct {
	Port int

	playerID uint
	login    string
	listener net.Listener

	mu       sync.Mutex
	conn     *gpgConn
	received []gpgnet.Message
	changed  chan struct{}
	lost     bool
}

// It listens on the loopback of host, where the adapter connects to it.
func StartClientStandIn(host Host, playerID uint, login string) (*ClientStandIn, error) {
	listener, err := host.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	c := &ClientStandIn{
		Port:     listener.Addr().(*net.TCPAddr).Port,
		playerID: playerID,
		login:    login,
		listener: listener,
		changed:  make(chan struct{}),
	}
	go c.accept()
	return c, nil
}

func (c *ClientStandIn) notifyLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *ClientStandIn) accept() {
	for {
		raw, err := c.listener.Accept()
		if err != nil {
			return
		}
		conn := newGpgConn(raw)
		c.mu.Lock()
		if c.conn != nil {
			_ = c.conn.Close()
		}
		c.conn = conn
		c.lost = false
		c.notifyLocked()
		c.mu.Unlock()
		go c.read(conn)
	}
}

func (c *ClientStandIn) read(conn *gpgConn) {
	for {
		msg, err := conn.Read()
		if err != nil {
			c.mu.Lock()
			if c.conn == conn {
				c.lost = true
				c.notifyLocked()
			}
			c.mu.Unlock()
			return
		}
		c.mu.Lock()
		c.received = append(c.received, msg)
		c.notifyLocked()
		c.mu.Unlock()

		if state, ok := msg.(*gpgnet.GameStateMessage); ok && state.State == "Idle" {
			// The lobby server's answer. Port 6112 is FA's default; the adapter swaps in its own.
			_ = c.Send(gpgnet.NewCreateLobbyMessage(0, 6112, c.login, int32(c.playerID)))
		}
	}
}

// Send sends a message to the game, through the adapter.
func (c *ClientStandIn) Send(msg gpgnet.Message) error {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("the adapter of player %d is not connected to its client", c.playerID)
	}
	return conn.Send(msg)
}

// WaitConnected waits until the adapter has connected.
func (c *ClientStandIn) WaitConnected(timeout time.Duration) error {
	if c.waitFor(timeout, func() bool { return c.conn != nil && !c.lost }) {
		return nil
	}
	return fmt.Errorf("the adapter of player %d did not connect to its client within %s", c.playerID, timeout)
}

// WaitGameState waits until the game has reported the state (as forwarded by the adapter).
func (c *ClientStandIn) WaitGameState(state string, timeout time.Duration) error {
	if c.waitFor(timeout, func() bool {
		for _, m := range c.received {
			if s, ok := m.(*gpgnet.GameStateMessage); ok && s.State == state {
				return true
			}
		}
		return false
	}) {
		return nil
	}
	return fmt.Errorf("the client of player %d did not see GameState %s within %s", c.playerID, state, timeout)
}

// Messages returns what the client received from the game (through the adapter) so far.
func (c *ClientStandIn) Messages() []gpgnet.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]gpgnet.Message(nil), c.received...)
}

func (c *ClientStandIn) Lost() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lost
}

// Disconnect closes the connection to the adapter, as a crashing FAF client would.
func (c *ClientStandIn) Disconnect() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

func (c *ClientStandIn) waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.After(timeout)
	for {
		c.mu.Lock()
		ok := cond()
		changed := c.changed
		c.mu.Unlock()
		if ok {
			return true
		}
		select {
		case <-changed:
		case <-time.After(100 * time.Millisecond):
		case <-deadline:
			return false
		}
	}
}

func (c *ClientStandIn) Close() {
	_ = c.listener.Close()
	c.Disconnect()
}
