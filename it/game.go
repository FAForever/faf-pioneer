//go:build integration

package it

import (
	"encoding/binary"
	"errors"
	"faf-pioneer/gpgnet"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// GameTraffic is how a MockGame sends to each peer.
type GameTraffic struct {
	Interval time.Duration // one datagram per peer per interval
	Size     int           // bytes per datagram (FA's packets are at most 512)
}

// DefaultTraffic is about what FA sends to each peer during a match.
var DefaultTraffic = GameTraffic{Interval: 50 * time.Millisecond, Size: 96}

const packetHeader = 4 + 4 + 8 + 8 // magic, sender id, sequence, send time

var packetMagic = [4]byte{'P', 'I', 'T', '1'}

// MockGame stands in for ForgedAlliance.exe: it speaks GPGNet to the adapter and, for every peer it is told about
// (JoinGame, ConnectToPeer), sends numbered, timestamped datagrams to the address the adapter gave it. Since all
// players run on one machine, the timestamps give the one-way latency through both adapters directly.
type MockGame struct {
	PlayerID uint
	Login    string

	host    Host
	traffic GameTraffic
	journal io.Writer // every GPGNet message and every new datagram source, with a timestamp
	conn    *gpgConn
	udp     *net.UDPConn

	mu       sync.Mutex
	peers    map[uint]*peerTraffic
	states   []string
	received []gpgnet.Message
	changed  chan struct{} // closed and replaced on every change, see waitFor

	bindErr     error
	closed      atomic.Bool
	adapterLost atomic.Bool
	stop        chan struct{}
	wg          sync.WaitGroup
}

type peerTraffic struct {
	addr      *net.UDPAddr
	connected bool
	sendSeq   uint64

	// Since the peer was added; never reset.
	totalReceived int64
	lastArrival   time.Time

	// Since the last ResetWindow.
	window windowStats
}

type windowStats struct {
	Received    int64
	FirstSeq    uint64
	HighestSeq  uint64
	OutOfOrder  int64
	WrongSource int64
	Sources     map[string]int64 // datagrams per source address
	MaxGap      time.Duration
	FreezeMax   time.Duration // like MaxGap, but counting from the last datagram before the window
	LatencySum  time.Duration
	LatencyMax  time.Duration
	Started     time.Time
}

// PeerTraffic is what a game received from one peer within the current window.
type PeerTraffic struct {
	Received    int64
	Lost        int64 // sequence numbers skipped within the window
	OutOfOrder  int64
	WrongSource int64            // datagrams that did not come from the address the adapter gave for that peer
	Expected    string           // the address the adapter gave for that peer
	Sources     map[string]int64 // datagrams per source address
	MaxGap      time.Duration
	// FreezeMax is the longest time without data that ended within the window, counted from the last datagram
	// before it if need be: a window started during an outage still sees the whole outage.
	FreezeMax     time.Duration
	LatencyAvg    time.Duration
	LatencyMax    time.Duration
	TotalReceived int64
	LastArrival   time.Time
	FirstSeq      uint64 // lowest and highest sequence number received within the window
	HighestSeq    uint64
}

func (s PeerTraffic) String() string {
	text := fmt.Sprintf("received=%d lost=%d outOfOrder=%d wrongSource=%d maxGap=%s latency avg=%s max=%s",
		s.Received, s.Lost, s.OutOfOrder, s.WrongSource, s.MaxGap.Round(time.Millisecond),
		s.LatencyAvg.Round(100*time.Microsecond), s.LatencyMax.Round(100*time.Microsecond))
	if s.WrongSource > 0 {
		text += fmt.Sprintf(" (expected from %s, got %v)", s.Expected, s.Sources)
	}
	return text
}

// StartMockGame connects to the adapter's GPGNet port (retrying while the adapter starts) and announces itself.
// The game runs on host: its GPGNet connection and its UDP socket are on that host's loopback.
func StartMockGame(host Host, playerID uint, login string, gpgNetPort int, traffic GameTraffic, journal io.Writer) (*MockGame, error) {
	var conn net.Conn
	var err error
	deadline := time.Now().Add(15 * time.Second)
	for {
		conn, err = host.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", gpgNetPort), time.Second)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		return nil, fmt.Errorf("game %d cannot reach the adapter's GPGNet port %d: %w", playerID, gpgNetPort, err)
	}

	g := &MockGame{
		PlayerID: playerID,
		Login:    login,
		host:     host,
		traffic:  traffic,
		journal:  journal,
		conn:     newGpgConn(conn),
		peers:    map[uint]*peerTraffic{},
		changed:  make(chan struct{}),
		stop:     make(chan struct{}),
	}
	if err := g.conn.Send(gpgnet.NewGameStateMessage("Idle")); err != nil {
		_ = conn.Close()
		return nil, err
	}
	g.wg.Add(1)
	go g.readGpgNet()
	return g, nil
}

func (g *MockGame) notifyLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *MockGame) readGpgNet() {
	defer g.wg.Done()
	for {
		msg, err := g.conn.Read()
		if err != nil {
			if !g.closed.Load() {
				g.adapterLost.Store(true)
				g.mu.Lock()
				g.notifyLocked()
				g.mu.Unlock()
			}
			return
		}
		g.note("<- %s %v", msg.GetCommand(), msg.GetArgs())
		g.mu.Lock()
		g.received = append(g.received, msg)
		g.notifyLocked()
		g.mu.Unlock()

		switch m := msg.(type) {
		case *gpgnet.CreateLobbyMessage:
			if err := g.bind(int(m.LobbyPort)); err != nil {
				// FA would fail the same way: the adapter chose the port by binding and releasing it, so
				// another socket may have taken it in the meantime.
				g.note("cannot bind the lobby port %d: %v", m.LobbyPort, err)
				g.mu.Lock()
				g.bindErr = fmt.Errorf("cannot bind the lobby port %d the adapter announced: %w", m.LobbyPort, err)
				g.notifyLocked()
				g.mu.Unlock()
				continue
			}
			g.setState("Lobby")
		case *gpgnet.JoinGameMessage:
			g.addPeer(uint(m.RemotePlayerId), m.Destination)
		case *gpgnet.ConnectToPeerMessage:
			g.addPeer(uint(m.RemotePlayerId), m.Destination)
		case *gpgnet.DisconnectFromPeerMessage:
			g.mu.Lock()
			if p := g.peers[uint(m.RemotePlayerId)]; p != nil {
				p.connected = false
			}
			g.notifyLocked()
			g.mu.Unlock()
		}
	}
}

func (g *MockGame) note(format string, args ...any) {
	if g.journal != nil {
		_, _ = fmt.Fprintf(g.journal, "%s %s\n", time.Now().UTC().Format("15:04:05.000"), fmt.Sprintf(format, args...))
	}
}

func (g *MockGame) setState(state string) {
	g.note("-> GameState %s", state)
	_ = g.conn.Send(gpgnet.NewGameStateMessage(state))
	g.mu.Lock()
	g.states = append(g.states, state)
	g.notifyLocked()
	g.mu.Unlock()
}

// Send sends a GPGNet message to the adapter (and through it to the FAF client), as FA does.
func (g *MockGame) Send(msg gpgnet.Message) error {
	g.note("-> %s %v", msg.GetCommand(), msg.GetArgs())
	return g.conn.Send(msg)
}

// Launch reports the match as started, as FA does when the host launches.
func (g *MockGame) Launch() { g.setState("Launching") }

func (g *MockGame) bind(port int) error {
	udp, err := g.host.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		return err
	}
	_ = udp.SetReadBuffer(4 << 20)
	g.mu.Lock()
	if g.closed.Load() {
		// Close ran meanwhile and will not see this socket: do not start workers it would never stop.
		g.mu.Unlock()
		_ = udp.Close()
		return errGameClosed
	}
	g.udp = udp
	g.wg.Add(2)
	g.mu.Unlock()
	go g.receive()
	go g.send()
	return nil
}

func (g *MockGame) addPeer(id uint, destination string) {
	addr, err := net.ResolveUDPAddr("udp4", destination)
	if err != nil {
		panic(fmt.Sprintf("game %d got an unusable address %q for peer %d", g.PlayerID, destination, id))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.peers[id]
	if p == nil {
		p = &peerTraffic{}
		p.window.Started = time.Now()
		g.peers[id] = p
	}
	p.addr = addr
	p.connected = true
	g.notifyLocked()
}

func (g *MockGame) send() {
	defer g.wg.Done()
	ticker := time.NewTicker(g.traffic.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-ticker.C:
			g.sendRound(1)
		}
	}
}

// Burst sends n datagrams to every connected peer at once, as FA does at the start of a match or after a stall.
func (g *MockGame) Burst(n int) { g.sendRound(n) }

func (g *MockGame) sendRound(n int) {
	size := max(g.traffic.Size, packetHeader)
	g.mu.Lock()
	type target struct {
		addr *net.UDPAddr
		seq  uint64
	}
	var targets []target
	for _, p := range g.peers {
		if !p.connected || p.addr == nil {
			continue
		}
		for i := 0; i < n; i++ {
			p.sendSeq++
			targets = append(targets, target{p.addr, p.sendSeq})
		}
	}
	udp := g.udp
	g.mu.Unlock()
	if udp == nil {
		return
	}
	buf := make([]byte, size)
	copy(buf, packetMagic[:])
	binary.LittleEndian.PutUint32(buf[4:], uint32(g.PlayerID))
	for _, t := range targets {
		binary.LittleEndian.PutUint64(buf[8:], t.seq)
		binary.LittleEndian.PutUint64(buf[16:], uint64(time.Now().UnixNano()))
		_, _ = udp.WriteToUDP(buf, t.addr)
	}
}

func (g *MockGame) receive() {
	defer g.wg.Done()
	buf := make([]byte, 2048)
	for {
		n, from, err := g.udp.ReadFromUDP(buf)
		if err != nil {
			return
		}
		now := time.Now()
		if n < packetHeader || [4]byte(buf[:4]) != packetMagic {
			continue
		}
		sender := uint(binary.LittleEndian.Uint32(buf[4:]))
		seq := binary.LittleEndian.Uint64(buf[8:])
		sent := time.Unix(0, int64(binary.LittleEndian.Uint64(buf[16:])))

		g.mu.Lock()
		p := g.peers[sender]
		if p == nil {
			// Data from a player the game was not told about (yet). FA would drop it; count it under a
			// placeholder so a test can see it.
			p = &peerTraffic{}
			p.window.Started = now
			g.peers[sender] = p
		}
		w := &p.window
		if p.addr != nil && (!from.IP.Equal(p.addr.IP) || from.Port != p.addr.Port) {
			w.WrongSource++
		}
		if w.Sources == nil {
			w.Sources = map[string]int64{}
		}
		if w.Sources[from.String()] == 0 {
			defer g.note("first datagram from player %d via %s in this window", sender, from)
		}
		w.Sources[from.String()]++
		if !p.lastArrival.IsZero() {
			gap := now.Sub(p.lastArrival)
			if w.Received > 0 && gap > w.MaxGap {
				w.MaxGap = gap
			}
			if gap > w.FreezeMax {
				w.FreezeMax = gap
			}
		}
		if w.Received == 0 || seq < w.FirstSeq {
			w.FirstSeq = seq
		}
		if seq > w.HighestSeq {
			w.HighestSeq = seq
		} else {
			w.OutOfOrder++
		}
		latency := now.Sub(sent)
		w.LatencySum += latency
		if latency > w.LatencyMax {
			w.LatencyMax = latency
		}
		w.Received++
		p.totalReceived++
		p.lastArrival = now
		g.notifyLocked()
		g.mu.Unlock()
	}
}

// Traffic returns what the game received from a peer since the last ResetWindow.
func (g *MockGame) Traffic(peer uint) PeerTraffic {
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.peers[peer]
	if p == nil {
		return PeerTraffic{}
	}
	w := p.window
	s := PeerTraffic{
		Received:      w.Received,
		OutOfOrder:    w.OutOfOrder,
		WrongSource:   w.WrongSource,
		MaxGap:        w.MaxGap,
		FreezeMax:     w.FreezeMax,
		LatencyMax:    w.LatencyMax,
		TotalReceived: p.totalReceived,
		LastArrival:   p.lastArrival,
		FirstSeq:      w.FirstSeq,
		HighestSeq:    w.HighestSeq,
		Sources:       map[string]int64{},
	}
	if p.addr != nil {
		s.Expected = p.addr.String()
	}
	for k, v := range w.Sources {
		s.Sources[k] = v
	}
	if w.Received > 0 {
		// Datagrams that arrived late (reordered) still arrived; only the sequence numbers never seen are lost.
		s.Lost = max(0, int64(w.HighestSeq-w.FirstSeq+1)-w.Received)
		s.LatencyAvg = w.LatencySum / time.Duration(w.Received)
	}
	return s
}

// SentTo returns the sequence number of the last datagram sent to peer.
func (g *MockGame) SentTo(peer uint) uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	if p := g.peers[peer]; p != nil {
		return p.sendSeq
	}
	return 0
}

var errGameClosed = errors.New("game closed")

// ResetWindow starts a new measuring window for every peer.
func (g *MockGame) ResetWindow() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, p := range g.peers {
		p.window = windowStats{Started: time.Now()}
	}
}

// HasState reports whether the game has reached the given GPGNet game state.
func (g *MockGame) HasState(state string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, s := range g.states {
		if s == state {
			return true
		}
	}
	return false
}

// Messages returns the GPGNet messages the game received from the adapter so far.
func (g *MockGame) Messages() []gpgnet.Message {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]gpgnet.Message(nil), g.received...)
}

// AdapterLost reports whether the adapter closed the GPGNet connection.
func (g *MockGame) AdapterLost() bool { return g.adapterLost.Load() }

// waitFor waits until cond holds; cond runs with the lock held, on every change.
func (g *MockGame) waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.After(timeout)
	for {
		g.mu.Lock()
		ok := cond()
		changed := g.changed
		g.mu.Unlock()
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

// WaitReceiving waits until the game has received at least n datagrams from the peer within the current window.
func (g *MockGame) WaitReceiving(peer uint, n int64, timeout time.Duration) error {
	if g.waitFor(timeout, func() bool { p := g.peers[peer]; return p != nil && p.window.Received >= n }) {
		return nil
	}
	return fmt.Errorf("game %d received %d of %d datagrams from %d within %s",
		g.PlayerID, g.Traffic(peer).Received, n, peer, timeout)
}

func (g *MockGame) WaitState(state string, timeout time.Duration) error {
	reached := g.waitFor(timeout, func() bool {
		if g.bindErr != nil {
			return true
		}
		for _, s := range g.states {
			if s == state {
				return true
			}
		}
		return false
	})
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.bindErr != nil {
		return fmt.Errorf("game %d did not reach state %s: %w", g.PlayerID, state, g.bindErr)
	}
	if !reached {
		return fmt.Errorf("game %d did not reach state %s within %s", g.PlayerID, state, timeout)
	}
	return nil
}

func (g *MockGame) Close() {
	if g.closed.Swap(true) {
		return
	}
	close(g.stop)
	_ = g.conn.Close()
	g.mu.Lock()
	if g.udp != nil {
		_ = g.udp.Close()
	}
	g.mu.Unlock()
	g.wg.Wait()
}
