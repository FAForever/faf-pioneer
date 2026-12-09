//go:build integration

package it

import (
	"net"
	"os/exec"
	"time"
)

// Host is the machine a player's processes run on: the adapter, the mock game and the FAF client stand-in, which
// talk to each other over its loopback. By default that is the test's own machine (LocalHost); in the network lab
// (netlab.go) it is a site behind its own NATs, in a network namespace.
type Host interface {
	// Command returns a command that runs the program on this host.
	Command(name string, args ...string) *exec.Cmd
	// Listen, ListenUDP and DialTimeout open sockets in this host's network.
	Listen(network, address string) (net.Listener, error)
	ListenUDP(network string, address *net.UDPAddr) (*net.UDPConn, error)
	DialTimeout(network, address string, timeout time.Duration) (net.Conn, error)
	// SignallingListener is where the player's signalling proxy listens: somewhere the adapter on this host reaches.
	SignallingListener() (net.Listener, error)
	// IceServerURL maps a STUN/TURN URL of the icebreaker's session to the one this host should use; the identity
	// unless the host's network has its own TURN server. "" leaves the URL out.
	IceServerURL(url string) string
}

// LocalHost is the test's own machine.
var LocalHost Host = localHost{}

type localHost struct{}

func (localHost) Command(name string, args ...string) *exec.Cmd { return exec.Command(name, args...) }

func (localHost) Listen(network, address string) (net.Listener, error) {
	return net.Listen(network, address)
}

func (localHost) ListenUDP(network string, address *net.UDPAddr) (*net.UDPConn, error) {
	return net.ListenUDP(network, address)
}

func (localHost) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout(network, address, timeout)
}

func (localHost) SignallingListener() (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }

func (localHost) IceServerURL(url string) string { return url }
