package util

import (
	"fmt"
	"net"
	"sync"
)

func GetFreeUdpPort() (uint, error) {
	addr, err := net.ResolveUDPAddr("udp", "localhost:0")
	if err != nil {
		return 0, fmt.Errorf("dns failed: %v", err)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return 0, err
	}

	defer func(conn *net.UDPConn) {
		_ = conn.Close()
	}(conn)

	port := (uint)(conn.LocalAddr().(*net.UDPAddr).Port)

	if port == 0 {
		return 0, fmt.Errorf("could not resolve a port (got 0)")
	}

	return port, nil
}

// UdpPortReservation holds a free UDP port on 127.0.0.1 until another program is to bind it. A port found free and
// released at once can be taken by any socket opened before that program binds it; the game binds its port only
// seconds after the adapter chose it (FINDINGS F11).
type UdpPortReservation struct {
	Port uint
	conn *net.UDPConn
	once sync.Once
}

// ReserveUdpPort binds a free UDP port on 127.0.0.1 and keeps it until Release.
func ReserveUdpPort() (*UdpPortReservation, error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	return &UdpPortReservation{Port: uint(conn.LocalAddr().(*net.UDPAddr).Port), conn: conn}, nil
}

// Release frees the port. Calling it again does nothing.
func (r *UdpPortReservation) Release() {
	r.once.Do(func() { _ = r.conn.Close() })
}
