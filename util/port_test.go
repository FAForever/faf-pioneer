package util

import (
	"net"
	"testing"
)

func TestReservedUdpPortIsHeldUntilReleased(t *testing.T) {
	r, err := ReserveUdpPort()
	if err != nil {
		t.Fatal(err)
	}
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(r.Port)}
	if c, err := net.ListenUDP("udp4", addr); err == nil {
		_ = c.Close()
		t.Fatal("the reserved port could be bound by someone else")
	}
	r.Release()
	r.Release() // twice must not panic
	c, err := net.ListenUDP("udp4", addr)
	if err != nil {
		t.Fatalf("the released port cannot be bound: %v", err)
	}
	_ = c.Close()
}
