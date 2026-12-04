package moho

import (
	"context"
	"net"
	"sync"
	"testing"

	"faf-pioneer/util"

	"github.com/stretchr/testify/require"
)

// Closing the proxy while the game keeps sending must not panic with a send on the closed channel.
func TestCloseWhileGameIsSendingDoesNotPanic(t *testing.T) {
	game, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer func() { _ = game.Close() }()
	gamePort := uint(game.LocalAddr().(*net.UDPAddr).Port)

	for i := 0; i < 300; i++ {
		proxyPort, err := util.GetFreeUdpPort()
		require.NoError(t, err)

		fromGame := make(chan []byte, 1)
		proxy, err := NewGameUDPProxy(context.Background(), gamePort, proxyPort, fromGame, make(chan []byte))
		require.NoError(t, err)

		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { // the game floods the proxy
			defer wg.Done()
			to := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(proxyPort)}
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = game.WriteToUDP([]byte{1, 2, 3}, to)
				}
			}
		}()
		go func() { // ICE consumes until the channel is closed
			defer wg.Done()
			for range fromGame {
			}
		}()

		proxy.Close()
		close(stop)
		wg.Wait()
	}
}
