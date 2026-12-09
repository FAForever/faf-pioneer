//go:build integration

package it

import (
	"faf-pioneer/gpgnet"
	"fmt"
	"strings"
	"testing"
	"time"
)

// At the end of a match FA reports one GameResult per army, back to back, and the adapter forwards them to the
// FAF client, which passes them to the lobby server for the rating. Every result must arrive as sent.
func TestGameResultsReachTheClient(t *testing.T) {
	l := NewLobby(t)
	host := l.Player(1)
	l.Host(host)
	host.Game.Launch()

	const armies = 16
	var want []string
	for round := 0; round < 3; round++ {
		for army := int32(1); army <= armies; army++ {
			result := fmt.Sprintf("score %d", int(army)*100+round)
			want = append(want, fmt.Sprintf("%d %s", army, result))
			if err := host.Game.Send(&gpgnet.GameResultMessage{TeamId: army, Result: result}); err != nil {
				t.Fatal(err)
			}
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	var got []string
	for time.Now().Before(deadline) {
		got = got[:0]
		for _, m := range host.Client.Messages() {
			if r, ok := m.(*gpgnet.GameResultMessage); ok {
				got = append(got, fmt.Sprintf("%d %s", r.TeamId, r.Result))
			}
		}
		if len(got) >= len(want) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		distinct := map[string]bool{}
		for _, g := range got {
			distinct[g] = true
		}
		t.Errorf("the client received %d results (%d distinct) instead of the %d sent; first ones: %v",
			len(got), len(distinct), len(want), got[:min(len(got), 8)])
	}
}

// The lobby server sends the game a quick series of commands of one kind, e.g. DisconnectFromPeer for every
// player who left. The game must receive each one.
func TestCommandBurstReachesTheGame(t *testing.T) {
	l := NewLobby(t)
	host := l.Player(1)
	l.Host(host)

	var want []string
	for id := int32(100); id < 140; id++ {
		want = append(want, fmt.Sprint(id))
		if err := host.Client.Send(gpgnet.NewDisconnectFromPeerMessage(id)); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	var got []string
	for time.Now().Before(deadline) {
		got = got[:0]
		for _, m := range host.Game.Messages() {
			if d, ok := m.(*gpgnet.DisconnectFromPeerMessage); ok {
				got = append(got, fmt.Sprint(d.RemotePlayerId))
			}
		}
		if len(got) >= len(want) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("the game received DisconnectFromPeer for %v, want %v", got, want)
	}
}
