//go:build integration

package it

import (
	"testing"
	"time"
)

// Two players on one machine: the host (smaller id, so the offerer) and a joiner. Both games must receive each
// other's data, without loss, from the address their adapter gave them.
func TestTwoPlayersConnect(t *testing.T) {
	l := NewLobby(t)
	host, joiner := l.Player(1), l.Player(2)
	l.Host(host)
	l.Join(joiner)

	took := l.WaitMesh(20 * time.Second)
	if took > 5*time.Second {
		t.Errorf("two players on loopback took %s to connect", took)
	}
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)
}

// The joiner has the smaller id, so the offerer is the one who joins, not the host. The host learns about the
// joiner from the icebreaker (its event stream) and from ConnectToPeer; the joiner from JoinGame.
func TestJoinerWithSmallerIdOffers(t *testing.T) {
	l := NewLobby(t)
	host, joiner := l.Player(20), l.Player(10)
	l.Host(host)
	l.Join(joiner)

	l.WaitMesh(20 * time.Second)
	if found := joiner.Log.Find(0, Lifecycle("attempt.gathering", host.UID)); len(found) == 0 ||
		found[0].Str("role") == "" {
		t.Logf("no gathering event with a role from the joiner (offerer); log format changed?")
	}
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)
}

// Four players join one after another; every pair must connect.
func TestFourPlayers(t *testing.T) {
	l := NewLobby(t)
	players := l.Players(1, 2, 3, 4)
	l.Host(players[0])
	for _, p := range players[1:] {
		l.Join(p)
	}
	l.WaitMesh(30 * time.Second)
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)
}

// A player joins a lobby whose players are already connected and playing; nobody else's link may suffer.
func TestLateJoiner(t *testing.T) {
	l := NewLobby(t)
	players := l.Players(2, 3, 4)
	l.Host(players[0])
	l.Join(players[1])
	l.Join(players[2])
	l.WaitMesh(30 * time.Second)

	late := l.Player(1) // the smallest id: the offerer towards everyone
	l.Join(late)
	l.WaitMesh(20 * time.Second)
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)
}

// A player leaves the lobby the normal way (the game closes, the adapter exits). The others play on, and the same
// player can come back with a fresh adapter.
func TestLeaveAndRejoin(t *testing.T) {
	l := NewLobby(t)
	players := l.Players(1, 2, 3)
	l.Host(players[0])
	l.Join(players[1])
	l.Join(players[2])
	l.WaitMesh(30 * time.Second)

	leaver := players[1]
	leaver.Quit()
	l.Leave(leaver)
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)

	if err := leaver.Restart(); err != nil {
		t.Fatal(err)
	}
	l.Join(leaver)
	took := l.WaitMesh(30 * time.Second)
	if took > 10*time.Second {
		t.Errorf("rejoining took %s", took)
	}
}

// A joiner's machine dies (adapter and game killed, no closing event) and the player comes back with a fresh
// adapter; the lobby server sends what it sends any joiner. The host must connect to the new adapter, whether the
// crashed player was the offerer (smaller id) or the answerer of the link.
func TestCrashedPlayerComesBack(t *testing.T) {
	for _, tc := range []struct {
		name         string
		host, joiner uint
	}{{"answerer crashes", 1, 2}, {"offerer crashes", 2, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			l := NewLobby(t)
			host, joiner := l.Player(tc.host), l.Player(tc.joiner)
			l.Host(host)
			l.Join(joiner)
			l.WaitMesh(20 * time.Second)

			joiner.Kill()
			l.Note("%s killed", joiner)
			l.Leave(joiner)
			time.Sleep(2 * time.Second)
			if err := joiner.Restart(); err != nil {
				t.Fatal(err)
			}
			l.Join(joiner)
			took := l.WaitMesh(60 * time.Second)
			if took > 15*time.Second {
				t.Errorf("connecting to the restarted adapter took %s", took)
			}
		})
	}
}

// With --force-turn-relay on both sides, the link must run through the TURN server (eturnal of compose.yaml).
func TestForcedRelay(t *testing.T) {
	l := NewLobby(t)
	relay := PlayerOptions{ForceRelay: true}
	host, joiner := l.Player(1, relay), l.Player(2, relay)
	l.Host(host)
	l.Join(joiner)

	l.WaitMesh(30 * time.Second)
	for _, p := range []*Player{host, joiner} {
		other := host.UID + joiner.UID - p.UID
		local, remote, ok := l.SelectedPair(p, other)
		if !ok || local != "relay" || remote != "relay" {
			t.Errorf("%s: selected pair %q/%q, want relay/relay", p, local, remote)
		}
	}
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)
}

// FA sends in bursts: at the start of a match, and to catch up after a stall. A burst must reach the other game
// without the adapter dropping packets on the way.
func TestGameDataBurst(t *testing.T) {
	l := NewLobby(t)
	host, joiner := l.Player(1), l.Player(2)
	l.Host(host)
	l.Join(joiner)
	l.WaitMesh(20 * time.Second)

	// Up to 200 must arrive in full. Larger bursts are far beyond what FA sends and run into the operating system's
	// socket buffers (1000 at once lost ~4 % on macOS without any drop in the adapter); they are only reported.
	for _, burst := range []int{50, 200, 1000} {
		mark := joiner.Log.Mark()
		joiner.Game.ResetWindow()
		before := host.Game.SentTo(joiner.UID)
		host.Game.Burst(burst)
		time.Sleep(time.Second)
		got := joiner.Game.Traffic(host.UID)
		dropped := len(joiner.Log.Find(mark, Lifecycle("gamedata.dropped")))
		l.Note("burst of %d: %s, adapter drop warnings: %d", burst, got, dropped)
		// The burst's own datagrams must be in the window: if all of them were lost, the regular traffic after it
		// would start the window and show no gap.
		burstArrived := got.Received > 0 && got.FirstSeq <= before+1 && got.HighestSeq >= before+uint64(burst)
		if burst <= 200 && (!burstArrived || got.Lost > 0 || dropped > 0) {
			t.Errorf("burst of %d datagrams (sequence %d to %d): %s, %d drop warnings",
				burst, before+1, before+uint64(burst), got, dropped)
		}
	}
}

// The lobby server tells the host to connect the moment the joiner's game reaches the lobby. If that happens
// while the joiner's adapter is still subscribing to its icebreaker events, the host's offer can arrive before
// the subscription is attached and is lost (the icebreaker does not replay). The link must still come up quickly.
func TestOfferWhileJoinerSubscribes(t *testing.T) {
	l := NewLobby(t)
	host := l.Player(1)
	l.Host(host)
	for i, uid := range []uint{2, 3, 4} {
		joiner := l.Player(uid, PlayerOptions{GameBoot: NoGameBoot})
		l.Join(joiner)
		took := l.WaitMesh(60 * time.Second)
		if took > 10*time.Second {
			t.Errorf("joiner %d of 3: link up after %s", i+1, took)
		}
	}
}
