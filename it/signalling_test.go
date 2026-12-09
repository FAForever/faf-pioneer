//go:build integration

package it

import (
	"fmt"
	"testing"
	"time"
)

// Every ICE-Breaker event reaches the other adapter late, as through a slow or far-away server (pipelined: each
// event arrives that much later, they do not queue). The Java adapter never connected once the round trip passed
// ~6 s (its offer timeout); pioneer gives an attempt 30 s.
func TestSignallingLatency(t *testing.T) {
	for _, oneWay := range []time.Duration{500 * time.Millisecond, 2 * time.Second, 4 * time.Second} {
		t.Run(fmt.Sprintf("%s each way", oneWay), func(t *testing.T) {
			l := NewLobby(t)
			slow := PlayerOptions{Signalling: func(p *SignallingProxy) { p.SetDeliveryDelay(oneWay) }}
			host := l.Player(1, slow)
			joiner := l.Player(2, slow)
			l.Host(host)
			l.Join(joiner)
			// From the joiner's subscription: the icebreaker's "connected" event, the offer and the answer
			// each cross the server once, plus a little for gathering and checks.
			took := l.LinkUp(host, joiner.UID, l.StreamOpened(joiner), 60*time.Second)
			l.WaitMesh(30 * time.Second)
			if limit := 3*oneWay + 3*time.Second; took > limit {
				t.Errorf("link up after %s with %s each way, want at most %s", took, oneWay, limit)
			}
		})
	}
}

// The server takes long to accept each posted event (the adapter's request hangs), as an overloaded icebreaker
// would while a full lobby launches.
func TestSlowEventPosts(t *testing.T) {
	l := NewLobby(t)
	slow := PlayerOptions{Signalling: func(p *SignallingProxy) { p.SetPostDelay(3 * time.Second) }}
	host := l.Player(1, slow)
	joiner := l.Player(2, slow)
	l.Host(host)
	l.Join(joiner)
	took := l.LinkUp(host, joiner.UID, l.StreamOpened(joiner), 60*time.Second)
	l.WaitMesh(30 * time.Second)
	if took > 10*time.Second {
		t.Errorf("link up after %s with 3 s per posted event", took)
	}
}

// Every event arrives twice (a retrying server or proxy). Duplicated offers and answers must not break the link.
func TestDuplicatedEvents(t *testing.T) {
	l := NewLobby(t)
	twice := PlayerOptions{Signalling: func(p *SignallingProxy) { p.DuplicateDelivered(true) }}
	players := []*Player{l.Player(1, twice), l.Player(2, twice), l.Player(3, twice)}
	l.Host(players[0])
	l.Join(players[1])
	l.Join(players[2])
	l.WaitMesh(30 * time.Second)
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)
}

// One offer or one answer is lost on the way. The offerer must notice the missing answer and offer again soon;
// a lost signalling message should cost seconds, not the 30 s an attempt may take.
func TestLostSignallingMessage(t *testing.T) {
	for _, tc := range []struct {
		name string
		lose func(*SignallingProxy) // applied to the joiner (the answerer)
	}{
		{"offer lost", func(p *SignallingProxy) { p.DropDelivered(dropFirst("candidates")) }},
		{"answer lost", func(p *SignallingProxy) { p.DropPosted(dropFirst("candidates")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := NewLobby(t)
			host := l.Player(1)
			joiner := l.Player(2, PlayerOptions{Signalling: tc.lose})
			l.Host(host)
			l.Join(joiner)
			took := l.LinkUp(host, joiner.UID, l.StreamOpened(joiner), 60*time.Second)
			l.WaitMesh(30 * time.Second)
			if took > 15*time.Second {
				t.Errorf("one lost signalling message delayed the link by %s", took)
			}
		})
	}
}

// dropFirst matches the first event of the given type only.
func dropFirst(eventType string) func(SignallingEvent) bool {
	dropped := false
	return func(e SignallingEvent) bool {
		if dropped || e.Type != eventType {
			return false
		}
		dropped = true
		return true
	}
}

// A player's event stream breaks while someone joins: the events sent meanwhile are lost (the icebreaker does not
// replay). Once the stream is back, the late joiner must still connect to that player.
func TestEventStreamDownWhileSomeoneJoins(t *testing.T) {
	l := NewLobby(t)
	host, second := l.Player(1), l.Player(3)
	l.Host(host)
	l.Join(second)
	l.WaitMesh(20 * time.Second)

	// The second player's stream breaks and cannot be reopened for 8 s.
	second.Proxy.RejectStreams(true)
	second.Proxy.CutStreams()
	l.Note("event stream of %s cut, reconnects rejected", second)

	joiner := l.Player(2) // offerer towards 3, answerer towards 1
	l.Join(joiner)
	time.Sleep(8 * time.Second)
	second.Proxy.RejectStreams(false)
	l.Note("event stream of %s may reconnect", second)

	took := l.WaitMesh(60 * time.Second)
	if took > 20*time.Second {
		t.Errorf("the mesh took %s after the stream was back", took)
	}
	l.AssertSmooth(3*time.Second, 300*time.Millisecond)
}

// A player's event stream dies silently (no FIN, no RST: a NAT mapping that expired, a Wi-Fi switch). The adapter
// cannot tell from the stream itself; it must still notice within a reasonable time, e.g. because the server sends
// keepalives, and resubscribe, or players who join later never connect to it.
func TestEventStreamDiesSilently(t *testing.T) {
	knownIssue(t, "F5")
	l := NewLobby(t)
	host, second := l.Player(1), l.Player(3)
	l.Host(host)
	l.Join(second)
	l.WaitMesh(20 * time.Second)

	second.Proxy.StallStreams()
	l.Note("event stream of %s stalled silently", second)
	time.Sleep(5 * time.Second)

	joiner := l.Player(2)
	l.Join(joiner)
	took := l.WaitMesh(90 * time.Second)
	if took > 30*time.Second {
		t.Errorf("the mesh took %s with a silently dead event stream", took)
	}
}

// The icebreaker restarts during a match. Game data does not pass through it, so the match must not notice; and
// afterwards a player must still be able to join.
func TestIcebreakerRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("restarts a container")
	}
	l := NewLobby(t)
	players := l.Players(1, 2)
	l.Host(players[0])
	l.Join(players[1])
	l.WaitMesh(20 * time.Second)

	restarted := make(chan error, 1)
	go func() { restarted <- stack.RestartIcebreaker() }()
	l.Note("icebreaker restarting")
	l.AssertSmooth(10*time.Second, 300*time.Millisecond)
	if err := <-restarted; err != nil {
		t.Fatalf("restarting the icebreaker: %v", err)
	}
	l.Note("icebreaker back")

	joiner := l.Player(3)
	l.Join(joiner)
	took := l.WaitMesh(90 * time.Second)
	if took > 30*time.Second {
		t.Errorf("joining after the icebreaker restart took %s", took)
	}
}
