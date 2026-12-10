//go:build integration && netlab && linux

package it

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// labPair is two players at two lab sites: a (id 1) hosts and offers, b (id 2) joins and answers.
type labPair struct {
	l      *Lobby
	lab    *NetworkLab
	a, b   *Player
	sa, sb *Site
	// upA and upB: how long after b's event stream opened each adapter reported the link connected.
	upA, upB time.Duration
}

// startLabPair starts both players and lets b join a, without waiting for the link.
func startLabPair(l *Lobby, lab *NetworkLab, sa, sb *Site, tweak ...func(a, b *PlayerOptions)) *labPair {
	oa, ob := sa.Options(), sb.Options()
	for _, f := range tweak {
		f(&oa, &ob)
	}
	p := &labPair{l: l, lab: lab, sa: sa, sb: sb}
	p.a = l.Player(1, oa)
	p.b = l.Player(2, ob)
	l.Host(p.a)
	l.Join(p.b)
	return p
}

// connectLabPair starts both players, waits for the link on both sides and for game data both ways.
func connectLabPair(t *testing.T, l *Lobby, lab *NetworkLab, sa, sb *Site, tweak ...func(a, b *PlayerOptions)) *labPair {
	t.Helper()
	p := startLabPair(l, lab, sa, sb, tweak...)
	from := l.StreamOpened(p.b)
	p.upA = l.LinkUp(p.a, p.b.UID, from, 90*time.Second)
	p.upB = l.LinkUp(p.b, p.a.UID, from, 90*time.Second)
	l.WaitMesh(30 * time.Second)
	return p
}

// pair returns the selected candidate pair of p towards remote as "local/remote" types, e.g. "srflx/prflx".
func (lp *labPair) pair(p *Player, remote uint) string {
	local, rem, ok := lp.l.SelectedPair(p, remote)
	if !ok {
		return "none"
	}
	return local + "/" + rem
}

func (lp *labPair) pairs() string {
	return fmt.Sprintf("%s (1->2), %s (2->1)", lp.pair(lp.a, lp.b.UID), lp.pair(lp.b, lp.a.UID))
}

// notDirect reports whether either side's selected pair is relayed or unknown (no selected-pair record): a test
// that claims a direct path must not pass on a missing record.
func (lp *labPair) notDirect() bool {
	for _, pair := range []string{lp.pair(lp.a, lp.b.UID), lp.pair(lp.b, lp.a.UID)} {
		if pair == "none" || strings.Contains(pair, "relay") {
			return true
		}
	}
	return false
}

// result writes a line of measured numbers to the timeline, marked so the run's numbers can be collected with
// grep RESULT.
func result(l *Lobby, format string, args ...any) {
	l.Note("RESULT "+format, args...)
}

// waitArrivalAfter waits until the game receives a datagram from peer after t and returns when that was.
func waitArrivalAfter(g *MockGame, peer uint, t time.Time, timeout time.Duration) (time.Time, bool) {
	var arrival time.Time
	ok := g.waitFor(timeout, func() bool {
		p := g.peers[peer]
		if p != nil && p.lastArrival.After(t) {
			arrival = p.lastArrival
			return true
		}
		return false
	})
	return arrival, ok
}

// events lists the lifecycle events of p about remote since mark, with the time relative to t0, for the timeline.
func events(p *Player, remote uint, mark int, t0 time.Time) string {
	var parts []string
	for _, e := range p.Log.Find(mark, func(e LogEntry) bool {
		id, ok := e.Uint("remotePlayerId")
		return ok && id == remote && e.Lifecycle() != ""
	}) {
		what := e.Lifecycle()
		switch what {
		case "peer.state":
			what = e.Str("state")
		case "peer.selected_pair":
			what = "pair " + e.Str("localType") + "/" + e.Str("remoteType")
		case "attempt.gathering":
			what = fmt.Sprintf("gathering(%s)", e.Str("role"))
		case "attempt.candidates_sent":
			what = "sent"
		}
		parts = append(parts, fmt.Sprintf("%+.1fs %s", e.Time.Sub(t0).Seconds(), what))
	}
	return strings.Join(parts, ", ")
}

// count counts p's lifecycle events of one kind about remote since mark.
func count(p *Player, name string, remote uint, mark int) int {
	return len(p.Log.Find(mark, Lifecycle(name, remote)))
}

func pct(lost, received int64) float64 {
	if lost+received == 0 {
		return 0
	}
	return 100 * float64(lost) / float64(lost+received)
}
