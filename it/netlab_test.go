//go:build integration && netlab && linux

package it

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// The network lab scenarios (netlab.go). Run them with it/netlab/run.sh; each test writes its measured numbers to
// the timeline as RESULT lines. Player 1 hosts and is the offerer, player 2 joins and answers.

// Two players behind the NATs players really have. They must connect, directly wherever the NATs allow it.
func TestLabNat(t *testing.T) {
	for _, tc := range []struct {
		name   string
		a, b   []Nat // nil: public
		direct bool  // a direct pair is possible, so TURN must not be used
		relay  bool  // both force relay (--force-turn-relay)
	}{
		{"home routers", []Nat{HomeRouter}, []Nat{HomeRouter}, true, false},
		{"CGNAT both", []Nat{CarrierGrade}, []Nat{CarrierGrade}, true, false},
		{"home router behind CGNAT to home router", []Nat{HomeRouter, CarrierGrade}, []Nat{HomeRouter}, true, false},
		{"public to symmetric", nil, []Nat{Symmetric}, true, false},
		{"public to home router", nil, []Nat{HomeRouter}, true, false},
		{"full cone to symmetric", []Nat{FullCone}, []Nat{Symmetric}, true, false},
		{"home router to symmetric", []Nat{HomeRouter}, []Nat{Symmetric}, false, false},
		{"symmetric both", []Nat{Symmetric}, []Nat{Symmetric}, false, false},
		{"symmetric both, forced relay", []Nat{Symmetric}, []Nat{Symmetric}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := NewLobby(t)
			lab := NewNetworkLab(t, l)
			p := connectLabPair(t, l, lab, lab.Site("alice", tc.a...), lab.Site("bob", tc.b...),
				func(a, b *PlayerOptions) { a.ForceRelay, b.ForceRelay = tc.relay, tc.relay })
			traffic := l.Measure(5 * time.Second)
			result(l, "nat %q: link up %s / %s, pairs %s, 1<-2 %s",
				tc.name, p.upA.Round(10*time.Millisecond), p.upB.Round(10*time.Millisecond), p.pairs(),
				traffic["1<-2"])
			if tc.direct && p.notDirect() {
				t.Errorf("not direct (%s), though a direct pair is possible", p.pairs())
			}
			if p.upA > 15*time.Second || p.upB > 15*time.Second {
				t.Errorf("link up after %s / %s", p.upA, p.upB)
			}
		})
	}
}

// Most players' LAN is 192.168.1.0/24 or the like, so their host candidates are the same address.
func TestLabNatSameLanAddress(t *testing.T) {
	l := NewLobby(t)
	lab := NewNetworkLab(t, l)
	p := connectLabPair(t, l, lab, lab.SiteOnLan("alice", "192.168.1", HomeRouter),
		lab.SiteOnLan("bob", "192.168.1", HomeRouter))
	traffic := l.Measure(5 * time.Second)
	result(l, "same LAN address: link up %s / %s, pairs %s, 1<-2 %s", p.upA.Round(10*time.Millisecond),
		p.upB.Round(10*time.Millisecond), p.pairs(), traffic["1<-2"])
	if p.notDirect() {
		t.Errorf("not direct (%s)", p.pairs())
	}
	for link, s := range traffic {
		if s.WrongSource > 0 || s.Received == 0 {
			t.Errorf("link %s: %s", link, s)
		}
	}
}

// repeats is how often the lossy-link cases run (PIONEER_IT_LAB_REPEAT, default 3): which pair wins under loss is
// a race.
func repeats() int {
	if n, err := strconv.Atoi(os.Getenv("PIONEER_IT_LAB_REPEAT")); err == nil && n > 0 {
		return n
	}
	return 3
}

// Two players behind home routers, one on a lossy or jittery line from the start (both directions of its uplink).
// They must connect directly, and the game data must suffer no more than the line does.
func TestLabLossyLink(t *testing.T) {
	for _, tc := range []struct {
		name string
		imp  Impairment
	}{
		{"2% loss", Impairment{RoundTrip: 30 * time.Millisecond, LossPercent: 2}},
		{"5% loss", Impairment{RoundTrip: 30 * time.Millisecond, LossPercent: 5}},
		{"jitter", Impairment{RoundTrip: 80 * time.Millisecond, Jitter: 60 * time.Millisecond}},
		{"2% loss and jitter", Impairment{RoundTrip: 80 * time.Millisecond, Jitter: 60 * time.Millisecond, LossPercent: 2}},
	} {
		n := repeats()
		if tc.imp.LossPercent == 0 {
			n = 1
		}
		for run := 1; run <= n; run++ {
			t.Run(fmt.Sprintf("%s/%d", tc.name, run), func(t *testing.T) {
				l := NewLobby(t)
				lab := NewNetworkLab(t, l)
				alice := lab.Site("alice", HomeRouter)
				alice.Impair(tc.imp)
				p := connectLabPair(t, l, lab, alice, lab.Site("bob", HomeRouter))
				mark1, mark2 := p.a.Log.Mark(), p.b.Log.Mark()
				traffic := l.Measure(20 * time.Second)
				for _, link := range []string{"1<-2", "2<-1"} {
					s := traffic[link]
					result(l, "lossy %q run %d %s: link up %s, pairs %s, lost %.1f%% (%d/%d), maxGap %s, "+
						"latency avg %s max %s, outOfOrder %d", tc.name, run, link, p.upA.Round(10*time.Millisecond),
						p.pairs(), pct(s.Lost, s.Received), s.Lost, s.Received+s.Lost,
						s.MaxGap.Round(time.Millisecond), s.LatencyAvg.Round(time.Millisecond),
						s.LatencyMax.Round(time.Millisecond), s.OutOfOrder)
					if s.Received == 0 {
						t.Errorf("link %s: nothing received", link)
					}
					if limit := 2*tc.imp.LossPercent + 1; pct(s.Lost, s.Received) > limit {
						t.Errorf("link %s lost %.1f%% on a line with %.1f%% loss", link, pct(s.Lost, s.Received),
							tc.imp.LossPercent)
					}
				}
				if p.notDirect() {
					t.Errorf("not direct (%s) between two home routers", p.pairs())
				}
				lost := count(p.a, "peer.state", 2, mark1) + count(p.b, "peer.state", 1, mark2)
				if lost > 0 {
					t.Errorf("connection state changed while measuring: %s | %s",
						events(p.a, 2, mark1, time.Now()), events(p.b, 1, mark2, time.Now()))
				}
			})
		}
	}
}

// One player's uplink fails completely mid-game (both directions, signalling included) and comes back. Measures
// how long the game data freezes, how long after the line is back the data flows again, and whether the pair is
// direct again afterwards (the Java adapter stayed on TURN for the rest of the match, its finding 8). Pioneer's ICE
// agent reports Disconnected after 10 s without traffic and Failed 30 s later.
func TestLabOutage(t *testing.T) {
	for _, outage := range []time.Duration{5 * time.Second, 15 * time.Second, 40 * time.Second, 60 * time.Second} {
		for _, who := range []string{"offerer", "answerer"} {
			t.Run(fmt.Sprintf("%s %s", outage, who), func(t *testing.T) {
				l := NewLobby(t)
				lab := NewNetworkLab(t, l)
				alice, bob := lab.Site("alice", HomeRouter), lab.Site("bob", HomeRouter)
				p := connectLabPair(t, l, lab, alice, bob)
				before := p.pairs()
				time.Sleep(2 * time.Second)

				cut := alice
				if who == "answerer" {
					cut = bob
				}
				mark1, mark2 := p.a.Log.Mark(), p.b.Log.Mark()
				p.a.Game.ResetWindow()
				p.b.Game.ResetWindow()
				cutAt := time.Now()
				cut.Cut()
				l.Note("uplink of %s cut", cut)
				// What was in flight has arrived after a moment; the last arrival before the outage is then known.
				time.Sleep(500 * time.Millisecond)
				lastBefore := map[string]time.Time{"1<-2": p.a.Game.Traffic(2).LastArrival,
					"2<-1": p.b.Game.Traffic(1).LastArrival}
				time.Sleep(outage - 500*time.Millisecond)
				cut.Restore()
				restored := time.Now()
				l.Note("uplink of %s restored", cut)

				recovered, frozen := map[string]time.Duration{}, map[string]time.Duration{}
				for _, link := range []struct {
					name string
					g    *MockGame
					from uint
				}{{"1<-2", p.a.Game, 2}, {"2<-1", p.b.Game, 1}} {
					at, ok := waitArrivalAfter(link.g, link.from, restored, 150*time.Second)
					if !ok {
						t.Errorf("link %s: no game data within 150 s after the outage", link.name)
						recovered[link.name], frozen[link.name] = -1, -1
						continue
					}
					recovered[link.name] = at.Sub(restored)
					frozen[link.name] = at.Sub(lastBefore[link.name])
				}
				time.Sleep(3 * time.Second)
				freeze := map[string]PeerTraffic{"1<-2": p.a.Game.Traffic(2), "2<-1": p.b.Game.Traffic(1)}
				after := l.Measure(5 * time.Second)
				result(l, "outage %s of the %s: data again %s (1<-2) / %s (2<-1) after the restore, freeze "+
					"%s / %s, latency max %s / %s, attempts %d, pairs before %s, after %s, 1<-2 afterwards %s",
					outage, who, recovered["1<-2"].Round(10*time.Millisecond),
					recovered["2<-1"].Round(10*time.Millisecond),
					frozen["1<-2"].Round(10*time.Millisecond), frozen["2<-1"].Round(10*time.Millisecond),
					freeze["1<-2"].LatencyMax.Round(10*time.Millisecond),
					freeze["2<-1"].LatencyMax.Round(10*time.Millisecond),
					count(p.a, "attempt.gathering", 2, mark1), before, p.pairs(), after["1<-2"])
				result(l, "outage %s of the %s: events offerer: %s", outage, who, events(p.a, 2, mark1, cutAt))
				result(l, "outage %s of the %s: events answerer: %s", outage, who, events(p.b, 1, mark2, cutAt))
				for _, rec := range recovered {
					if rec > 30*time.Second {
						t.Errorf("game data back only %s after the line was (data again: %v)", rec, recovered)
						break
					}
				}
				if p.notDirect() {
					t.Errorf("not direct after the outage (%s, before: %s)", p.pairs(), before)
				}
			})
		}
	}
}

// One player's address changes mid-game: the public one (a DSL reconnect: the NAT's mappings are gone) or the one
// on its LAN (a new DHCP lease, another access point: the sockets bound to the old one are dead).
func TestLabAddressChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Site) string
	}{
		{"public address", (*Site).ChangePublicAddress},
		{"LAN address", (*Site).ChangeLocalAddress},
	} {
		for _, who := range []string{"offerer", "answerer"} {
			t.Run(tc.name+" "+who, func(t *testing.T) {
				l := NewLobby(t)
				lab := NewNetworkLab(t, l)
				alice, bob := lab.Site("alice", HomeRouter), lab.Site("bob", HomeRouter)
				p := connectLabPair(t, l, lab, alice, bob)
				before := p.pairs()
				time.Sleep(2 * time.Second)
				site := alice
				if who == "answerer" {
					site = bob
				}
				mark1, mark2 := p.a.Log.Mark(), p.b.Log.Mark()
				p.a.Game.ResetWindow()
				p.b.Game.ResetWindow()
				changed := time.Now()
				next := tc.change(site)
				l.Note("%s of %s is now %s", tc.name, site, next)

				recovered := map[string]time.Duration{}
				for _, link := range []struct {
					name string
					g    *MockGame
					from uint
				}{{"1<-2", p.a.Game, 2}, {"2<-1", p.b.Game, 1}} {
					// Datagrams in flight at the change arrive just after it.
					at, ok := waitArrivalAfter(link.g, link.from, changed.Add(time.Second), 150*time.Second)
					if !ok {
						t.Errorf("link %s: no game data within 150 s after the change", link.name)
						recovered[link.name] = -1
						continue
					}
					recovered[link.name] = at.Sub(changed)
				}
				time.Sleep(3 * time.Second)
				freeze := map[string]PeerTraffic{"1<-2": p.a.Game.Traffic(2), "2<-1": p.b.Game.Traffic(1)}
				result(l, "%s of the %s changed: freeze %s (1<-2) / %s (2<-1), attempts %d, pairs before %s, "+
					"after %s", tc.name, who, freeze["1<-2"].FreezeMax.Round(10*time.Millisecond),
					freeze["2<-1"].FreezeMax.Round(10*time.Millisecond), count(p.a, "attempt.gathering", 2, mark1),
					before, p.pairs())
				result(l, "%s of the %s: events offerer: %s", tc.name, who, events(p.a, 2, mark1, changed))
				result(l, "%s of the %s: events answerer: %s", tc.name, who, events(p.b, 1, mark2, changed))
				for name, s := range freeze {
					if s.FreezeMax > 30*time.Second {
						t.Errorf("link %s froze for %s", name, s.FreezeMax)
					}
				}
			})
		}
	}
}

// The TURN server is unreachable (UDP and TCP 3478 dropped, so STUN as well). Players who can connect directly must
// still do so quickly; players who need TURN cannot connect at all, and the adapters must keep trying without
// harm.
func TestLabTurnBlocked(t *testing.T) {
	t.Run("direct possible", func(t *testing.T) {
		l := NewLobby(t)
		lab := NewNetworkLab(t, l)
		lab.BlockTurn()
		p := connectLabPair(t, l, lab, lab.PublicSite("alice"), lab.Site("bob", HomeRouter))
		traffic := l.Measure(5 * time.Second)
		result(l, "TURN blocked, public to home router: link up %s / %s, pairs %s, 1<-2 %s",
			p.upA.Round(10*time.Millisecond), p.upB.Round(10*time.Millisecond), p.pairs(), traffic["1<-2"])
		if p.upA > 10*time.Second {
			t.Errorf("link up after %s", p.upA)
		}
	})
	t.Run("home routers", func(t *testing.T) {
		// Without STUN there are no server reflexive candidates, and two home routers drop each other's checks:
		// no way to connect (ICE cannot do better). Reported, not asserted.
		l := NewLobby(t)
		lab := NewNetworkLab(t, l)
		lab.BlockTurn()
		p := startLabPair(l, lab, lab.Site("alice", HomeRouter), lab.Site("bob", HomeRouter))
		from := l.StreamOpened(p.b)
		_, ok := p.a.Log.WaitFor(0, 90*time.Second, PeerState(2, "Connected"))
		result(l, "TURN blocked, home routers: connected %v, events offerer: %s", ok, events(p.a, 2, 0, from))
	})
	t.Run("UDP blocked, symmetric both", func(t *testing.T) {
		// A firewall that lets only TCP out: TURN over TCP is the only way.
		l := NewLobby(t)
		lab := NewNetworkLab(t, l)
		lab.BlockTurn("udp")
		p := connectLabPair(t, l, lab, lab.Site("alice", Symmetric), lab.Site("bob", Symmetric))
		traffic := l.Measure(5 * time.Second)
		result(l, "TURN UDP blocked, symmetric both: link up %s / %s, attempts %d, pairs %s, 1<-2 %s",
			p.upA.Round(10*time.Millisecond), p.upB.Round(10*time.Millisecond),
			count(p.a, "attempt.gathering", 2, 0), p.pairs(), traffic["1<-2"])
		if p.upA > 15*time.Second {
			t.Errorf("link up after %s", p.upA)
		}
	})
	t.Run("symmetric both", func(t *testing.T) {
		l := NewLobby(t)
		lab := NewNetworkLab(t, l)
		lab.BlockTurn()
		p := startLabPair(l, lab, lab.Site("alice", Symmetric), lab.Site("bob", Symmetric))
		from := l.StreamOpened(p.b)
		_, ok := p.a.Log.WaitFor(0, 90*time.Second, PeerState(2, "Connected"))
		result(l, "TURN blocked, symmetric both: connected %v, attempts %d in 90 s, events offerer: %s", ok,
			count(p.a, "attempt.gathering", 2, 0), events(p.a, 2, 0, from))
		if ok {
			t.Errorf("connected without TURN between two symmetric NATs: %s", events(p.a, 2, 0, from))
		}
		if !p.a.Running() || !p.b.Running() {
			t.Errorf("an adapter exited")
		}
	})
}

// A far-away player: high round trip on its uplink (which its signalling crosses as well, the proxies are on the
// lab's internet), plus extra signalling latency at the icebreaker.
func TestLabFarAway(t *testing.T) {
	for _, tc := range []struct {
		rtt, signalling time.Duration
	}{
		{300 * time.Millisecond, 0},
		{600 * time.Millisecond, 0},
		{600 * time.Millisecond, 1500 * time.Millisecond},
		{600 * time.Millisecond, 3 * time.Second},
	} {
		t.Run(fmt.Sprintf("rtt %s signalling %s", tc.rtt, tc.signalling), func(t *testing.T) {
			l := NewLobby(t)
			lab := NewNetworkLab(t, l)
			alice := lab.Site("alice", HomeRouter)
			bob := lab.Site("bob", HomeRouter)
			bob.Impair(Impairment{RoundTrip: tc.rtt})
			slow := func(_, b *PlayerOptions) {
				b.Signalling = func(p *SignallingProxy) {
					p.SetDeliveryDelay(tc.signalling)
					p.SetPostDelay(tc.signalling)
				}
			}
			p := connectLabPair(t, l, lab, alice, bob, slow)
			traffic := l.Measure(10 * time.Second)
			s := traffic["1<-2"]
			result(l, "far away rtt %s signalling %s: link up %s / %s, attempts %d, pairs %s, latency avg %s, "+
				"lost %d, maxGap %s", tc.rtt, tc.signalling, p.upA.Round(10*time.Millisecond),
				p.upB.Round(10*time.Millisecond), count(p.a, "attempt.gathering", 2, 0), p.pairs(),
				s.LatencyAvg.Round(time.Millisecond), s.Lost, s.MaxGap.Round(time.Millisecond))
			if p.notDirect() {
				t.Errorf("not direct (%s)", p.pairs())
			}
		})
	}
}

// Players with many network adapters (VirtualBox, VMware, Hyper-V, Docker), each with a private address nothing
// answers on. The Java adapter's checklist filled with host pairs from ~10 addresses on, and its first attempt
// always failed (its finding 13).
func TestLabVirtualAdapters(t *testing.T) {
	for _, n := range []int{0, 8, 16} {
		t.Run(fmt.Sprintf("%d each", n), func(t *testing.T) {
			l := NewLobby(t)
			lab := NewNetworkLab(t, l)
			alice, bob := lab.Site("alice", HomeRouter), lab.Site("bob", HomeRouter)
			alice.AddVirtualAdapters(n)
			bob.AddVirtualAdapters(n)
			p := connectLabPair(t, l, lab, alice, bob)
			sent := p.a.Log.Find(0, Lifecycle("attempt.candidates_sent", 2))
			candidates := 0.0
			if len(sent) > 0 {
				candidates, _ = sent[0].Fields["candidates"].(float64)
			}
			result(l, "virtual adapters %d each: link up %s / %s, attempts %d, offer with %d candidates, pairs %s",
				n, p.upA.Round(10*time.Millisecond), p.upB.Round(10*time.Millisecond),
				count(p.a, "attempt.gathering", 2, 0), int(candidates), p.pairs())
			if p.upA > 15*time.Second {
				t.Errorf("link up after %s with %d virtual adapters each", p.upA, n)
			}
			if p.notDirect() {
				t.Errorf("not direct (%s)", p.pairs())
			}
		})
	}
}
