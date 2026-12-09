//go:build integration

package it

import (
	"faf-pioneer/gpgnet"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// runsRoot holds one directory per test run: it/.runs/<Test>/<timestamp>/ with every adapter's log, the lobby's
// own timeline (lobby.log) and result.txt. Failed runs stay; of the passed ones, the last 3 per test are kept.
// PIONEER_IT_RUNS overrides the location.
func runsRoot() string {
	if dir := os.Getenv("PIONEER_IT_RUNS"); dir != "" {
		return dir
	}
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), ".runs")
}

const keepPassedRuns = 3

// Every lobby gets its own game id, unique across runs against the same icebreaker, so leftover adapters or
// subscriptions of an earlier run never see this run's events.
var nextGameID atomic.Uint64

func init() {
	// Random, so runs that share an icebreaker (e.g. two started in the same second) do not collide either.
	nextGameID.Store(1_000_000_000 + rand.Uint64N(1_000_000_000))
}

// Lobby is one game: it plays the lobby server's part (who hosts, who joins, who connects to whom) and owns the
// players' processes for the duration of a test.
type Lobby struct {
	GameID uint64
	Dir    string

	t       testing.TB
	started time.Time

	mu      sync.Mutex
	players map[uint]*Player
	host    *Player
	joined  []*Player // in the game, in join order (host first)
	journal *os.File
	// afterClose runs once the players are gone, before the result is written (e.g. tearing down the network lab).
	afterClose []func()
}

func NewLobby(t testing.TB) *Lobby {
	t.Helper()
	name := strings.ReplaceAll(t.Name(), "/", "_")
	dir := filepath.Join(runsRoot(), name, time.Now().Format("20060102-150405.000"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	journal, err := os.Create(filepath.Join(dir, "lobby.log"))
	if err != nil {
		t.Fatal(err)
	}
	l := &Lobby{
		GameID:  nextGameID.Add(1),
		Dir:     dir,
		t:       t,
		started: time.Now(),
		players: map[uint]*Player{},
		journal: journal,
	}
	l.Note("game %d, logs in %s", l.GameID, dir)
	t.Cleanup(l.close)
	return l
}

// Note writes a line to the lobby's timeline (lobby.log) and the test log.
func (l *Lobby) Note(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	elapsed := time.Since(l.started).Seconds()
	_, _ = fmt.Fprintf(l.journal, "%s +%7.3fs %s\n", time.Now().UTC().Format("15:04:05.000"), elapsed, line)
	l.t.Logf("+%.3fs %s", elapsed, line)
}

// AfterClose runs f when the lobby closes, after its players have been killed.
func (l *Lobby) AfterClose(f func()) {
	l.mu.Lock()
	l.afterClose = append(l.afterClose, f)
	l.mu.Unlock()
}

// Player starts a player: proxy, client stand-in, adapter and game, up to the game sitting in its lobby.
func (l *Lobby) Player(uid uint, opts ...PlayerOptions) *Player {
	l.t.Helper()
	p := &Player{UID: uid, Login: fmt.Sprintf("player%d", uid), lobby: l, Log: newAdapterLog()}
	if len(opts) > 0 {
		p.opts = opts[0]
	}
	listener, err := p.Host().SignallingListener()
	if err != nil {
		l.t.Fatal(err)
	}
	proxy, err := NewSignallingProxyOn(listener, stack.APIRoot)
	if err != nil {
		l.t.Fatal(err)
	}
	proxy.SetIceServerURLs(p.Host().IceServerURL)
	p.Proxy = proxy
	if p.opts.Signalling != nil {
		p.opts.Signalling(proxy)
	}
	l.mu.Lock()
	l.players[uid] = p
	l.mu.Unlock()
	if err := p.start(); err != nil {
		l.t.Fatalf("starting %s: %v", p, err)
	}
	l.Note("%s started (adapter, client, game in lobby)", p)
	return p
}

// Players starts several players with the same options.
func (l *Lobby) Players(uids ...uint) []*Player {
	players := make([]*Player, len(uids))
	for i, uid := range uids {
		players[i] = l.Player(uid)
	}
	return players
}

func (l *Lobby) send(to *Player, msg gpgnet.Message) {
	l.t.Helper()
	if err := to.Client.Send(msg); err != nil {
		l.t.Fatalf("sending %s to %s: %v", msg.GetCommand(), to, err)
	}
}

// Host makes p the host of the game.
func (l *Lobby) Host(p *Player) {
	l.t.Helper()
	l.send(p, gpgnet.NewHostGameMessage("SCMP_001"))
	l.mu.Lock()
	l.host = p
	l.joined = []*Player{p}
	l.mu.Unlock()
	l.Note("%s hosts", p)
}

// Join lets p join the game, as the lobby server does: p is told to join the host and to connect to everyone
// else in the game, and everyone in the game is told to connect to p.
func (l *Lobby) Join(p *Player) {
	l.t.Helper()
	l.mu.Lock()
	host, others := l.host, append([]*Player(nil), l.joined...)
	l.mu.Unlock()
	if host == nil {
		l.t.Fatal("Join before Host")
	}
	// The address is FA's real one in production; the adapter swaps in its own local port anyway.
	l.send(p, gpgnet.NewJoinGameMessage(host.Login, int32(host.UID), "127.0.0.1:6112"))
	l.send(host, gpgnet.NewConnectToPeerMessage(p.Login, int32(p.UID), "127.0.0.1:6112"))
	for _, q := range others {
		if q == host {
			continue
		}
		l.send(p, gpgnet.NewConnectToPeerMessage(q.Login, int32(q.UID), "127.0.0.1:6112"))
		l.send(q, gpgnet.NewConnectToPeerMessage(p.Login, int32(p.UID), "127.0.0.1:6112"))
	}
	l.mu.Lock()
	l.joined = append(l.joined, p)
	l.mu.Unlock()
	l.Note("%s joins", p)
}

// Leave tells everyone else in the game that p is gone (DisconnectFromPeer), as the lobby server does when a
// player leaves. It does not stop p's processes: use Quit or Kill for that.
func (l *Lobby) Leave(p *Player) {
	l.t.Helper()
	l.mu.Lock()
	var rest []*Player
	for _, q := range l.joined {
		if q != p {
			rest = append(rest, q)
		}
	}
	l.joined = rest
	l.mu.Unlock()
	for _, q := range rest {
		if q.Running() {
			l.send(q, gpgnet.NewDisconnectFromPeerMessage(int32(p.UID)))
		}
	}
	l.Note("%s leaves", p)
}

// Joined returns the players in the game.
func (l *Lobby) Joined() []*Player {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*Player(nil), l.joined...)
}

// WaitMesh waits until every player in the game receives game data from every other one (n datagrams each,
// counted from now), and returns how long that took.
func (l *Lobby) WaitMesh(timeout time.Duration) time.Duration {
	l.t.Helper()
	d, err := l.waitMesh(timeout, 5)
	if err != nil {
		l.t.Fatal(err)
	}
	return d
}

func (l *Lobby) waitMesh(timeout time.Duration, n int64) (time.Duration, error) {
	start := time.Now()
	players := l.Joined()
	for _, p := range players {
		p.Game.ResetWindow()
	}
	deadline := start.Add(timeout)
	var missing []string
	for _, a := range players {
		for _, b := range players {
			if a == b {
				continue
			}
			if err := a.Game.WaitReceiving(b.UID, n, time.Until(deadline)); err != nil {
				missing = append(missing, fmt.Sprintf("%d<-%d", a.UID, b.UID))
			}
		}
	}
	if len(missing) > 0 {
		return 0, fmt.Errorf("no full mesh within %s, missing links (receiver<-sender): %s",
			timeout, strings.Join(missing, " "))
	}
	took := time.Since(start)
	l.Note("full mesh of %d players after %s", len(players), took.Round(10*time.Millisecond))
	return took, nil
}

// Measure lets the game run for d and returns, per link (receiver<-sender), what arrived in that time.
func (l *Lobby) Measure(d time.Duration) map[string]PeerTraffic {
	players := l.Joined()
	for _, p := range players {
		p.Game.ResetWindow()
	}
	time.Sleep(d)
	result := map[string]PeerTraffic{}
	var lines []string
	for _, a := range players {
		for _, b := range players {
			if a == b {
				continue
			}
			key := fmt.Sprintf("%d<-%d", a.UID, b.UID)
			result[key] = a.Game.Traffic(b.UID)
			lines = append(lines, fmt.Sprintf("  %s %s", key, result[key]))
		}
	}
	sort.Strings(lines)
	l.Note("traffic over %s:\n%s", d, strings.Join(lines, "\n"))
	return result
}

// AssertSmooth lets the game run for d and fails on any link that lost data, had a gap longer than maxGap or
// delivered from the wrong address.
func (l *Lobby) AssertSmooth(d, maxGap time.Duration) {
	l.t.Helper()
	for link, s := range l.Measure(d) {
		if s.Received == 0 {
			l.t.Errorf("link %s: nothing received", link)
			continue
		}
		if s.Lost > 0 || s.MaxGap > maxGap || s.WrongSource > 0 {
			l.t.Errorf("link %s not smooth: %s", link, s)
		}
	}
}

// StreamOpened returns when p's adapter last opened its icebreaker event stream (from its log).
func (l *Lobby) StreamOpened(p *Player) time.Time {
	l.t.Helper()
	found := p.Log.Find(0, Lifecycle("signalling.open"))
	if len(found) == 0 {
		l.t.Fatalf("%s never opened its event stream", p)
	}
	return found[len(found)-1].Time
}

// LinkUp waits until p's adapter reports the link to remote as connected after from, and returns how long after
// from that was (by the adapter's own log time). ICE starts as soon as the icebreaker tells the players about each
// other, before the lobby server does, so this is the measure of signalling and ICE; WaitMesh measures game data.
func (l *Lobby) LinkUp(p *Player, remote uint, from time.Time, timeout time.Duration) time.Duration {
	l.t.Helper()
	match := PeerState(remote, "Connected")
	e, ok := p.Log.WaitFor(0, timeout, func(e LogEntry) bool { return match(e) && !e.Time.Before(from) })
	if !ok {
		l.t.Fatalf("%s: no connected link to %d within %s", p, remote, timeout)
	}
	took := e.Time.Sub(from)
	l.Note("%s: link to %d up %s after %s", p, remote, took.Round(10*time.Millisecond), from.Format("15:04:05.000"))
	return took
}

// SelectedPair returns the candidate types (local, remote) of the pair the adapter of p last selected for remote.
func (l *Lobby) SelectedPair(p *Player, remote uint) (string, string, bool) {
	found := p.Log.Find(0, Lifecycle("peer.selected_pair", remote))
	if len(found) == 0 {
		return "", "", false
	}
	last := found[len(found)-1]
	return last.Str("localType"), last.Str("remoteType"), true
}

func (l *Lobby) close() {
	l.mu.Lock()
	players := make([]*Player, 0, len(l.players))
	for _, p := range l.players {
		players = append(players, p)
	}
	l.mu.Unlock()
	for _, p := range players {
		p.Kill()
		p.Proxy.Close()
	}
	for i := len(l.afterClose) - 1; i >= 0; i-- {
		l.afterClose[i]()
	}

	result := "PASSED\n"
	if l.t.Failed() {
		result = "FAILED\n"
		l.t.Logf("logs of this run: %s", l.Dir)
	}
	_ = os.WriteFile(filepath.Join(l.Dir, "result.txt"), []byte(result), 0o644)
	_ = l.journal.Close()
	pruneRuns(filepath.Dir(l.Dir))
}

// pruneRuns keeps the last keepPassedRuns passed runs of a test, and every failed one.
func pruneRuns(testDir string) {
	entries, err := os.ReadDir(testDir)
	if err != nil {
		return
	}
	var passed []string
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(testDir, e.Name(), "result.txt"))
		if err == nil && strings.HasPrefix(string(data), "PASSED") {
			passed = append(passed, e.Name())
		}
	}
	sort.Strings(passed)
	for len(passed) > keepPassedRuns {
		_ = os.RemoveAll(filepath.Join(testDir, passed[0]))
		passed = passed[1:]
	}
}

// knownIssue marks a test that reproduces an open finding (FINDINGS-integration-tests.md). It is skipped unless
// PIONEER_IT_KNOWN_ISSUES=1, so a run shows whether something else broke, and the reproductions can still be run
// on purpose, e.g. to check a fix.
func knownIssue(t testing.TB, finding string) {
	t.Helper()
	if os.Getenv("PIONEER_IT_KNOWN_ISSUES") != "1" {
		t.Skipf("reproduces open finding %s; set PIONEER_IT_KNOWN_ISSUES=1 to run it", finding)
	}
}
