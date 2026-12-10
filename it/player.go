//go:build integration

package it

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"time"
)

// LogEntry is one line of the adapter's JSON log.
type LogEntry struct {
	Time   time.Time
	Level  string
	Msg    string
	Fields map[string]any
	Raw    string
}

func (e LogEntry) Lifecycle() string { s, _ := e.Fields["lifecycle"].(string); return s }

func (e LogEntry) Str(key string) string { s, _ := e.Fields[key].(string); return s }

func (e LogEntry) Uint(key string) (uint, bool) {
	f, ok := e.Fields[key].(float64)
	return uint(f), ok
}

// AdapterLog collects an adapter's log lines as they arrive, across restarts of the adapter.
type AdapterLog struct {
	mu      sync.Mutex
	entries []LogEntry
	changed chan struct{}
}

func newAdapterLog() *AdapterLog { return &AdapterLog{changed: make(chan struct{})} }

func (l *AdapterLog) add(line string, out io.Writer) {
	_, _ = io.WriteString(out, line+"\n")
	var fields map[string]any
	if json.Unmarshal([]byte(line), &fields) != nil {
		fields = map[string]any{}
	}
	e := LogEntry{Fields: fields, Raw: line}
	e.Level, _ = fields["level"].(string)
	e.Msg, _ = fields["msg"].(string)
	if ts, ok := fields["time"].(string); ok {
		e.Time, _ = time.Parse(time.RFC3339Nano, ts)
	}
	l.mu.Lock()
	l.entries = append(l.entries, e)
	close(l.changed)
	l.changed = make(chan struct{})
	l.mu.Unlock()
}

// Mark returns a position in the log; pass it as "since" to only look at what comes after it.
func (l *AdapterLog) Mark() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

// Find returns the entries after since that match.
func (l *AdapterLog) Find(since int, match func(LogEntry) bool) []LogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	var found []LogEntry
	for _, e := range l.entries[min(since, len(l.entries)):] {
		if match(e) {
			found = append(found, e)
		}
	}
	return found
}

// WaitFor waits for the first entry after since that matches.
func (l *AdapterLog) WaitFor(since int, timeout time.Duration, match func(LogEntry) bool) (LogEntry, bool) {
	deadline := time.After(timeout)
	for {
		l.mu.Lock()
		for i := min(since, len(l.entries)); i < len(l.entries); i++ {
			if match(l.entries[i]) {
				e := l.entries[i]
				l.mu.Unlock()
				return e, true
			}
		}
		since = len(l.entries)
		changed := l.changed
		l.mu.Unlock()
		select {
		case <-changed:
		case <-deadline:
			return LogEntry{}, false
		}
	}
}

// Lifecycle matches entries of one lifecycle event (docs/observability.md), optionally about one remote player.
func Lifecycle(name string, remote ...uint) func(LogEntry) bool {
	return func(e LogEntry) bool {
		if e.Lifecycle() != name {
			return false
		}
		if len(remote) == 0 {
			return true
		}
		id, ok := e.Uint("remotePlayerId")
		return ok && id == remote[0]
	}
}

// PeerState matches a peer.state event with the given ICE state about the remote player.
func PeerState(remote uint, state string) func(LogEntry) bool {
	match := Lifecycle("peer.state", remote)
	return func(e LogEntry) bool { return match(e) && e.Str("state") == state }
}

// PlayerOptions change how a player is started.
type PlayerOptions struct {
	ForceRelay bool
	Traffic    GameTraffic
	LogLevel   int // the adapter's --log-level: -1 trace, 0 info (default)

	// GameBoot is how long the game takes to start after the adapter's event stream is open. FA needs several
	// seconds; DefaultGameBoot is shorter but long enough for the icebreaker to attach the stream's subscription.
	// NoGameBoot starts the game at once (the game may reach the lobby before the adapter listens for events).
	GameBoot time.Duration

	// AllInterfaces lets the adapter gather host candidates on every interface, as in production. By default the
	// tests pass --host-candidate-networks=127.0.0.0/8: with all players on one machine, the addresses of the
	// real interfaces (several IPv6 ones per interface, VPNs, ...) make links depend on the machine running the
	// tests (see FINDINGS-integration-tests.md, F3).
	AllInterfaces bool

	// Signalling, if set, configures the player's signalling proxy before the adapter starts, so faults apply
	// from the first event on.
	Signalling func(*SignallingProxy)

	// Host is the machine the player runs on: LocalHost by default, a site of the network lab (netlab.go).
	Host Host
}

const (
	DefaultGameBoot = 1500 * time.Millisecond
	NoGameBoot      = -1
)

// Player is one player's machine: the signalling proxy in front of the icebreaker, the FAF client stand-in, the
// adapter process and the mock game.
type Player struct {
	UID   uint
	Login string

	Proxy  *SignallingProxy
	Client *ClientStandIn
	Game   *MockGame
	Log    *AdapterLog

	lobby      *Lobby
	opts       PlayerOptions
	gpgNetPort int
	cmd        *exec.Cmd
	exited     chan struct{}
	run        int
	journals   []*os.File
}

// logLevel is the option's, or PIONEER_IT_LOG_LEVEL (-1 for trace) when the option is left at its default.
func (p *Player) logLevel() int {
	if p.opts.LogLevel == 0 {
		if level, err := strconv.Atoi(os.Getenv("PIONEER_IT_LOG_LEVEL")); err == nil {
			return level
		}
	}
	return p.opts.LogLevel
}

func (p *Player) String() string { return fmt.Sprintf("player %d", p.UID) }

// Host is the machine the player runs on.
func (p *Player) Host() Host {
	if p.opts.Host != nil {
		return p.opts.Host
	}
	return LocalHost
}

// start launches the client stand-in, the adapter and the game, in the order the FAF client does, and waits until
// the game sits in the lobby.
func (p *Player) start() error {
	p.run++
	token, err := MintToken(p.UID, p.lobby.GameID)
	if err != nil {
		return err
	}
	if p.Client, err = StartClientStandIn(p.Host(), p.UID, p.Login); err != nil {
		return err
	}
	if p.gpgNetPort, err = freeTCPPort(p.Host()); err != nil {
		return err
	}

	args := []string{
		"--user-id", strconv.FormatUint(uint64(p.UID), 10),
		"--user-name", p.Login,
		"--game-id", strconv.FormatUint(p.lobby.GameID, 10),
		"--access-token", token,
		"--api-root", p.Proxy.URL,
		"--gpgnet-port", strconv.Itoa(p.gpgNetPort),
		"--gpgnet-client-port", strconv.Itoa(p.Client.Port),
		"--log-path", filepath.Join(p.lobby.Dir, "adapter-files"),
		"--log-level", strconv.Itoa(p.logLevel()),
	}
	if p.opts.ForceRelay {
		args = append(args, "--force-turn-relay")
	}
	if !p.opts.AllInterfaces {
		args = append(args, "--host-candidate-networks", "127.0.0.0/8")
	}

	name := fmt.Sprintf("adapter-%d", p.UID)
	if p.run > 1 {
		name = fmt.Sprintf("adapter-%d-run%d", p.UID, p.run)
	}
	out, err := os.Create(filepath.Join(p.lobby.Dir, name+".log"))
	if err != nil {
		return err
	}
	logMark := p.Log.Mark()
	cmd := p.Host().Command(adapterBinary, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("cannot start the adapter of %s: %w", p, err)
	}
	p.cmd = cmd
	p.exited = make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 1<<20), 1<<20)
		for scanner.Scan() {
			p.Log.add(scanner.Text(), out)
		}
		_ = cmd.Wait()
		_, _ = fmt.Fprintf(out, "### adapter exited: %v\n", cmd.ProcessState)
		_ = out.Close()
		close(p.exited)
	}()

	if err := p.Client.WaitConnected(20 * time.Second); err != nil {
		return err
	}
	if boot := p.opts.GameBoot; boot != NoGameBoot {
		if boot == 0 {
			boot = DefaultGameBoot
		}
		if _, ok := p.Log.WaitFor(logMark, 20*time.Second, Lifecycle("signalling.open")); !ok {
			return fmt.Errorf("the adapter of %s did not open its event stream within 20 s", p)
		}
		time.Sleep(boot)
	}
	traffic := p.opts.Traffic
	if traffic.Interval == 0 {
		traffic = DefaultTraffic
	}
	journal, err := os.OpenFile(filepath.Join(p.lobby.Dir, fmt.Sprintf("game-%d.log", p.UID)),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	p.journals = append(p.journals, journal)
	_, _ = fmt.Fprintf(journal, "### game run %d, adapter GPGNet port %d\n", p.run, p.gpgNetPort)
	if p.Game, err = StartMockGame(p.Host(), p.UID, p.Login, p.gpgNetPort, traffic, journal); err != nil {
		return err
	}
	return p.Game.WaitState("Lobby", 15*time.Second)
}

// Running reports whether the adapter process is still running.
func (p *Player) Running() bool {
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

// WaitExit waits for the adapter process to end.
func (p *Player) WaitExit(timeout time.Duration) bool {
	select {
	case <-p.exited:
		return true
	case <-time.After(timeout):
		return false
	}
}

// Kill ends the player's adapter, game and client at once, as a crash or a power cut would: nothing is said to
// anyone, the icebreaker gets no closing event.
func (p *Player) Kill() {
	if p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
		p.WaitExit(10 * time.Second)
	}
	if p.Game != nil {
		p.Game.Close()
	}
	if p.Client != nil {
		p.Client.Close()
	}
	for _, j := range p.journals {
		_ = j.Close()
	}
	p.journals = nil
}

// Quit ends the player the way the FAF client does when the game closes: the game disconnects, the adapter
// notices and exits on its own (sending its closing event).
func (p *Player) Quit() {
	if p.Game != nil {
		p.Game.Close()
	}
	if !p.WaitExit(10*time.Second) && p.cmd != nil && p.cmd.Process != nil {
		p.lobby.t.Logf("%s: adapter did not exit within 10 s after its game closed, killing it", p)
	}
	p.Kill()
}

// Restart starts the player anew after Kill or Quit: new client, adapter and game, same proxy and log.
func (p *Player) Restart() error {
	return p.start()
}

func freeTCPPort(host Host) (int, error) {
	l, err := host.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// adapterBinary is built once per test run, in TestMain.
var adapterBinary string

func buildAdapter(dir string) (string, error) {
	out := filepath.Join(dir, "faf-adapter")
	if runtime.GOOS == "windows" {
		out += ".exe"
	}
	_, file, _, _ := runtime.Caller(0)
	repo := filepath.Dir(filepath.Dir(file))
	cmd := exec.Command("go", "build", "-o", out, "./cmd/faf-adapter")
	cmd.Dir = repo
	if output, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("building the adapter failed: %w\n%s", err, output)
	}
	return out, nil
}
