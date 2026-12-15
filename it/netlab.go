//go:build integration && netlab && linux

package it

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
	"testing"
	"time"
)

// NetworkLab is a small internet built from Linux network namespaces, for adapters that have to connect the way
// players do: from behind home routers, symmetric and carrier-grade NATs, over links with latency, loss and
// outages, through a TURN server that is the only one they can reach. A port of the Java adapter's NetworkLab.
//
// The internet is a bridge in namespace pl-inet on 203.0.113.0/24 (a documentation range, which ICE treats as
// public). On it:
//
//   - 203.0.113.1 is the bridge itself: the players' signalling proxies listen there (Host.SignallingListener). The
//     proxies run in the test process and reach the icebreaker from the test process's own network, so the
//     icebreaker never sees the lab; only the players' adapters live in it.
//   - 203.0.113.2 is coturn in pl-turn, with the shared secret of the TURN server registered with the icebreaker
//     (compose.yaml). The proxies rewrite the ICE server URLs of the session to it, so the credentials the icebreaker
//     derives work there.
//   - Every Site holds one public address, 203.0.113.(10+n): itself if public, else its outermost NAT router.
//
// A site's adapter, game and FAF client stand-in run in the site's namespace (pl-<name>) and talk over its loopback:
// the adapter through `ip netns exec`, the in-process game and client through sockets opened inside the namespace
// (inNetns). Nothing routes between private networks, so a player behind NAT is reachable only through what its
// NATs let back in. IPv4 only; no DNS.
//
// Needs root on Linux with ip, tc, iptables and coturn: the container of it/netlab/run.sh, which sets
// PIONEER_IT_NETLAB=1. Only one lab exists at a time (fixed names): lab tests must not run in parallel.
type NetworkLab struct {
	t   testing.TB
	dir string

	mu         sync.Mutex
	commandLog *os.File
	sites      []*Site
	turnUplink *Uplink
	turn       *exec.Cmd
	turnLog    *os.File
	turnDone   chan struct{}
	captures   []*exec.Cmd
}

const (
	labPrefix   = "pl-"
	labInternet = labPrefix + "inet"
	labTurn     = labPrefix + "turn"
	labBridge   = "inet0"

	// LabSignallingIP is where the players' signalling proxies listen.
	LabSignallingIP = "203.0.113.1"
	// LabTurnIP is the lab's STUN/TURN server (coturn).
	LabTurnIP   = "203.0.113.2"
	labTurnPort = 3478
	// labTurnSecret is the preshared key of the TURN server registered with the icebreaker (compose.yaml).
	labTurnSecret = "banana"

	labCommandTimeout = 30 * time.Second
)

// Nat is one NAT a site sits behind.
type Nat int

const (
	// HomeRouter maps endpoint-independently (one public port per local port, whoever it talks to), lets only
	// answers back in and drops unsolicited packets. Hole punching works between two of these.
	HomeRouter Nat = iota
	// Symmetric maps endpoint-dependently (a new public port per remote address and port), as some mobile and
	// carrier networks do. Hole punching to anything but a public peer or a full cone fails: it needs TURN.
	Symmetric
	// FullCone lets everything in once a port is mapped (a home router's "exposed host"/DMZ setting).
	FullCone
	// CarrierGrade is a carrier's NAT (RFC 6598): the device behind it gets an address from 100.64.0.0/10. It maps
	// like a HomeRouter, as RFC 6888 asks.
	CarrierGrade
)

func (n Nat) String() string {
	return [...]string{"home router", "symmetric", "full cone", "CGNAT"}[n]
}

// Impairment is what an uplink does to traffic in one direction: delay (half the round trip), jitter and loss.
type Impairment struct {
	RoundTrip   time.Duration
	Jitter      time.Duration
	LossPercent float64
}

func (i Impairment) String() string {
	return fmt.Sprintf("rtt %s jitter %s loss %.1f%%", i.RoundTrip, i.Jitter, i.LossPercent)
}

func (i Impairment) netem() []string {
	args := []string{"netem"}
	if i.RoundTrip > 0 {
		args = append(args, "delay", fmt.Sprintf("%dms", (i.RoundTrip/2).Milliseconds()))
		if i.Jitter > 0 {
			args = append(args, fmt.Sprintf("%dms", (i.Jitter/2).Milliseconds()))
		}
	}
	if i.LossPercent > 0 {
		args = append(args, "loss", fmt.Sprintf("%.2f%%", i.LossPercent))
	}
	if len(args) > 1 {
		// netem's default queue (1000 packets) overflows at 600 ms delay with a full lobby's traffic.
		args = append(args, "limit", "100000")
	}
	return args
}

// Direction is a direction of traffic on an Uplink, seen from the site.
type Direction int

const (
	Upload Direction = iota
	Download
)

var bothDirections = []Direction{Upload, Download}

// NewNetworkLab builds the lab's internet and starts its TURN server. It is torn down when the lobby closes, after
// the players. Skips the test outside the lab container.
func NewNetworkLab(t testing.TB, l *Lobby) *NetworkLab {
	t.Helper()
	if os.Getenv("PIONEER_IT_NETLAB") != "1" || os.Geteuid() != 0 {
		t.Skip("needs the network lab container (it/netlab/run.sh), which runs as root and sets PIONEER_IT_NETLAB=1")
	}
	log, err := os.Create(filepath.Join(l.Dir, "network-lab-commands.log"))
	if err != nil {
		t.Fatal(err)
	}
	lab := &NetworkLab{t: t, dir: l.Dir, commandLog: log}
	lab.removeLeftovers()
	l.AfterClose(lab.close)
	if err := lab.buildInternet(); err != nil {
		t.Fatalf("building the lab's internet: %v", err)
	}
	if err := lab.startTurnServer(); err != nil {
		t.Fatalf("starting the lab's TURN server: %v", err)
	}
	if os.Getenv("PIONEER_IT_LAB_CAPTURE") == "1" {
		lab.Capture(labTurn, "any")
	}
	return lab
}

// Capture records the packets on device of namespace ns to <run dir>/<ns>.pcap until the lab closes.
func (lab *NetworkLab) Capture(ns, device string) {
	cmd := exec.Command("ip", "netns", "exec", ns, "tcpdump", "-n", "-q", "-i", device,
		"-w", filepath.Join(lab.dir, ns+".pcap"))
	if err := cmd.Start(); err != nil {
		lab.t.Logf("cannot capture in %s: %v", ns, err)
		return
	}
	lab.captures = append(lab.captures, cmd)
	time.Sleep(300 * time.Millisecond) // tcpdump needs a moment before it captures
}

func (lab *NetworkLab) buildInternet() error {
	if err := lab.createNamespace(labInternet); err != nil {
		return err
	}
	for _, cmd := range [][]string{
		{"ip", "link", "add", labBridge, "type", "bridge"},
		{"ip", "link", "set", labBridge, "type", "bridge", "mcast_snooping", "0"},
		{"ip", "addr", "add", LabSignallingIP + "/24", "dev", labBridge},
		{"ip", "link", "set", labBridge, "up"},
		// Every uplink's default route points here, and what is not on the lab's internet (private addresses of
		// other players' LANs, which ICE tries as host candidates) is dropped without a word, as on the real
		// internet. Without a route, senders got an error at once: coturn then closed the allocation of a player
		// whose permissions included such an address, which no real TURN server does.
		{"sysctl", "-qw", "net.ipv4.ip_forward=1"},
		{"ip", "route", "add", "blackhole", "default"},
		{"iptables", "-P", "FORWARD", "DROP"},
	} {
		if err := lab.in(labInternet, cmd...); err != nil {
			return err
		}
	}
	if err := lab.createNamespace(labTurn); err != nil {
		return err
	}
	lab.turnUplink = &Uplink{lab: lab, namespace: labTurn, device: "turn0", bridgePort: "turnbr",
		impairments: map[Direction]Impairment{}, cuts: map[Direction]int{}}
	return lab.turnUplink.attach(LabTurnIP)
}

func (lab *NetworkLab) startTurnServer() error {
	out, err := os.OpenFile(filepath.Join(lab.dir, "coturn.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command("ip", "netns", "exec", labTurn, "turnserver", "-n",
		"--listening-ip="+LabTurnIP, "--relay-ip="+LabTurnIP,
		fmt.Sprintf("--listening-port=%d", labTurnPort),
		"--log-file=stdout", "--simple-log", "--verbose", "--no-cli", "--no-tls", "--no-dtls", "--fingerprint",
		"--use-auth-secret", "--static-auth-secret="+labTurnSecret, "--realm=faf.test",
		"--pidfile=/tmp/"+labTurn+".pid", "--min-port=49160", "--max-port=49999")
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		_ = out.Close()
		return err
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	lab.turn, lab.turnLog, lab.turnDone = cmd, out, done

	deadline := time.Now().Add(labCommandTimeout)
	for {
		probe := exec.Command("ip", "netns", "exec", labTurn, "timeout", "2", "turnutils_stunclient",
			"-p", fmt.Sprint(labTurnPort), LabTurnIP)
		if output, err := probe.CombinedOutput(); err == nil {
			return nil
		} else if time.Now().After(deadline) {
			return fmt.Errorf("coturn does not answer STUN at %s:%d: %v\n%s", LabTurnIP, labTurnPort, err, output)
		}
		select {
		case <-done:
			return fmt.Errorf("coturn exited, see coturn.log")
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// TurnUplink is the TURN server's link to the internet, to impair or cut like a site's.
func (lab *NetworkLab) TurnUplink() *Uplink { return lab.turnUplink }

// BlockTurn drops every packet to the TURN server's port over the given protocols (default UDP and TCP), without
// an answer, as a firewall that blocks it would. STUN goes to the same UDP port, so it is blocked with UDP.
func (lab *NetworkLab) BlockTurn(protocols ...string) {
	lab.t.Helper()
	if len(protocols) == 0 {
		protocols = []string{"udp", "tcp"}
	}
	for _, proto := range protocols {
		lab.must(labTurn, "iptables", "-A", "INPUT", "-p", proto, "--dport", fmt.Sprint(labTurnPort), "-j", "DROP")
	}
}

// Site is one player's network: the namespace the player runs in, the NATs between it and the internet, each in a
// namespace of its own, and the uplink of the outermost one. It is the player's Host.
type Site struct {
	lab       *NetworkLab
	name      string
	index     int
	nats      []Nat
	lanPrefix string
	uplink    *Uplink
	lanDevice string

	mu            sync.Mutex
	publicAddress string
	localAddress  string
}

// Site adds a site behind nats, from the inside out (HomeRouter, CarrierGrade is a home router behind a carrier's
// NAT); none for a public address. The player's LAN is 192.168.<n>.0/24 unless it sits directly behind a CGNAT.
func (lab *NetworkLab) Site(name string, nats ...Nat) *Site {
	return lab.SiteOnLan(name, "", nats...)
}

// SiteOnLan is Site with the player's LAN on lanPrefix.0/24 (e.g. "192.168.1"), so several players can have the
// same LAN address, as most do.
func (lab *NetworkLab) SiteOnLan(name, lanPrefix string, nats ...Nat) *Site {
	lab.t.Helper()
	lab.mu.Lock()
	index := len(lab.sites) + 1
	s := &Site{lab: lab, name: name, index: index, nats: nats, lanDevice: "eth0"}
	lab.sites = append(lab.sites, s)
	lab.mu.Unlock()
	if len(nats) > 0 {
		s.lanPrefix = lanPrefix
		if s.lanPrefix == "" {
			s.lanPrefix = s.defaultInsidePrefix(0)
		}
	}
	s.publicAddress = fmt.Sprintf("203.0.113.%d", 10+index)
	s.localAddress = s.publicAddress
	if len(nats) > 0 {
		s.localAddress = s.lanPrefix + ".100"
	}
	s.uplink = &Uplink{lab: lab, namespace: s.outermostNamespace(), device: fmt.Sprintf("s%dup", index),
		bridgePort: fmt.Sprintf("s%dbr", index), impairments: map[Direction]Impairment{}, cuts: map[Direction]int{}}
	if err := s.build(); err != nil {
		lab.t.Fatalf("building site %s: %v", s, err)
	}
	return s
}

// PublicSite adds a machine with a public address.
func (lab *NetworkLab) PublicSite(name string) *Site { return lab.Site(name) }

func (s *Site) String() string {
	if len(s.nats) == 0 {
		return s.name + " (public)"
	}
	kinds := make([]string, len(s.nats))
	for i, n := range s.nats {
		kinds[i] = n.String()
	}
	return s.name + " (" + strings.Join(kinds, " behind ") + ")"
}

// Namespace is the namespace the player's processes run in.
func (s *Site) Namespace() string { return labPrefix + s.name }

// Options are the player options for a player at this site: it runs here and gathers on all its interfaces (the
// site has only its lab interfaces).
func (s *Site) Options() PlayerOptions { return PlayerOptions{Host: s, AllInterfaces: true} }

// Uplink is the link of the outermost NAT, or of the player's machine when it is public.
func (s *Site) Uplink() *Uplink { return s.uplink }

func (s *Site) PublicAddress() string { s.mu.Lock(); defer s.mu.Unlock(); return s.publicAddress }
func (s *Site) LocalAddress() string  { s.mu.Lock(); defer s.mu.Unlock(); return s.localAddress }

func (s *Site) routerNamespace(layer int) string { return fmt.Sprintf("%s-n%d", s.Namespace(), layer) }

func (s *Site) outermostNamespace() string {
	if len(s.nats) == 0 {
		return s.Namespace()
	}
	return s.routerNamespace(len(s.nats) - 1)
}

func (s *Site) insidePrefix(layer int) string {
	if layer == 0 {
		return s.lanPrefix
	}
	return s.defaultInsidePrefix(layer)
}

func (s *Site) defaultInsidePrefix(layer int) string {
	if s.nats[layer] == CarrierGrade {
		return fmt.Sprintf("100.64.%d", s.index)
	}
	if layer == 0 {
		return fmt.Sprintf("192.168.%d", s.index)
	}
	return fmt.Sprintf("10.%d.%d", s.index, layer)
}

func (s *Site) insideDeviceAddress(layer int) string {
	if layer == 0 {
		return s.insidePrefix(0) + ".100"
	}
	return s.insidePrefix(layer) + ".2"
}

func (s *Site) build() error {
	lab := s.lab
	if err := lab.createNamespace(s.Namespace()); err != nil {
		return err
	}
	for layer := range s.nats {
		if err := lab.createNamespace(s.routerNamespace(layer)); err != nil {
			return err
		}
	}
	if err := s.uplink.attach(s.publicAddress); err != nil {
		return err
	}
	for layer, nat := range s.nats {
		router := s.routerNamespace(layer)
		inside := fmt.Sprintf("s%dr%d", s.index, layer)
		outside := s.uplink.device
		if layer < len(s.nats)-1 {
			outside = fmt.Sprintf("s%do%d", s.index, layer)
		}
		insideNamespace, insideDevice := s.Namespace(), s.lanDevice
		if layer > 0 {
			insideNamespace, insideDevice = s.routerNamespace(layer-1), fmt.Sprintf("s%do%d", s.index, layer-1)
		}
		prefix := s.insidePrefix(layer)
		if err := lab.run("ip", "link", "add", inside, "netns", router, "type", "veth",
			"peer", "name", insideDevice, "netns", insideNamespace); err != nil {
			return err
		}
		for _, c := range []struct {
			ns  string
			cmd []string
		}{
			{router, []string{"ip", "addr", "add", prefix + ".1/24", "dev", inside}},
			{router, []string{"ip", "link", "set", inside, "up"}},
			{insideNamespace, []string{"ip", "addr", "add", s.insideDeviceAddress(layer) + "/24", "dev", insideDevice}},
			{insideNamespace, []string{"ip", "link", "set", insideDevice, "up"}},
			{insideNamespace, []string{"ip", "route", "add", "default", "via", prefix + ".1"}},
			// Deleting an address must not take the others on the same network with it.
			{insideNamespace, []string{"sysctl", "-qw", "net.ipv4.conf.all.promote_secondaries=1"}},
		} {
			if err := lab.in(c.ns, c.cmd...); err != nil {
				return err
			}
		}
		if err := s.configureNat(router, nat, inside, outside, s.insideDeviceAddress(layer)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Site) configureNat(router string, nat Nat, inside, outside, insideDevice string) error {
	masquerade := []string{"iptables", "-t", "nat", "-A", "POSTROUTING", "-o", outside, "-j", "MASQUERADE"}
	if nat == Symmetric {
		masquerade = append(masquerade, "--random-fully")
	}
	cmds := [][]string{
		{"sysctl", "-qw", "net.ipv4.ip_forward=1"},
		masquerade,
		{"iptables", "-P", "FORWARD", "DROP"},
		{"iptables", "-A", "FORWARD", "-i", inside, "-o", outside, "-j", "ACCEPT"},
		{"iptables", "-A", "FORWARD", "-i", outside, "-m", "conntrack", "--ctstate", "ESTABLISHED,RELATED", "-j", "ACCEPT"},
	}
	if nat == FullCone {
		cmds = append(cmds,
			[]string{"iptables", "-t", "nat", "-A", "PREROUTING", "-i", outside, "-p", "udp", "-j", "DNAT",
				"--to-destination", insideDevice},
			[]string{"iptables", "-A", "FORWARD", "-i", outside, "-o", inside, "-p", "udp", "-j", "ACCEPT"})
	} else {
		// Dropped before conntrack confirms them, so they leave no entry behind that could change our mapping.
		cmds = append(cmds, []string{"iptables", "-A", "INPUT", "-i", outside, "-m", "conntrack", "--ctstate",
			"NEW,INVALID", "-j", "DROP"})
	}
	for _, c := range cmds {
		if err := s.lab.in(router, c...); err != nil {
			return err
		}
	}
	return nil
}

// Impair, Cut and Restore are shorthands for the uplink's.
func (s *Site) Impair(i Impairment) { s.uplink.Impair(i) }
func (s *Site) Cut()                { s.uplink.Cut() }
func (s *Site) Restore()            { s.uplink.Restore() }

// ChangePublicAddress gives the site a new public address, as after a DSL reconnect: the old one is gone, and the
// outermost NAT forgets the mappings it had on it.
func (s *Site) ChangePublicAddress() string {
	s.lab.t.Helper()
	s.mu.Lock()
	current := s.publicAddress
	next := fmt.Sprintf("203.0.113.%d", 100+s.index)
	if current == next {
		next = fmt.Sprintf("203.0.113.%d", 10+s.index)
	}
	s.mu.Unlock()
	s.replaceAddress(s.outermostNamespace(), s.uplink.device, current, next, "")
	if len(s.nats) > 0 {
		// The router's conntrack entries of the old address would keep translating to it.
		_ = s.lab.in(s.outermostNamespace(), "conntrack", "-F")
	}
	s.mu.Lock()
	s.publicAddress = next
	if len(s.nats) == 0 {
		s.localAddress = next
	}
	s.mu.Unlock()
	return next
}

// ChangeLocalAddress gives the player's machine a new LAN address, as after a new DHCP lease or a switch to another
// access point: sockets bound to the old one are dead. Behind NAT only.
func (s *Site) ChangeLocalAddress() string {
	s.lab.t.Helper()
	if len(s.nats) == 0 {
		s.lab.t.Fatalf("%s is public; use ChangePublicAddress", s)
	}
	if s.nats[0] == FullCone {
		// The NAT next to the LAN (nats are innermost first): its DNAT rule would still send inbound flows to the
		// old address.
		s.lab.t.Fatalf("%s: changing the LAN address behind a full cone is not supported", s)
	}
	s.mu.Lock()
	current := s.localAddress
	next := s.lanPrefix + ".101"
	if current == next {
		next = s.lanPrefix + ".100"
	}
	s.mu.Unlock()
	s.replaceAddress(s.Namespace(), s.lanDevice, current, next, s.lanPrefix+".1")
	s.mu.Lock()
	s.localAddress = next
	s.mu.Unlock()
	return next
}

func (s *Site) replaceAddress(namespace, device, current, next, gateway string) {
	s.lab.must(namespace, "sysctl", "-qw", "net.ipv4.conf."+device+".promote_secondaries=1")
	s.lab.must(namespace, "ip", "addr", "add", next+"/24", "dev", device)
	s.lab.must(namespace, "ip", "addr", "del", current+"/24", "dev", device)
	if gateway != "" {
		s.lab.must(namespace, "ip", "route", "replace", "default", "via", gateway)
	}
}

// AddVirtualAdapters gives the player's machine count more network adapters with private addresses, as VirtualBox,
// VMware, Hyper-V and Docker add them. Nothing answers on them. Call before the player starts.
func (s *Site) AddVirtualAdapters(count int) {
	s.lab.t.Helper()
	kinds := []string{"vboxnet", "docker", "virbr", "vmnet", "veth"}
	for k := 0; k < count; k++ {
		device := fmt.Sprintf("%s%d", kinds[k%len(kinds)], k)
		s.lab.must(s.Namespace(), "ip", "link", "add", device, "type", "dummy")
		s.lab.must(s.Namespace(), "ip", "addr", "add", fmt.Sprintf("172.%d.%d.1/24", 16+k, s.index), "dev", device)
		s.lab.must(s.Namespace(), "ip", "link", "set", device, "up")
	}
}

// Host: the site's processes and sockets.

func (s *Site) Command(name string, args ...string) *exec.Cmd {
	return exec.Command("ip", append([]string{"netns", "exec", s.Namespace(), name}, args...)...)
}

func (s *Site) Listen(network, address string) (net.Listener, error) {
	return inNetns(s.Namespace(), func() (net.Listener, error) { return net.Listen(network, address) })
}

func (s *Site) ListenUDP(network string, address *net.UDPAddr) (*net.UDPConn, error) {
	return inNetns(s.Namespace(), func() (*net.UDPConn, error) { return net.ListenUDP(network, address) })
}

func (s *Site) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	return inNetns(s.Namespace(), func() (net.Conn, error) { return net.DialTimeout(network, address, timeout) })
}

func (s *Site) SignallingListener() (net.Listener, error) {
	return inNetns(labInternet, func() (net.Listener, error) { return net.Listen("tcp", LabSignallingIP+":0") })
}

var iceServerHost = regexp.MustCompile(`^([a-z]+:(?://)?)(\[[^\]]*\]|[^:/?]+)`)

func (s *Site) IceServerURL(url string) string {
	return iceServerHost.ReplaceAllString(url, "${1}"+LabTurnIP)
}

// Uplink is a link to the internet bridge. Each direction has its own impairment and can be cut on its own.
type Uplink struct {
	lab        *NetworkLab
	namespace  string
	device     string
	bridgePort string

	mu          sync.Mutex
	impairments map[Direction]Impairment
	cuts        map[Direction]int
}

func (u *Uplink) attach(address string) error {
	lab := u.lab
	if err := lab.run("ip", "link", "add", u.device, "netns", u.namespace, "type", "veth",
		"peer", "name", u.bridgePort, "netns", labInternet); err != nil {
		return err
	}
	for _, c := range []struct {
		ns  string
		cmd []string
	}{
		{labInternet, []string{"ip", "link", "set", u.bridgePort, "master", labBridge}},
		{labInternet, []string{"ip", "link", "set", u.bridgePort, "up"}},
		{u.namespace, []string{"ip", "addr", "add", address + "/24", "dev", u.device}},
		{u.namespace, []string{"ip", "link", "set", u.device, "up"}},
		{u.namespace, []string{"ip", "route", "add", "default", "via", LabSignallingIP}},
	} {
		if err := lab.in(c.ns, c.cmd...); err != nil {
			return err
		}
	}
	return nil
}

// Impair delays and drops traffic both ways as i says, from now on.
func (u *Uplink) Impair(i Impairment) {
	for _, d := range bothDirections {
		u.ImpairDirection(d, i)
	}
}

// ImpairDirection delays and drops traffic going d as i says, from now on.
func (u *Uplink) ImpairDirection(d Direction, i Impairment) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.impairments[d] = i
	if u.cuts[d] == 0 {
		u.applyQdisc(d, i.netem())
	}
}

// Cut drops everything both ways, as an outage at the provider would; the link itself stays up.
func (u *Uplink) Cut() {
	for _, d := range bothDirections {
		u.CutDirection(d)
	}
}

// CutDirection drops everything going d until the matching RestoreDirection.
func (u *Uplink) CutDirection(d Direction) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.cuts[d]++
	if u.cuts[d] == 1 {
		u.applyQdisc(d, []string{"netem", "loss", "100%"})
	}
}

// Restore ends a Cut.
func (u *Uplink) Restore() {
	for _, d := range bothDirections {
		u.RestoreDirection(d)
	}
}

func (u *Uplink) RestoreDirection(d Direction) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.cuts[d] == 0 {
		return
	}
	if u.cuts[d] == 1 {
		// Count the cut as ended only once the loss qdisc is gone, so a failed restore is reported and can be
		// retried instead of a test measuring from a restore that never happened.
		if err := u.applyQdiscErr(d, u.impairments[d].netem()); err != nil {
			u.lab.t.Errorf("restoring %s direction %d: %v", u.namespace, d, err)
			return
		}
	}
	u.cuts[d]--
}

// applyQdisc: upload leaves through the site's end of the link, download through the bridge's end.
func (u *Uplink) applyQdisc(d Direction, netem []string) {
	u.lab.t.Helper()
	if err := u.applyQdiscErr(d, netem); err != nil {
		u.lab.t.Fatal(err)
	}
}

// applyQdiscErr sets the link's qdisc for d; netem of length 1 means none. A qdisc that is already absent counts
// as removed.
func (u *Uplink) applyQdiscErr(d Direction, netem []string) error {
	ns, dev := u.namespace, u.device
	if d == Download {
		ns, dev = labInternet, u.bridgePort
	}
	if len(netem) > 1 {
		return u.lab.in(ns, append([]string{"tc", "qdisc", "replace", "dev", dev, "root"}, netem...)...)
	}
	delErr := u.lab.in(ns, "tc", "qdisc", "del", "dev", dev, "root")
	if delErr == nil {
		return nil
	}
	out, err := u.lab.execute("ip", "netns", "exec", ns, "tc", "qdisc", "show", "dev", dev, "root")
	if err != nil {
		return fmt.Errorf("removing the qdisc of %s failed (%v) and it cannot be checked: %w", dev, delErr, err)
	}
	if strings.Contains(out, "netem") {
		return fmt.Errorf("removing the qdisc of %s failed: %w", dev, delErr)
	}
	return nil
}

// inNetns runs f on an OS thread that has entered the network namespace ns, so the sockets f opens belong to it
// (and keep belonging to it, whichever thread uses them later). The thread returns to its namespace afterwards; if
// it cannot, it stays locked and the runtime ends it with the goroutine.
func inNetns[T any](ns string, f func() (T, error)) (T, error) {
	type result struct {
		value T
		err   error
	}
	done := make(chan result, 1)
	go func() {
		var zero T
		runtime.LockOSThread()
		self, err := os.Open(fmt.Sprintf("/proc/self/task/%d/ns/net", syscall.Gettid()))
		if err != nil {
			runtime.UnlockOSThread()
			done <- result{zero, err}
			return
		}
		defer self.Close()
		target, err := os.Open(filepath.Join("/run/netns", ns))
		if err != nil {
			runtime.UnlockOSThread()
			done <- result{zero, err}
			return
		}
		defer target.Close()
		if err := setns(target); err != nil {
			runtime.UnlockOSThread()
			done <- result{zero, fmt.Errorf("entering %s: %w", ns, err)}
			return
		}
		value, ferr := f()
		if err := setns(self); err != nil {
			done <- result{value, fmt.Errorf("leaving %s: %w", ns, err)}
			return
		}
		runtime.UnlockOSThread()
		done <- result{value, ferr}
	}()
	r := <-done
	return r.value, r.err
}

func setns(ns *os.File) error {
	// unix.Setns, not syscall: the syscall package defines SYS_SETNS on some architectures only (not amd64).
	return unix.Setns(int(ns.Fd()), unix.CLONE_NEWNET)
}

// createNamespace makes a namespace with loopback up, no IPv6, and a resolver that fails at once.
func (lab *NetworkLab) createNamespace(ns string) error {
	etc := filepath.Join("/etc/netns", ns)
	if err := os.MkdirAll(etc, 0o755); err != nil {
		return err
	}
	// ip netns exec bind-mounts these over /etc/resolv.conf and /etc/hosts.
	if err := os.WriteFile(filepath.Join(etc, "resolv.conf"),
		[]byte("nameserver 127.0.0.1\noptions timeout:1 attempts:1\n"), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(etc, "hosts"), []byte("127.0.0.1 localhost\n"), 0o644); err != nil {
		return err
	}
	if err := lab.run("ip", "netns", "add", ns); err != nil {
		return err
	}
	for _, c := range [][]string{
		{"ip", "link", "set", "lo", "up"},
		{"sysctl", "-qw", "net.ipv6.conf.all.disable_ipv6=1"},
		{"sysctl", "-qw", "net.ipv6.conf.default.disable_ipv6=1"},
	} {
		if err := lab.in(ns, c...); err != nil {
			return err
		}
	}
	return nil
}

func (lab *NetworkLab) in(ns string, cmd ...string) error {
	return lab.run(append([]string{"ip", "netns", "exec", ns}, cmd...)...)
}

// must runs cmd in ns and fails the test if it fails.
func (lab *NetworkLab) must(ns string, cmd ...string) {
	lab.t.Helper()
	if err := lab.in(ns, cmd...); err != nil {
		lab.t.Fatal(err)
	}
}

func (lab *NetworkLab) run(cmd ...string) error {
	out, err := lab.execute(cmd...)
	if err != nil {
		return fmt.Errorf("%s: %w\n%s", strings.Join(cmd, " "), err, out)
	}
	return nil
}

func (lab *NetworkLab) execute(cmd ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), labCommandTimeout)
	defer cancel()
	c := exec.CommandContext(ctx, cmd[0], cmd[1:]...)
	var out bytes.Buffer
	c.Stdout = &out
	c.Stderr = &out
	err := c.Run()
	lab.mu.Lock()
	if lab.commandLog != nil {
		status := "ok"
		if err != nil {
			status = err.Error()
		}
		_, _ = fmt.Fprintf(lab.commandLog, "%s $ %s -> %s\n%s", time.Now().UTC().Format("15:04:05.000"),
			strings.Join(cmd, " "), status, out.String())
	}
	lab.mu.Unlock()
	return out.String(), err
}

func (lab *NetworkLab) capture(cmd ...string) string {
	out, err := lab.execute(cmd...)
	if err != nil {
		out += err.Error() + "\n"
	}
	return "$ " + strings.Join(cmd, " ") + "\n" + out + "\n"
}

// Note writes the lab's state (impairments, NAT rules and connection tracking) to network-lab.txt.
func (lab *NetworkLab) diagnostics() string {
	var b strings.Builder
	lab.mu.Lock()
	sites := append([]*Site(nil), lab.sites...)
	lab.mu.Unlock()
	uplink := func(u *Uplink) {
		b.WriteString(lab.capture("ip", "netns", "exec", u.namespace, "tc", "-s", "qdisc", "show", "dev", u.device))
		b.WriteString(lab.capture("ip", "netns", "exec", labInternet, "tc", "-s", "qdisc", "show", "dev", u.bridgePort))
	}
	for _, s := range sites {
		fmt.Fprintf(&b, "== site %s, public %s, local %s\n", s, s.PublicAddress(), s.LocalAddress())
		uplink(s.uplink)
		b.WriteString(lab.capture("ip", "netns", "exec", s.Namespace(), "ip", "-br", "addr"))
		for layer := range s.nats {
			router := s.routerNamespace(layer)
			fmt.Fprintf(&b, "-- NAT %d: %s\n", layer, s.nats[layer])
			b.WriteString(lab.capture("ip", "netns", "exec", router, "iptables", "-t", "nat", "-L", "-n", "-v"))
			b.WriteString(lab.capture("ip", "netns", "exec", router, "iptables", "-L", "-n", "-v"))
			b.WriteString(lab.capture("ip", "netns", "exec", router, "conntrack", "-L"))
		}
	}
	b.WriteString("== TURN\n")
	uplink(lab.turnUplink)
	b.WriteString(lab.capture("ip", "netns", "exec", labTurn, "iptables", "-L", "-n", "-v"))
	return b.String()
}

func (lab *NetworkLab) close() {
	if lab.turnUplink != nil {
		_ = os.WriteFile(filepath.Join(lab.dir, "network-lab.txt"), []byte(lab.diagnostics()), 0o644)
	}
	for _, c := range lab.captures {
		_ = c.Process.Signal(syscall.SIGTERM)
		_ = c.Wait()
	}
	if lab.turn != nil && lab.turn.Process != nil {
		_ = lab.turn.Process.Kill()
		select {
		case <-lab.turnDone:
		case <-time.After(5 * time.Second):
		}
		_ = lab.turnLog.Close()
	}
	lab.removeLeftovers()
	lab.mu.Lock()
	_ = lab.commandLog.Close()
	lab.commandLog = nil
	lab.mu.Unlock()
}

// removeLeftovers deletes every lab namespace, killing what still runs in it.
func (lab *NetworkLab) removeLeftovers() {
	list, _ := lab.execute("ip", "netns", "list")
	for _, line := range strings.Split(list, "\n") {
		ns := strings.Fields(line + " ")
		if len(ns) == 0 || !strings.HasPrefix(ns[0], labPrefix) {
			continue
		}
		pids, _ := lab.execute("ip", "netns", "pids", ns[0])
		for _, pid := range strings.Fields(pids) {
			_, _ = lab.execute("kill", "-9", pid)
		}
		_, _ = lab.execute("ip", "netns", "delete", ns[0])
		_ = os.RemoveAll(filepath.Join("/etc/netns", ns[0]))
	}
}
