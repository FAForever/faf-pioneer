package launcher

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

type Info struct {
	UserId            uint
	UserName          string
	GameId            uint64
	AccessToken       string `json:"-"`
	ApiRoot           string
	GpgNetPort        uint
	GpgNetClientPort  uint
	ForceTurnRelay    bool
	ConsentLogSharing bool
	LogLevel          int
	LogPath           string
	// HostCandidateNetworks limits host candidates to addresses within these networks (--host-candidate-networks).
	// Empty means every address of every interface, as before. Meant for tests that run all players on one
	// machine: restricted to 127.0.0.0/8, every link runs over loopback, which also enables loopback candidates.
	HostCandidateNetworks []*net.IPNet `json:",omitempty"`
	// IgnoredArgs are the arguments the flag parser did not process. Go stops parsing at the first
	// argument that is not a flag, e.g. the "true" in "--force-turn-relay true", and silently ignores
	// every flag after it. The access token is redacted.
	IgnoredArgs []string `json:"-"`

	networksErr error
}

func NewInfoFromFlags() *Info {
	userId := flag.Uint(
		"user-id", 0, "The ID of the user")
	userName := flag.String(
		"user-name", "", "The name of the user")
	gameId := flag.Uint64(
		"game-id", 0, "The ID of the game session")
	accessToken := flag.String(
		"access-token", "", "The access token for authentication")
	apiRoot := flag.String(
		"api-root", "https://api.faforever.com/ice", "The root uri of the icebreaker api")
	gpgNetPort := flag.Uint(
		"gpgnet-port", 0, "The port which the game will connect to for exchanging GgpNet messages")
	gpgNetClientPort := flag.Uint(
		"gpgnet-client-port", 0, "The port which on which the parent FAF client listens on")
	forceTurnRelay := flag.Bool(
		"force-turn-relay", false, "Force TURN relay: only relay candidates are gathered and sent, never host or server "+
			"reflexive ones. If TURN is unreachable, the connection fails instead of falling back")
	consentLogSharing := flag.Bool(
		"consent-log-sharing", false, "Consent log sharing")
	logLevel := flag.Int(
		"log-level", 0, "Log level: -1 - Trace, 0 - Info, 1 - Error, 2/3 - Panic, 4 - Fatal")
	logPath := flag.String(
		"log-path",
		"",
		"Directory to the logs, otherwise will use working directory and add 'logs' to that path")

	hostCandidateNetworks := flag.String(
		"host-candidate-networks",
		"",
		"Comma-separated networks (CIDR) to gather host candidates from, e.g. 127.0.0.0/8 to keep every link "+
			"on loopback in tests. Empty (default): every address of every interface")

	// The FAF client passes boolean flags as "--flag true", which flag.Parse would stop at.
	_ = flag.CommandLine.Parse(normalizeBoolFlagValues(flag.CommandLine, os.Args[1:]))

	networks, networksErr := parseNetworks(*hostCandidateNetworks)

	return &Info{
		UserId:            *userId,
		UserName:          *userName,
		GameId:            *gameId,
		AccessToken:       *accessToken,
		ApiRoot:           *apiRoot,
		GpgNetPort:        *gpgNetPort,
		GpgNetClientPort:  *gpgNetClientPort,
		ForceTurnRelay:    *forceTurnRelay,
		ConsentLogSharing: *consentLogSharing,
		LogLevel:          *logLevel,
		LogPath:           *logPath,
		IgnoredArgs:       redactAccessToken(flag.Args()),

		HostCandidateNetworks: networks,
		networksErr:           networksErr,
	}
}

// parseNetworks parses a comma-separated list of CIDRs; a plain IP counts as a single address.
func parseNetworks(list string) ([]*net.IPNet, error) {
	var networks []*net.IPNet
	for _, part := range strings.Split(list, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if !strings.Contains(part, "/") {
			ip := net.ParseIP(part)
			if ip == nil {
				return nil, fmt.Errorf("--host-candidate-networks: %q is neither an IP nor a CIDR", part)
			}
			bits := 128
			if ip.To4() != nil {
				bits = 32
			}
			part = fmt.Sprintf("%s/%d", part, bits)
		}
		_, network, err := net.ParseCIDR(part)
		if err != nil {
			return nil, fmt.Errorf("--host-candidate-networks: %w", err)
		}
		networks = append(networks, network)
	}
	return networks, nil
}

// normalizeBoolFlagValues rewrites "--flag true" and "--flag false" into "--flag=true" and "--flag=false"
// for the boolean flags of fs. Go's flag package only accepts the "=" form: it would take the separate value
// as the first non-flag argument, stop parsing there and silently ignore every flag after it.
//
// It walks the arguments the way the flag package parses them, so the value of a non-boolean flag is never
// rewritten (in "--log-path --force-turn-relay false", "--force-turn-relay" is the log path), and everything
// from the first non-flag argument or "--" on is left alone.
func normalizeBoolFlagValues(fs *flag.FlagSet, args []string) []string {
	normalized := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" || !strings.HasPrefix(arg, "-") || arg == "-" {
			return append(normalized, args[i:]...) // the flag package stops parsing here
		}

		normalized = append(normalized, arg)
		if strings.Contains(arg, "=") || i+1 >= len(args) {
			continue
		}

		f := fs.Lookup(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"))
		switch {
		case f == nil:
			// Unknown flag, the flag package reports it.
		case isBoolValue(f):
			if _, err := strconv.ParseBool(args[i+1]); err == nil {
				normalized[len(normalized)-1] = arg + "=" + args[i+1]
				i++
			}
		default:
			normalized = append(normalized, args[i+1]) // the value of the flag, whatever it looks like
			i++
		}
	}
	return normalized
}

func isBoolValue(f *flag.Flag) bool {
	boolFlag, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && boolFlag.IsBoolFlag()
}

// redactAccessToken replaces the value of an access token flag, so ignored arguments can be logged. It reads
// the original arguments, so a redacted value never hides the next access token flag.
func redactAccessToken(args []string) []string {
	redacted := make([]string, len(args))
	copy(redacted, args)
	for i, arg := range args {
		if !strings.HasPrefix(arg, "-") {
			continue
		}
		name := strings.TrimLeft(arg, "-")
		switch {
		case name == "access-token" && i+1 < len(args):
			redacted[i+1] = "<redacted>"
		case strings.HasPrefix(name, "access-token="):
			redacted[i] = arg[:strings.Index(arg, "=")+1] + "<redacted>"
		}
	}
	return redacted
}

func (c *Info) Validate() error {
	if c.UserId == 0 {
		return fmt.Errorf("--user-id is required and must be a valid uint32")
	}

	if c.GameId == 0 {
		return fmt.Errorf("--game-id is required and must be a valid uint64")
	}

	if c.AccessToken == "" {
		return fmt.Errorf("--access-token is required and cannot be empty")
	}

	if c.GpgNetPort == 0 {
		return fmt.Errorf("--gpgnet-port is required and cannot be empty")
	}

	if c.networksErr != nil {
		return c.networksErr
	}

	return nil
}
