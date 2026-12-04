package launcher

import (
	"flag"
	"fmt"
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
	// IgnoredArgs are the arguments the flag parser did not process. Go stops parsing at the first
	// argument that is not a flag, e.g. the "true" in "--force-turn-relay true", and silently ignores
	// every flag after it. The access token is redacted.
	IgnoredArgs []string `json:"-"`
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

	// The FAF client passes boolean flags as "--flag true", which flag.Parse would stop at.
	_ = flag.CommandLine.Parse(normalizeBoolFlagValues(flag.CommandLine, os.Args[1:]))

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
	}
}

// normalizeBoolFlagValues rewrites "--flag true" and "--flag false" into "--flag=true" and "--flag=false"
// for the boolean flags of fs. Go's flag package only accepts the "=" form: it would take the separate value
// as the first non-flag argument, stop parsing there and silently ignore every flag after it.
func normalizeBoolFlagValues(fs *flag.FlagSet, args []string) []string {
	normalized := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if i+1 < len(args) && isBoolFlag(fs, arg) {
			if _, err := strconv.ParseBool(args[i+1]); err == nil {
				normalized = append(normalized, arg+"="+args[i+1])
				i++
				continue
			}
		}
		normalized = append(normalized, arg)
	}
	return normalized
}

// isBoolFlag reports whether arg is "-name" or "--name" (without a value) of a boolean flag of fs.
func isBoolFlag(fs *flag.FlagSet, arg string) bool {
	if !strings.HasPrefix(arg, "-") || strings.Contains(arg, "=") {
		return false
	}
	f := fs.Lookup(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"))
	if f == nil {
		return false
	}
	boolFlag, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && boolFlag.IsBoolFlag()
}

// redactAccessToken replaces the value of an access token flag, so ignored arguments can be logged.
func redactAccessToken(args []string) []string {
	redacted := make([]string, len(args))
	copy(redacted, args)
	for i, arg := range redacted {
		name := strings.TrimLeft(arg, "-")
		switch {
		case name == "access-token" && strings.HasPrefix(arg, "-") && i+1 < len(redacted):
			redacted[i+1] = "<redacted>"
		case strings.HasPrefix(name, "access-token=") && strings.HasPrefix(arg, "-"):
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

	return nil
}
