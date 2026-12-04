package launcher

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedactAccessToken(t *testing.T) {
	args := []string{"true", "--access-token", "secret", "-access-token=secret2", "--force-turn-relay"}

	redacted := redactAccessToken(args)

	assert.Equal(t,
		[]string{"true", "--access-token", "<redacted>", "-access-token=<redacted>", "--force-turn-relay"},
		redacted)
	assert.Equal(t, "secret", args[2], "the original arguments must not be modified")
}

func TestRedactAccessTokenWithoutValue(t *testing.T) {
	assert.Equal(t, []string{"--access-token"}, redactAccessToken([]string{"--access-token"}))
}

func newTestFlagSet() (*flag.FlagSet, *bool, *bool, *string) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	consent := fs.Bool("consent-log-sharing", false, "")
	relay := fs.Bool("force-turn-relay", false, "")
	path := fs.String("log-path", "", "")
	return fs, consent, relay, path
}

// The FAF client passes boolean flags with a separate value. Go would stop parsing at that value and
// silently ignore every flag after it.
func TestBoolFlagsWithSeparateValueAreParsed(t *testing.T) {
	fs, consent, relay, path := newTestFlagSet()
	args := []string{"--consent-log-sharing", "true", "--log-path", "C:/a b/logs", "--force-turn-relay", "true"}

	require.NoError(t, fs.Parse(normalizeBoolFlagValues(fs, args)))

	assert.True(t, *consent)
	assert.True(t, *relay)
	assert.Equal(t, "C:/a b/logs", *path)
	assert.Empty(t, fs.Args())
}

func TestBoolFlagWithSeparateFalseValue(t *testing.T) {
	fs, consent, relay, _ := newTestFlagSet()

	require.NoError(t, fs.Parse(normalizeBoolFlagValues(fs, []string{"-force-turn-relay", "false", "--consent-log-sharing"})))

	assert.False(t, *relay)
	assert.True(t, *consent)
}

func TestNormalizeLeavesOtherArgumentsAlone(t *testing.T) {
	fs, _, _, _ := newTestFlagSet()
	args := []string{"--log-path", "true", "--force-turn-relay", "--consent-log-sharing=false", "--force-turn-relay", "maybe"}

	assert.Equal(t, args, normalizeBoolFlagValues(fs, args))
}
