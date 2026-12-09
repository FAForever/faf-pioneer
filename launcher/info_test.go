package launcher

import (
	"flag"
	"strings"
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

// A value of a string flag can look like a boolean flag, it must be kept as it is.
func TestNormalizeKeepsStringFlagValues(t *testing.T) {
	fs, _, relay, path := newTestFlagSet()
	args := []string{"--log-path", "--force-turn-relay", "false"}

	require.NoError(t, fs.Parse(normalizeBoolFlagValues(fs, args)))

	assert.Equal(t, "--force-turn-relay", *path)
	assert.False(t, *relay)
	assert.Equal(t, []string{"false"}, fs.Args(), "the flag package stops at the value as before")
}

func TestNormalizeStopsWhereTheFlagPackageStops(t *testing.T) {
	fs, _, _, _ := newTestFlagSet()
	for _, args := range [][]string{
		{"positional", "--force-turn-relay", "true"},
		{"--", "--force-turn-relay", "true"},
	} {
		assert.Equal(t, args, normalizeBoolFlagValues(fs, args))
	}
}

// Redacting one access token must not hide the next access token flag.
func TestRedactAdjacentAccessTokenFlags(t *testing.T) {
	args := []string{"extra", "--access-token", "--access-token", "secret"}

	redacted := redactAccessToken(args)

	assert.NotContains(t, redacted, "secret")
	assert.Equal(t, []string{"extra", "--access-token", "<redacted>", "<redacted>"}, redacted)
}

func TestParseNetworks(t *testing.T) {
	networks, err := parseNetworks(" 127.0.0.0/8, 10.0.0.1 ,::1,")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, n := range networks {
		got = append(got, n.String())
	}
	want := []string{"127.0.0.0/8", "10.0.0.1/32", "::1/128"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("got %v, want %v", got, want)
	}

	if networks, err := parseNetworks(""); err != nil || len(networks) != 0 {
		t.Errorf("empty list: %v, %v", networks, err)
	}
	if _, err := parseNetworks("127.0.0.0/8,not-an-ip"); err == nil {
		t.Error("an invalid entry must fail")
	}
}
