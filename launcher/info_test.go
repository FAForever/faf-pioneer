package launcher

import (
	"testing"

	"github.com/stretchr/testify/assert"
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
