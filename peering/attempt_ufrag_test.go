package peering

import (
	"testing"

	"github.com/pion/ice/v4"
	"github.com/stretchr/testify/require"
)

func TestAttemptUfragRoundTrip(t *testing.T) {
	for _, role := range []byte{ufragRoleOffer, ufragRoleAnswer} {
		for _, attempt := range []uint32{0, 1, 12, 4294967295} {
			ufrag, err := newAttemptUfrag(role, attempt)
			require.NoError(t, err)

			parsedRole, parsedAttempt, ok := parseAttemptUfrag(ufrag)
			require.True(t, ok, ufrag)
			require.Equal(t, role, parsedRole)
			require.Equal(t, attempt, parsedAttempt)
		}
	}

	first, err := newAttemptUfrag(ufragRoleOffer, 1)
	require.NoError(t, err)
	second, err := newAttemptUfrag(ufragRoleOffer, 1)
	require.NoError(t, err)
	require.NotEqual(t, first, second, "the random part keeps the credentials of each attempt unique")
}

func TestParseAttemptUfragRejectsOtherUfrags(t *testing.T) {
	for _, ufrag := range []string{
		"",
		"o1x",                // no random part
		"ox12abc",            // no attempt number
		"o12abc",             // no separator
		"q12xabc",            // unknown role
		"o99999999999xabc",   // attempt number overflows
		"PionRandomUfragAbc", // a ufrag pion generated
	} {
		_, _, ok := parseAttemptUfrag(ufrag)
		require.False(t, ok, ufrag)
	}
}

func TestPionAcceptsAttemptUfrag(t *testing.T) {
	ufrag, err := newAttemptUfrag(ufragRoleAnswer, 7)
	require.NoError(t, err)

	agent, err := ice.NewAgent(&ice.AgentConfig{LocalUfrag: ufrag, NetworkTypes: []ice.NetworkType{ice.NetworkTypeUDP4}})
	require.NoError(t, err)
	defer func() { _ = agent.Close() }()

	local, _, err := agent.GetLocalUserCredentials()
	require.NoError(t, err)
	require.Equal(t, ufrag, local)
}
