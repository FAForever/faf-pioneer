package peering

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"strconv"
)

// The ICE ufrag of every attempt carries the attempt number, so the offerer can tell the answer to its current
// offer from answers to earlier offers that arrive late. The format is <role><attempt>x<random>:
//
//	o12xK3fQ...  offer of attempt 12
//	a12xZp9w...  answer to the offer of attempt 12
//
// Only ice-chars (RFC 8445: ALPHA / DIGIT / "+" / "/") are used, so any ICE implementation accepts it.
const (
	ufragRoleOffer  byte = 'o'
	ufragRoleAnswer byte = 'a'

	ufragAttemptSeparator byte = 'x'
	ufragRandomLength          = 16
	ufragRandomRunes           = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

func newAttemptUfrag(role byte, attempt uint32) (string, error) {
	random := make([]byte, ufragRandomLength)
	limit := big.NewInt(int64(len(ufragRandomRunes)))
	for i := range random {
		n, err := rand.Int(rand.Reader, limit)
		if err != nil {
			return "", fmt.Errorf("cannot generate ICE ufrag: %w", err)
		}
		random[i] = ufragRandomRunes[n.Int64()]
	}
	return string(role) + strconv.FormatUint(uint64(attempt), 10) + string(ufragAttemptSeparator) + string(random), nil
}

// parseAttemptUfrag returns the role and attempt number of a ufrag made by newAttemptUfrag. ok is false for
// any other ufrag, e.g. one of an adapter version without attempt numbers.
func parseAttemptUfrag(ufrag string) (role byte, attempt uint32, ok bool) {
	if len(ufrag) < 4 {
		return 0, 0, false
	}
	role = ufrag[0]
	if role != ufragRoleOffer && role != ufragRoleAnswer {
		return 0, 0, false
	}

	end := 1
	for end < len(ufrag) && ufrag[end] >= '0' && ufrag[end] <= '9' {
		end++
	}
	if end == 1 || end >= len(ufrag)-1 || ufrag[end] != ufragAttemptSeparator {
		return 0, 0, false
	}

	n, err := strconv.ParseUint(ufrag[1:end], 10, 32)
	if err != nil {
		return 0, 0, false
	}
	return role, uint32(n), true
}
