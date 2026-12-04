package peering

import (
	"time"

	"faf-pioneer/applog"

	"github.com/pion/ice/v4"
	"go.uber.org/zap"
)

// gatherStats summarises one gathering run, so a log shows at a glance whether STUN (srflx) and
// TURN (relay) worked and how long they took. Gathering only host candidates usually means the
// STUN/TURN servers are unreachable, e.g. blocked by a firewall.
type gatherStats struct {
	started time.Time
	host    int
	srflx   int
	prflx   int
	relay   int
	ipv4    int
	ipv6    int
}

func newGatherStats(started time.Time) *gatherStats {
	return &gatherStats{started: started}
}

func (s *gatherStats) add(c ice.Candidate) {
	switch c.Type() {
	case ice.CandidateTypeHost:
		s.host++
	case ice.CandidateTypeServerReflexive:
		s.srflx++
	case ice.CandidateTypePeerReflexive:
		s.prflx++
	case ice.CandidateTypeRelay:
		s.relay++
	}

	if c.NetworkType().IsIPv6() {
		s.ipv6++
	} else {
		s.ipv4++
	}
}

func (s *gatherStats) log(logger *applog.Logger, relayOnly bool) {
	fields := []zap.Field{
		zap.Duration("duration", time.Since(s.started)),
		zap.Int("host", s.host),
		zap.Int("srflx", s.srflx),
		zap.Int("prflx", s.prflx),
		zap.Int("relay", s.relay),
		zap.Int("ipv4", s.ipv4),
		zap.Int("ipv6", s.ipv6),
	}

	switch {
	case s.relay == 0:
		logger.Warn("ICE gathering finished without relay candidates, TURN servers may be unreachable", fields...)
	case s.srflx == 0 && !relayOnly:
		logger.Warn("ICE gathering finished without server reflexive candidates, STUN servers may be unreachable", fields...)
	default:
		logger.Info("ICE gathering finished", fields...)
	}
}
