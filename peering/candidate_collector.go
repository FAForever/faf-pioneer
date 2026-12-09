package peering

import (
	"sync"
	"time"

	"faf-pioneer/applog"

	"github.com/pion/ice/v4"
	"go.uber.org/zap"
)

// gatherDeadline is how long we wait for gathering to complete before publishing the candidates found so
// far. Reachable STUN/TURN servers answer within a few hundred milliseconds, but an unreachable TURN server
// over TCP/TLS blocks gathering until the operating system gives up the connect (21s on Windows).
// Offerer and answerer each wait for it one after the other, so an unreachable server costs twice the deadline
// per connection (FINDINGS F10). 3 s still covers a TURN allocation (two round trips) at 600 ms RTT.
const gatherDeadline = 3 * time.Second

// candidateCollector collects the local candidates of one gathering run and decides when they get
// published: when gathering completes or when the deadline passes, whichever comes first, but only once.
// Candidates found after publishing are dropped, as the signalling has no way to add candidates later.
type candidateCollector struct {
	mu         sync.Mutex
	candidates []string
	stats      *gatherStats
	published  bool
	complete   bool
}

func newCandidateCollector(started time.Time) *candidateCollector {
	return &candidateCollector{stats: newGatherStats(started)}
}

func (c *candidateCollector) add(candidate ice.Candidate) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.published {
		c.stats.addLate(candidate)
		return
	}
	c.candidates = append(c.candidates, candidate.Marshal())
	c.stats.add(candidate)
}

// takeOnComplete is called when gathering has finished. It returns the candidates to publish, or false if
// they were already published at the deadline.
func (c *candidateCollector) takeOnComplete(logger *applog.Logger, relayOnly bool) ([]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.complete = true
	if c.published {
		c.stats.logLate(logger)
		return nil, false
	}
	c.published = true
	c.stats.log(logger, relayOnly, true)
	return append([]string(nil), c.candidates...), true
}

// takeOnDeadline is called when the gather deadline has passed. It returns the candidates gathered so far,
// or false if they were already published or there is nothing to publish yet (then gathering completion
// publishes them).
func (c *candidateCollector) takeOnDeadline(logger *applog.Logger, relayOnly bool) ([]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.published || c.complete || len(c.candidates) == 0 {
		return nil, false
	}
	c.published = true
	c.stats.log(logger, relayOnly, false)
	return append([]string(nil), c.candidates...), true
}

// gatherDeadlineField is attached to logs of runs published at the deadline.
func gatherDeadlineField() zap.Field {
	return zap.Duration("gatherDeadline", gatherDeadline)
}
