package peering

import (
	"testing"
	"time"

	"github.com/pion/ice/v4"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func mustHost(t *testing.T, address string) ice.Candidate {
	t.Helper()
	c, err := ice.NewCandidateHost(&ice.CandidateHostConfig{Network: "udp", Address: address, Port: 1234, Component: 1})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func mustSrflx(t *testing.T) ice.Candidate {
	t.Helper()
	c, err := ice.NewCandidateServerReflexive(&ice.CandidateServerReflexiveConfig{
		Network: "udp", Address: "203.0.113.1", Port: 1234, Component: 1, RelAddr: "192.168.0.2", RelPort: 1234,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func mustRelay(t *testing.T) ice.Candidate {
	t.Helper()
	c, err := ice.NewCandidateRelay(&ice.CandidateRelayConfig{
		Network: "udp", Address: "198.51.100.1", Port: 1234, Component: 1, RelAddr: "203.0.113.1", RelPort: 1234,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func logGatherStats(t *testing.T, relayOnly bool, candidates ...ice.Candidate) observer.LoggedEntry {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	stats := newGatherStats(time.Now().Add(-21 * time.Second))
	for _, c := range candidates {
		stats.add(c)
	}
	stats.log(zap.New(core), relayOnly, true)

	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("expected exactly one log entry, got %d", len(entries))
	}
	return entries[0]
}

func TestGatherStatsWarnsWhenOnlyHostCandidatesWereGathered(t *testing.T) {
	entry := logGatherStats(t, false, mustHost(t, "192.168.0.2"), mustHost(t, "2001:db8::1"))

	if entry.Level != zapcore.WarnLevel {
		t.Fatalf("expected warn level, got %v", entry.Level)
	}
	fields := entry.ContextMap()
	if fields["host"] != int64(2) || fields["relay"] != int64(0) || fields["srflx"] != int64(0) {
		t.Fatalf("unexpected counts: %v", fields)
	}
	if fields["ipv4"] != int64(1) || fields["ipv6"] != int64(1) {
		t.Fatalf("unexpected address family counts: %v", fields)
	}
	if d, ok := fields["duration"].(time.Duration); !ok || d < 21*time.Second {
		t.Fatalf("expected duration of at least 21s, got %v", fields["duration"])
	}
}

func TestGatherStatsWarnsWithoutServerReflexiveCandidates(t *testing.T) {
	entry := logGatherStats(t, false, mustHost(t, "192.168.0.2"), mustRelay(t))

	if entry.Level != zapcore.WarnLevel {
		t.Fatalf("expected warn level, got %v", entry.Level)
	}
}

func TestGatherStatsAcceptsMissingServerReflexiveCandidatesWhenRelayOnly(t *testing.T) {
	entry := logGatherStats(t, true, mustRelay(t))

	if entry.Level != zapcore.InfoLevel {
		t.Fatalf("expected info level, got %v", entry.Level)
	}
}

func TestGatherStatsInfoWhenAllCandidateTypesWereGathered(t *testing.T) {
	entry := logGatherStats(t, false, mustHost(t, "192.168.0.2"), mustSrflx(t), mustRelay(t))

	if entry.Level != zapcore.InfoLevel {
		t.Fatalf("expected info level, got %v", entry.Level)
	}
	if entry.ContextMap()["relay"] != int64(1) {
		t.Fatalf("unexpected counts: %v", entry.ContextMap())
	}
}
